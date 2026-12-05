"""Public service facade for M8 reservation hold/divert arbitration over SQLite WAL transactions."""

from __future__ import annotations

import time
import uuid
from typing import Any

from ev_charger_recall.core.grid_state_db import GridStateDatabase, compute_stable_digest
from ev_charger_recall.reservation_arbitrator.contracts import (
    DECISION_BROADCAST_ONLY,
    DECISION_HOLD_PREFERRED,
    DISPOSITION_HELD,
    HOLD_STATE_CANCELLED,
    HOLD_STATE_CONFIRMED,
    HOLD_STATE_HELD,
    HOLD_STATE_RELEASED,
    HoldFinalizationResult,
    ReservationConfig,
    ReservationEpochConflict,
)
from ev_charger_recall.reservation_arbitrator.hold_arbitrator import ReservationArbitratorEngine
from ev_charger_recall.route_grid_retriever.contracts import StationCatalogEntry

_FINALIZE_ACTIONS = {
    "confirm": HOLD_STATE_CONFIRMED,
    "release": HOLD_STATE_RELEASED,
    "cancel": HOLD_STATE_CANCELLED,
}


class ReservationArbitratorService:
    """Serializes seeker reservations so stall and feeder quotas are never over-allocated."""

    def __init__(self, db: GridStateDatabase, policy: dict[str, Any] | None = None) -> None:
        self.db = db
        self.config = ReservationConfig.from_policy(policy)
        self._engine = ReservationArbitratorEngine(self.config)

    def current_epoch(self) -> tuple[int, str]:
        """Return current (reservation_epoch, digest) from SQLite WAL."""
        return self.db.get_epoch("reservation_arbitrator")

    def _verify_epoch_expectations(
        self,
        conn: Any,
        expected: dict[str, Any],
    ) -> tuple[tuple[int, str], tuple[int, str]]:
        fault_epoch, fault_digest = self.db.get_epoch_conn(conn, "fault_barrier")
        throttle_epoch, throttle_digest = self.db.get_epoch_conn(conn, "grid_throttler")
        checks = (
            ("expected_fault_epoch", expected.get("expected_fault_epoch"), fault_epoch),
            ("expected_throttle_epoch", expected.get("expected_throttle_epoch"), throttle_epoch),
            ("expected_fault_digest", expected.get("expected_fault_digest"), fault_digest),
            ("expected_throttle_digest", expected.get("expected_throttle_digest"), throttle_digest),
        )
        for field_name, wanted, actual in checks:
            if wanted is not None and wanted != actual:
                raise ReservationEpochConflict(field_name, wanted, actual)
        return (fault_epoch, fault_digest), (throttle_epoch, throttle_digest)

    def reserve(
        self,
        *,
        query_id: str,
        driver_id: str,
        query_ts: int,
        required_charge_kw: float,
        ranked_station_ids: tuple[str, ...] | list[str],
        playable_station_ids: tuple[str, ...] | list[str],
        station_index: dict[str, StationCatalogEntry],
        idempotency_key: str | None = None,
        mode: str | None = None,
        now_ts: int | None = None,
        expected_fault_epoch: int | None = None,
        expected_throttle_epoch: int | None = None,
        expected_fault_digest: str | None = None,
        expected_throttle_digest: str | None = None,
    ) -> dict[str, Any]:
        """Arbitrate one idempotent hold/divert reservation inside a serialized WAL transaction."""
        decision_mode = mode or self.config.default_decision
        if decision_mode not in (DECISION_HOLD_PREFERRED, DECISION_BROADCAST_ONLY):
            raise ValueError(f"Unsupported reservation mode: {decision_mode}")
        idem_key = str(idempotency_key or query_id)
        effective_req_kw = max(self.config.default_min_charge_kw, float(required_charge_kw))
        created_at = int(now_ts if now_ts is not None else query_ts)
        expires_at = created_at + self.config.hold_ttl_seconds
        expectations = {
            "expected_fault_epoch": expected_fault_epoch,
            "expected_throttle_epoch": expected_throttle_epoch,
            "expected_fault_digest": expected_fault_digest,
            "expected_throttle_digest": expected_throttle_digest,
        }

        with self.db.immediate_transaction() as conn:
            self.db.purge_expired_holds_conn(conn, created_at)

            # Idempotent retry: replay the persisted receipt, never deduct quota a second time.
            existing = self.db.get_receipt_conn(conn, idem_key)
            if existing is not None:
                existing["idempotent_replay"] = True
                existing["replay_count"] = int(existing.get("replay_count", 0)) + 1
                self.db.update_receipt_payload_conn(conn, existing)
                return existing

            (fault_epoch, fault_digest), (throttle_epoch, throttle_digest) = (
                self._verify_epoch_expectations(conn, expectations)
            )

            active_holds = self.db.active_holds_conn(conn, created_at)
            throttle_rows = self.db.throttle_rows_conn(conn)
            decision, verdicts, capacity_map = self._engine.arbitrate(
                ranked_station_ids=tuple(ranked_station_ids),
                playable_station_ids=tuple(playable_station_ids),
                station_index=station_index,
                active_holds=active_holds,
                throttle_rows=throttle_rows,
                required_charge_kw=effective_req_kw,
                query_ts=int(query_ts),
                mode=decision_mode,
            )

            hold_verdict = next((v for v in verdicts if v.disposition == DISPOSITION_HELD), None)
            hold_id = ""
            reservation_epoch = self.db.get_epoch_conn(conn, "reservation_arbitrator")[0]
            if hold_verdict is not None:
                hold_id = f"HOLD-{uuid.uuid4().hex}"
                hold_row = {
                    "hold_id": hold_id,
                    "idempotency_key": idem_key,
                    "query_id": str(query_id),
                    "driver_id": str(driver_id),
                    "station_id": hold_verdict.station_id,
                    "feeder_id": hold_verdict.feeder_id,
                    "held_stalls": hold_verdict.held_stalls,
                    "held_kw": hold_verdict.held_kw,
                    "required_charge_kw": effective_req_kw,
                    "state": HOLD_STATE_HELD,
                    "created_at": created_at,
                    "expires_at": expires_at,
                    "finalized_at": None,
                    "fault_epoch": fault_epoch,
                    "throttle_epoch": throttle_epoch,
                    "fault_digest": fault_digest,
                    "throttle_digest": throttle_digest,
                }
                self.db.insert_hold_conn(conn, hold_row)
                active_holds = self.db.active_holds_conn(conn, created_at)
                snapshot = [
                    {
                        "hold_id": h["hold_id"],
                        "station_id": h["station_id"],
                        "feeder_id": h["feeder_id"],
                        "held_stalls": h["held_stalls"],
                        "held_kw": h["held_kw"],
                        "expires_at": h["expires_at"],
                    }
                    for h in active_holds
                ]
                reservation_epoch, _ = self.db.bump_epoch_conn(conn, "reservation_arbitrator", snapshot)

            receipt_id = f"RCPT-{uuid.uuid4().hex}"
            primary = hold_verdict.to_dict() if hold_verdict is not None else None
            receipt = {
                "receipt_id": receipt_id,
                "idempotency_key": idem_key,
                "query_id": str(query_id),
                "driver_id": str(driver_id),
                "decision": decision,
                "status": HOLD_STATE_HELD if hold_verdict is not None else decision,
                "created_at": created_at,
                "expires_at": expires_at if hold_verdict is not None else 0,
                "hold_id": hold_id,
                "hold_ttl_seconds": self.config.hold_ttl_seconds,
                "required_charge_kw": round(effective_req_kw, 3),
                "fault_epoch": fault_epoch,
                "throttle_epoch": throttle_epoch,
                "fault_digest": fault_digest,
                "throttle_digest": throttle_digest,
                "reservation_epoch": reservation_epoch,
                "primary_hold": primary,
                "diversion_alternatives": [v.to_dict() for v in verdicts if v.disposition == "DIVERT"],
                "rejected": [v.to_dict() for v in verdicts if v.disposition == "REJECTED"],
                "idempotent_replay": False,
                "replay_count": 0,
                "capacity_telemetry": {
                    "active_hold_count": len(active_holds),
                    "held_stalls_total": sum(int(h["held_stalls"]) for h in active_holds),
                    "held_kw_total": round(sum(float(h["held_kw"]) for h in active_holds), 3),
                    "station_capacities": {
                        sid: cap.to_dict() for sid, cap in sorted(capacity_map.items())
                    },
                },
            }
            receipt["receipt_checksum"] = compute_stable_digest(
                {k: v for k, v in receipt.items() if k != "receipt_checksum"}
            )[:24]
            self.db.insert_receipt_conn(conn, receipt)
            return dict(receipt)

    def finalize_hold(
        self,
        hold_id: str,
        action: str,
        now_ts: int | None = None,
    ) -> HoldFinalizationResult:
        """Confirm, release, or cancel a hold; releasing frees its stall and kW quota immediately."""
        if action not in _FINALIZE_ACTIONS:
            raise ValueError(f"Unsupported hold finalize action: {action}")
        terminal_state = _FINALIZE_ACTIONS[action]
        finalized_at = int(now_ts) if now_ts is not None else None
        with self.db.immediate_transaction() as conn:
            ts = finalized_at if finalized_at is not None else self._now(conn)
            self.db.purge_expired_holds_conn(conn, ts)
            row = conn.execute(
                "SELECT * FROM reservation_holds WHERE hold_id = ?",
                (hold_id,),
            ).fetchone()
            if row is None:
                return HoldFinalizationResult(
                    hold_id=hold_id,
                    previous_state="",
                    current_state="",
                    station_id="",
                    feeder_id="",
                    freed_stalls=0,
                    freed_kw=0.0,
                    finalized_at=ts,
                    found=False,
                )
            hold = dict(row)
            prev_state = str(hold["state"])
            if prev_state != HOLD_STATE_HELD:
                # Idempotent finalization: already terminal, no quota changes.
                return HoldFinalizationResult(
                    hold_id=hold_id,
                    previous_state=prev_state,
                    current_state=prev_state,
                    station_id=str(hold["station_id"]),
                    feeder_id=str(hold["feeder_id"]),
                    freed_stalls=0,
                    freed_kw=0.0,
                    finalized_at=int(hold.get("finalized_at") or ts),
                    found=True,
                )
            updated = self.db.finalize_hold_conn(conn, hold_id, terminal_state, ts)
            assert updated is not None
            active_holds = self.db.active_holds_conn(conn, ts)
            snapshot = [
                {
                    "hold_id": h["hold_id"],
                    "station_id": h["station_id"],
                    "feeder_id": h["feeder_id"],
                    "held_stalls": h["held_stalls"],
                    "held_kw": h["held_kw"],
                    "expires_at": h["expires_at"],
                }
                for h in active_holds
            ]
            self.db.bump_epoch_conn(conn, "reservation_arbitrator", snapshot)
            return HoldFinalizationResult(
                hold_id=hold_id,
                previous_state=prev_state,
                current_state=terminal_state,
                station_id=str(hold["station_id"]),
                feeder_id=str(hold["feeder_id"]),
                freed_stalls=int(hold["held_stalls"]),
                freed_kw=float(hold["held_kw"]),
                finalized_at=ts,
                found=True,
            )

    @staticmethod
    def _now(_conn: Any) -> int:
        return int(time.time())

    def get_capacity_snapshot(
        self,
        station_index: dict[str, StationCatalogEntry],
        ranked_station_ids: tuple[str, ...] | list[str],
        query_ts: int,
        now_ts: int | None = None,
    ) -> dict[str, Any]:
        """Return live, hold-adjusted station/feeder capacity without mutating any quota."""
        ts = int(now_ts) if now_ts is not None else int(query_ts)
        with self.db.immediate_transaction() as conn:
            self.db.purge_expired_holds_conn(conn, ts)
            active_holds = self.db.active_holds_conn(conn, ts)
            throttle_rows = self.db.throttle_rows_conn(conn)
            capacity_map = self._engine.build_capacity_map(
                station_index=station_index,
                ranked_station_ids=tuple(ranked_station_ids),
                active_holds=active_holds,
                throttle_rows=throttle_rows,
                query_ts=int(query_ts),
            )
            return {
                "query_ts": int(query_ts),
                "active_hold_count": len(active_holds),
                "held_stalls_total": sum(int(h["held_stalls"]) for h in active_holds),
                "held_kw_total": round(sum(float(h["held_kw"]) for h in active_holds), 3),
                "station_capacities": {
                    sid: cap.to_dict() for sid, cap in sorted(capacity_map.items())
                },
            }

    def list_receipts(self, limit: int = 20) -> list[dict[str, Any]]:
        """Fetch recent reservation receipts."""
        return self.db.list_recent_receipts(limit=limit)

    def get_receipt(self, idempotency_key: str) -> dict[str, Any] | None:
        """Fetch one reservation receipt by idempotency key."""
        return self.db.get_receipt(idempotency_key)

    def list_active_holds(self, now_ts: int | None = None) -> list[dict[str, Any]]:
        """List currently HELD reservations after purging expired entries."""
        return self.db.list_active_holds(now_ts=now_ts)
