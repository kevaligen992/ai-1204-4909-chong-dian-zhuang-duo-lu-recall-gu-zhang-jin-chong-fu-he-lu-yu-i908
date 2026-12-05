"""Unit + concurrency tests for M8 reservation_arbitrator hold/divert quota arbitration."""

from __future__ import annotations

import tempfile
import threading
import unittest
from pathlib import Path

from ev_charger_recall.cli import EvChargerRecallRuntime
from ev_charger_recall.core.grid_state_db import load_json_file
from ev_charger_recall.reservation_arbitrator.contracts import (
    DECISION_ALL_REJECTED,
    DECISION_BROADCAST_ONLY,
    DECISION_HOLD_PREFERRED,
    DISPOSITION_DIVERT,
    DISPOSITION_HELD,
    REASON_FEEDER_KW_AND_STALL,
    REASON_FEEDER_STALL_QUOTA,
    REASON_STATION_NO_FREE_STALL,
    ReservationEpochConflict,
)


class TestReservationArbitrator(unittest.TestCase):
    """Hold/divert arbitration, idempotency, TTL, epoch conflict, and quota conservation."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "reservation_test.sqlite3"
        self.runtime = EvChargerRecallRuntime(db_path=self.db_path)
        self.runtime.bootstrap_sample_state(force_reload=True)
        self.query = dict(load_json_file(
            Path(__file__).resolve().parents[1] / "sample_data" / "driver_queries.json"
        )["queries"][0])
        self.ts = int(self.query["query_ts"])

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _reserve(self, *, query_id: str, **kwargs):
        raw = dict(self.query)
        raw["query_id"] = query_id
        raw["driver_id"] = f"DRV-{query_id}"
        return self.runtime.execute_reservation(raw, **kwargs)

    def _tight_xs_feeder(self) -> None:
        """FD-XS-03 (ST-HZ-004/007) reduced to exactly one 90kW-admitting stall."""
        self.runtime.throttler.register_schedules(
            [
                {
                    "schedule_id": "GT-TIGHT-XS",
                    "feeder_id": "FD-XS-03",
                    "start_ts": self.ts - 100,
                    "end_ts": self.ts + 100000,
                    "feeder_cap_kw": 1000.0,
                    "current_load_kw": 895.0,  # 1000 - 895 - 15 margin = 90 kW available
                    "max_concurrent_stalls": 1,
                    "active_stalls": 0,
                    "tariff_band": "PEAK_SHEDDING",
                }
            ]
        )

    def test_hold_preferred_reserves_single_stall_and_kw_with_diversion_broadcast(self) -> None:
        out = self._reserve(query_id="Q-HOLD-1")
        receipt = out["reservation"]
        self.assertEqual(receipt["decision"], DECISION_HOLD_PREFERRED)
        self.assertEqual(receipt["status"], "HELD")
        primary = receipt["primary_hold"]
        self.assertIsNotNone(primary)
        self.assertEqual(primary["disposition"], DISPOSITION_HELD)
        self.assertEqual(primary["held_stalls"], 1)
        self.assertEqual(primary["held_kw"], 90.0)
        # Only the single primary hold consumes quota; diversion alternatives never do.
        for alt in receipt["diversion_alternatives"]:
            self.assertEqual(alt["disposition"], DISPOSITION_DIVERT)
            self.assertEqual(alt["held_stalls"], 0)
            self.assertEqual(alt["held_kw"], 0.0)
        holds = self.runtime.reservations.list_active_holds(now_ts=self.ts)
        self.assertEqual(len(holds), 1)
        self.assertEqual(holds[0]["hold_id"], receipt["hold_id"])

    def test_retry_same_query_is_idempotent_and_never_double_holds(self) -> None:
        first = self._reserve(query_id="Q-IDEM-1")["reservation"]
        second = self._reserve(query_id="Q-IDEM-1")["reservation"]
        self.assertTrue(second["idempotent_replay"])
        self.assertEqual(second["replay_count"], 1)
        self.assertEqual(second["hold_id"], first["hold_id"])
        self.assertEqual(second["receipt_id"], first["receipt_id"])
        third = self._reserve(query_id="Q-IDEM-1")["reservation"]
        self.assertEqual(third["replay_count"], 2)
        holds = self.runtime.reservations.list_active_holds(now_ts=self.ts)
        self.assertEqual(len(holds), 1)
        self.assertEqual(sum(h["held_stalls"] for h in holds), 1)
        self.assertEqual(sum(h["held_kw"] for h in holds), 90.0)

    def test_explicit_idempotency_key_decouples_retry_identity_from_query(self) -> None:
        r1 = self._reserve(query_id="Q-KEY-A", idempotency_key="BUSINESS-KEY-7")["reservation"]
        # Same business key even under a different query_id replays the original receipt.
        r2 = self._reserve(query_id="Q-KEY-B", idempotency_key="BUSINESS-KEY-7")["reservation"]
        self.assertTrue(r2["idempotent_replay"])
        self.assertEqual(r2["hold_id"], r1["hold_id"])
        self.assertEqual(len(self.runtime.reservations.list_active_holds(now_ts=self.ts)), 1)

    def test_concurrent_seekers_never_over_allocate_last_stall_or_feeder_quota(self) -> None:
        self._tight_xs_feeder()
        outcomes: list[tuple[str, str, str | None]] = []
        outcomes_lock = threading.Lock()

        def worker(idx: int) -> None:
            try:
                out = self._reserve(query_id=f"Q-CONC-{idx}")
                r = out["reservation"]
                primary = r["primary_hold"]
                with outcomes_lock:
                    outcomes.append(
                        (r["decision"], primary["station_id"] if primary else "", r["hold_id"])
                    )
            except Exception as exc:  # pragma: no cover - defensive
                with outcomes_lock:
                    outcomes.append(("ERROR", "", str(exc)))

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(10)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        self.assertEqual(len(outcomes), 10)
        holds = self.runtime.reservations.list_active_holds(now_ts=self.ts)
        tight = [h for h in holds if h["feeder_id"] == "FD-XS-03"]
        # Hard caps: one concurrent stall and 90 kW headroom on the tight feeder.
        self.assertLessEqual(len(tight), 1)
        self.assertLessEqual(sum(h["held_stalls"] for h in tight), 1)
        self.assertLessEqual(sum(h["held_kw"] for h in tight), 90.0)
        # The single winning hold must be a real HELD reservation on the tight feeder.
        if tight:
            self.assertEqual(tight[0]["state"], "HELD")

    def test_feeder_stall_quota_exhaustion_diverts_or_rejects_instead_of_overallocating(self) -> None:
        self._tight_xs_feeder()
        first = self._reserve(query_id="Q-CAP-1")["reservation"]
        winner = first["primary_hold"]["station_id"]
        self.assertIn(winner, ("ST-HZ-004", "ST-HZ-007"))
        # A second distinct seeker cannot take another tight-feeder stall; no second FD-XS hold.
        self._reserve(query_id="Q-CAP-2")
        holds = self.runtime.reservations.list_active_holds(now_ts=self.ts)
        xs_holds = [h for h in holds if h["feeder_id"] == "FD-XS-03"]
        self.assertEqual(len(xs_holds), 1)
        # The tight feeder stations show zero remaining stall capacity in live telemetry.
        cap = self.runtime.reservation_capacity(dict(self.query, query_id="Q-CAP-VIEW"), now_ts=self.ts)
        for sid in ("ST-HZ-004", "ST-HZ-007"):
            self.assertEqual(cap["station_capacities"][sid]["feeder_remaining_stalls"], 0)

    def test_broadcast_only_mode_consumes_no_quota(self) -> None:
        before = len(self.runtime.reservations.list_active_holds(now_ts=self.ts))
        out = self._reserve(query_id="Q-BCAST", mode=DECISION_BROADCAST_ONLY)["reservation"]
        self.assertEqual(out["decision"], DECISION_BROADCAST_ONLY)
        self.assertEqual(out["hold_id"], "")
        self.assertIsNone(out["primary_hold"])
        self.assertTrue(all(v["held_stalls"] == 0 for v in out["diversion_alternatives"]))
        after = self.runtime.reservations.list_active_holds(now_ts=self.ts)
        self.assertEqual(len(after), before)

    def test_release_returns_stall_and_kw_quota_immediately(self) -> None:
        receipt = self._reserve(query_id="Q-REL-1")["reservation"]
        hold_id = receipt["hold_id"]
        result = self.runtime.finalize_reservation(hold_id, "release", now_ts=self.ts + 10)
        self.assertEqual(result["previous_state"], "HELD")
        self.assertEqual(result["current_state"], "RELEASED")
        self.assertEqual(result["freed_stalls"], 1)
        self.assertEqual(result["freed_kw"], 90.0)
        self.assertEqual(len(self.runtime.reservations.list_active_holds(now_ts=self.ts + 10)), 0)
        # Releasing again is idempotent and never frees quota twice.
        again = self.runtime.finalize_reservation(hold_id, "release", now_ts=self.ts + 11)
        self.assertEqual(again["current_state"], "RELEASED")
        self.assertEqual(again["freed_stalls"], 0)

    def test_ttl_expiry_releases_hold_without_explicit_cancel(self) -> None:
        receipt = self._reserve(query_id="Q-TTL-1")["reservation"]
        expires_at = int(receipt["expires_at"])
        self.assertEqual(len(self.runtime.reservations.list_active_holds(now_ts=expires_at - 1)), 1)
        # At/after TTL the hold is auto-expired and quota returns to the pool.
        self.assertEqual(len(self.runtime.reservations.list_active_holds(now_ts=expires_at)), 0)
        row = self.runtime.db.get_hold(receipt["hold_id"])
        self.assertEqual(row["state"], "EXPIRED")

    def test_stale_epoch_expectation_conflicts_without_any_quota_mutation(self) -> None:
        good = self._reserve(query_id="Q-EPOCH-GOOD")["reservation"]
        holds_before = self.runtime.reservations.list_active_holds(now_ts=self.ts)
        stale_epoch = int(good["throttle_epoch"]) - 1
        with self.assertRaises(ReservationEpochConflict) as ctx:
            self._reserve(query_id="Q-EPOCH-BAD", expected_throttle_epoch=stale_epoch)
        self.assertEqual(ctx.exception.field_name, "expected_throttle_epoch")
        # Conflict must be write-free: no new hold and no receipt persisted.
        holds_after = self.runtime.reservations.list_active_holds(now_ts=self.ts)
        self.assertEqual(len(holds_after), len(holds_before))
        self.assertIsNone(self.runtime.reservations.get_receipt("Q-EPOCH-BAD"))

    def test_rule_switch_bumps_epoch_and_new_reservation_uses_fresh_quota_only(self) -> None:
        self._tight_xs_feeder()
        self._reserve(query_id="Q-SWITCH-1")
        # Mutate throttle rule; epoch advances and capacity reflects only the new schedule + holds.
        new_epoch, _ = self.runtime.throttler.register_schedules(
            [
                {
                    "schedule_id": "GT-TIGHT-XS",
                    "feeder_id": "FD-XS-03",
                    "start_ts": self.ts - 100,
                    "end_ts": self.ts + 100000,
                    "feeder_cap_kw": 1000.0,
                    "current_load_kw": 970.0,  # 1000 - 970 - 15 = 15 kW -> below 90 kW request
                    "max_concurrent_stalls": 4,
                    "active_stalls": 0,
                    "tariff_band": "CRITICAL_CAP",
                }
            ]
        )
        receipt = self._reserve(query_id="Q-SWITCH-2")["reservation"]
        self.assertEqual(receipt["throttle_epoch"], new_epoch)
        # Receipts carry both epochs+digests so a single receipt never mixes old and new quota.
        self.assertTrue(receipt["throttle_digest"])
        cap = self.runtime.reservation_capacity(dict(self.query, query_id="Q-SWITCH-VIEW"), now_ts=self.ts)
        xs = cap["station_capacities"]["ST-HZ-007"]
        self.assertEqual(xs["feeder_schedule_id"], "GT-TIGHT-XS")
        self.assertLess(xs["feeder_available_kw"], 90.0)

    def test_all_rejected_receipt_when_no_station_can_admit(self) -> None:
        # Saturate every feeder stall and remove station free stalls via held reservations is hard;
        # instead force a fully blocked catalog scenario using the degraded all-blocked query.
        degraded = load_json_file(
            Path(__file__).resolve().parents[1] / "sample_data" / "degraded_scenarios.json"
        )["scenarios"]
        all_blocked = next(s for s in degraded if s["scenario_id"] == "DEG-ALL-STALLS-BLOCKED")
        raw = dict(all_blocked["query"])
        out = self.runtime.execute_reservation(raw)
        receipt = out["reservation"]
        self.assertEqual(receipt["decision"], DECISION_ALL_REJECTED)
        self.assertIsNone(receipt["primary_hold"])
        self.assertEqual(receipt["hold_id"], "")
        self.assertEqual(len(self.runtime.reservations.list_active_holds(now_ts=self.ts)), 0)

    def test_capacity_telemetry_deducts_active_holds_from_station_and_feeder(self) -> None:
        receipt = self._reserve(query_id="Q-TELE-1")["reservation"]
        held_sid = receipt["primary_hold"]["station_id"]
        cap = self.runtime.reservation_capacity(dict(self.query, query_id="Q-TELE-VIEW"), now_ts=self.ts)
        entry = cap["station_capacities"][held_sid]
        self.assertEqual(cap["held_stalls_total"], 1)
        self.assertGreaterEqual(entry["station_held_stalls"], 1)
        self.assertEqual(
            entry["free_stalls"],
            max(0, entry["total_stalls"] - entry["catalog_busy_stalls"] - entry["station_held_stalls"]),
        )

    def test_reason_code_attributes_stall_and_feeder_exhaustion(self) -> None:
        self._tight_xs_feeder()
        self._reserve(query_id="Q-REASON-1")
        second = self._reserve(query_id="Q-REASON-2")["reservation"]
        codes = {v["station_id"]: v["reason_code"] for v in second["rejected"]}
        # Tight-feeder (FD-XS-03) stations must be attributed to stall (or dual kW+stall) exhaustion.
        xs_rejected = [code for sid, code in codes.items() if sid in ("ST-HZ-004", "ST-HZ-007")]
        self.assertTrue(
            any(
                code in (
                    REASON_FEEDER_STALL_QUOTA,
                    REASON_FEEDER_KW_AND_STALL,
                    REASON_STATION_NO_FREE_STALL,
                )
                for code in xs_rejected
            )
        )


if __name__ == "__main__":
    unittest.main()
