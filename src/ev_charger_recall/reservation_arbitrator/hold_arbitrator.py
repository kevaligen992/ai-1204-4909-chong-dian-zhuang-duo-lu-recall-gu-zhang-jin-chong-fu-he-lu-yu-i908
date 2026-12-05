"""Pure hold/divert arbitration engine computing live, hold-adjusted station and feeder capacity.

The engine never reads caches. It is invoked inside a serialized BEGIN IMMEDIATE transaction with
the freshest throttle schedule rows and active holds, so concurrent seekers can never over-allocate
the last stall or exceed feeder kW / concurrent-stall quotas.
"""

from __future__ import annotations

from dataclasses import dataclass

from ev_charger_recall.grid_load_throttler.feeder_quota_engine import is_in_half_open_window
from ev_charger_recall.reservation_arbitrator.contracts import (
    DECISION_ALL_REJECTED,
    DECISION_BROADCAST_ONLY,
    DECISION_HOLD_PREFERRED,
    DISPOSITION_DIVERT,
    DISPOSITION_HELD,
    DISPOSITION_REJECTED,
    REASON_FEEDER_KW_AND_STALL,
    REASON_FEEDER_KW_HEADROOM,
    REASON_FEEDER_STALL_QUOTA,
    REASON_NOT_PLAYABLE,
    REASON_STATION_NO_FREE_STALL,
    ReservationConfig,
    StationCapacity,
    StationReservationVerdict,
)
from ev_charger_recall.route_grid_retriever.contracts import StationCatalogEntry


@dataclass(frozen=True)
class _FeederRuntime:
    schedule_id: str
    tariff_band: str
    cap_kw: float
    base_load_kw: float
    max_stalls: int
    base_active_stalls: int
    active_window: bool


class ReservationArbitratorEngine:
    """Deterministically arbitrates one hard hold plus zero-commit diversion alternatives."""

    def __init__(self, config: ReservationConfig) -> None:
        self.config = config

    def _build_feeder_runtime(
        self,
        feeder_id: str,
        query_ts: int,
        throttle_rows: list[dict],
    ) -> _FeederRuntime:
        active = [
            row
            for row in throttle_rows
            if str(row["feeder_id"]) == feeder_id
            and is_in_half_open_window(query_ts, int(row["start_ts"]), int(row["end_ts"]))
        ]
        if not active:
            return _FeederRuntime(
                schedule_id="",
                tariff_band="OFF_PEAK_OPEN",
                cap_kw=0.0,
                base_load_kw=0.0,
                max_stalls=0,
                base_active_stalls=0,
                active_window=False,
            )
        # Strictest overlapping schedule: smallest kW headroom first, then smallest stall headroom.
        def headroom(row: dict) -> tuple[float, int, str]:
            avail = max(0.0, float(row["feeder_cap_kw"]) - float(row["current_load_kw"]) - self.config.reserve_margin_kw)
            rem_stalls = max(0, int(row["max_concurrent_stalls"]) - int(row["active_stalls"]))
            return (avail, rem_stalls, str(row["schedule_id"]))

        strictest = min(active, key=headroom)
        return _FeederRuntime(
            schedule_id=str(strictest["schedule_id"]),
            tariff_band=str(strictest.get("tariff_band", "PEAK_SHEDDING")),
            cap_kw=float(strictest["feeder_cap_kw"]),
            base_load_kw=float(strictest["current_load_kw"]),
            max_stalls=int(strictest["max_concurrent_stalls"]),
            base_active_stalls=int(strictest["active_stalls"]),
            active_window=True,
        )

    def build_capacity_map(
        self,
        station_index: dict[str, StationCatalogEntry],
        ranked_station_ids: tuple[str, ...],
        active_holds: list[dict],
        throttle_rows: list[dict],
        query_ts: int,
    ) -> dict[str, StationCapacity]:
        """Compute live free stalls and feeder headroom, deducting every active HELD reservation."""
        station_held: dict[str, int] = {}
        feeder_held_stalls: dict[str, int] = {}
        feeder_held_kw: dict[str, float] = {}
        for hold in active_holds:
            if hold.get("state") != "HELD":
                continue
            sid = str(hold["station_id"])
            fid = str(hold["feeder_id"])
            station_held[sid] = station_held.get(sid, 0) + int(hold["held_stalls"])
            feeder_held_stalls[fid] = feeder_held_stalls.get(fid, 0) + int(hold["held_stalls"])
            feeder_held_kw[fid] = feeder_held_kw.get(fid, 0.0) + float(hold["held_kw"])

        capacities: dict[str, StationCapacity] = {}
        for sid in ranked_station_ids:
            station = station_index.get(sid)
            if station is None:
                continue
            fid = station.feeder_id
            held_at_station = station_held.get(sid, 0)
            free_stalls = max(0, station.total_stalls - station.busy_stalls - held_at_station)
            runtime = self._build_feeder_runtime(fid, query_ts, throttle_rows)
            held_kw_f = feeder_held_kw.get(fid, 0.0)
            held_stalls_f = feeder_held_stalls.get(fid, 0)
            if runtime.active_window:
                available_kw = max(
                    0.0,
                    runtime.cap_kw - runtime.base_load_kw - self.config.reserve_margin_kw - held_kw_f,
                )
                remaining_stalls = max(0, runtime.max_stalls - runtime.base_active_stalls - held_stalls_f)
            else:
                # Off-peak: no feeder cap enforced; report generous but finite headroom.
                available_kw = max(station.rated_kw, self.config.default_min_charge_kw) * 64.0 - held_kw_f
                remaining_stalls = max(0, station.total_stalls - held_at_station)
            capacities[sid] = StationCapacity(
                station_id=sid,
                feeder_id=fid,
                total_stalls=station.total_stalls,
                catalog_busy_stalls=station.busy_stalls,
                station_held_stalls=held_at_station,
                free_stalls=free_stalls,
                feeder_schedule_id=runtime.schedule_id,
                tariff_band=runtime.tariff_band,
                feeder_cap_kw=runtime.cap_kw,
                feeder_base_load_kw=runtime.base_load_kw,
                feeder_held_kw=held_kw_f,
                feeder_available_kw=available_kw,
                feeder_max_stalls=runtime.max_stalls,
                feeder_active_stalls=runtime.base_active_stalls,
                feeder_held_stalls=held_stalls_f,
                feeder_remaining_stalls=remaining_stalls,
            )
        return capacities

    @staticmethod
    def _feeder_rejection(capacity: StationCapacity, required_kw: float) -> str | None:
        """Return the feeder quota rejection reason, or None when both dimensions admit the load."""
        if capacity.feeder_schedule_id == "":
            return None  # off-peak open feeder
        kw_blocked = capacity.feeder_available_kw < required_kw
        stall_blocked = capacity.feeder_remaining_stalls <= 0
        if kw_blocked and stall_blocked:
            return REASON_FEEDER_KW_AND_STALL
        if kw_blocked:
            return REASON_FEEDER_KW_HEADROOM
        if stall_blocked:
            return REASON_FEEDER_STALL_QUOTA
        return None

    def arbitrate(
        self,
        ranked_station_ids: tuple[str, ...],
        playable_station_ids: tuple[str, ...],
        station_index: dict[str, StationCatalogEntry],
        active_holds: list[dict],
        throttle_rows: list[dict],
        required_charge_kw: float,
        query_ts: int,
        mode: str,
    ) -> tuple[str, list[StationReservationVerdict], dict[str, StationCapacity]]:
        """Decide one HELD station and DIVERT alternatives in ETA rank order without over-allocation.

        Returns (decision, verdicts, capacity_map). Only the HELD disposition consumes quota;
        DIVERT alternatives are broadcast-only and never deduct stalls or kW.
        """
        effective_req_kw = max(self.config.default_min_charge_kw, float(required_charge_kw))
        capacities = self.build_capacity_map(
            station_index=station_index,
            ranked_station_ids=ranked_station_ids,
            active_holds=active_holds,
            throttle_rows=throttle_rows,
            query_ts=query_ts,
        )
        playable = set(playable_station_ids)
        verdicts: list[StationReservationVerdict] = []
        hold_assigned = False
        divert_count = 0
        any_admittable = False

        for rank, sid in enumerate(ranked_station_ids, start=1):
            capacity = capacities.get(sid)
            if capacity is None:
                verdicts.append(
                    StationReservationVerdict(
                        station_id=sid,
                        feeder_id=station_index[sid].feeder_id if sid in station_index else "",
                        disposition=DISPOSITION_REJECTED,
                        reason_code=REASON_NOT_PLAYABLE,
                        detail="station missing from live catalog snapshot",
                        required_charge_kw=effective_req_kw,
                        held_stalls=0,
                        held_kw=0.0,
                        final_rank=rank,
                        capacity=None,
                    )
                )
                continue

            if sid not in playable:
                verdicts.append(
                    StationReservationVerdict(
                        station_id=sid,
                        feeder_id=capacity.feeder_id,
                        disposition=DISPOSITION_REJECTED,
                        reason_code=REASON_NOT_PLAYABLE,
                        detail="station eliminated by fault barrier, grid throttle, or connector OOD gate",
                        required_charge_kw=effective_req_kw,
                        held_stalls=0,
                        held_kw=0.0,
                        final_rank=rank,
                        capacity=capacity,
                    )
                )
                continue

            stall_ok = capacity.free_stalls > 0
            feeder_reason = self._feeder_rejection(capacity, effective_req_kw)
            admittable = stall_ok and feeder_reason is None
            if admittable:
                any_admittable = True

            if not hold_assigned and admittable and mode == DECISION_HOLD_PREFERRED:
                hold_assigned = True
                verdicts.append(
                    StationReservationVerdict(
                        station_id=sid,
                        feeder_id=capacity.feeder_id,
                        disposition=DISPOSITION_HELD,
                        reason_code="hold_confirmed",
                        detail="single hard hold: one stall and required kW reserved under TTL",
                        required_charge_kw=effective_req_kw,
                        held_stalls=1,
                        held_kw=effective_req_kw,
                        final_rank=rank,
                        capacity=capacity,
                    )
                )
                # The hold now consumes quota for all subsequent capacity reasoning in this call.
                capacities[sid] = self._consume(capacity, effective_req_kw)
                continue

            if admittable and divert_count < self.config.diversion_alternatives_limit:
                divert_count += 1
                verdicts.append(
                    StationReservationVerdict(
                        station_id=sid,
                        feeder_id=capacity.feeder_id,
                        disposition=DISPOSITION_DIVERT,
                        reason_code="diversion_broadcast_only",
                        detail="eligible alternative broadcast without consuming stall or kW quota",
                        required_charge_kw=effective_req_kw,
                        held_stalls=0,
                        held_kw=0.0,
                        final_rank=rank,
                        capacity=capacity,
                    )
                )
                continue

            if admittable:
                reason = "diversion_alternative_limit_reached"
                detail = "admittable station not broadcast: diversion alternative cap reached"
            elif not stall_ok:
                reason = REASON_STATION_NO_FREE_STALL
                detail = "station has no free stall after deducting active holds"
            else:
                reason = feeder_reason or REASON_FEEDER_KW_HEADROOM
                detail = "feeder kW or concurrent-stall quota cannot admit the requested load"
            verdicts.append(
                StationReservationVerdict(
                    station_id=sid,
                    feeder_id=capacity.feeder_id,
                    disposition=DISPOSITION_REJECTED,
                    reason_code=reason,
                    detail=detail,
                    required_charge_kw=effective_req_kw,
                    held_stalls=0,
                    held_kw=0.0,
                    final_rank=rank,
                    capacity=capacity,
                )
            )

        if mode == DECISION_BROADCAST_ONLY:
            # Pure broadcast: downgrade any conceptual hold; nothing may consume quota.
            rebuilt = [
                StationReservationVerdict(
                    station_id=v.station_id,
                    feeder_id=v.feeder_id,
                    disposition=DISPOSITION_DIVERT if v.disposition == DISPOSITION_HELD else v.disposition,
                    reason_code=(
                        "diversion_broadcast_only" if v.disposition == DISPOSITION_HELD else v.reason_code
                    ),
                    detail=(
                        "broadcast-only mode: no stall or kW quota consumed"
                        if v.disposition == DISPOSITION_HELD
                        else v.detail
                    ),
                    required_charge_kw=v.required_charge_kw,
                    held_stalls=0,
                    held_kw=0.0,
                    final_rank=v.final_rank,
                    capacity=v.capacity,
                )
                for v in verdicts
            ]
            verdicts = rebuilt
            decision = DECISION_BROADCAST_ONLY if any_admittable else DECISION_ALL_REJECTED
        else:
            decision = DECISION_HOLD_PREFERRED if hold_assigned else DECISION_ALL_REJECTED

        return decision, verdicts, capacities

    @staticmethod
    def _consume(capacity: StationCapacity, required_kw: float) -> StationCapacity:
        """Return a capacity view after applying one hard hold (1 stall + required kW)."""
        return StationCapacity(
            station_id=capacity.station_id,
            feeder_id=capacity.feeder_id,
            total_stalls=capacity.total_stalls,
            catalog_busy_stalls=capacity.catalog_busy_stalls,
            station_held_stalls=capacity.station_held_stalls + 1,
            free_stalls=max(0, capacity.free_stalls - 1),
            feeder_schedule_id=capacity.feeder_schedule_id,
            tariff_band=capacity.tariff_band,
            feeder_cap_kw=capacity.feeder_cap_kw,
            feeder_base_load_kw=capacity.feeder_base_load_kw,
            feeder_held_kw=capacity.feeder_held_kw + required_kw,
            feeder_available_kw=max(0.0, capacity.feeder_available_kw - required_kw),
            feeder_max_stalls=capacity.feeder_max_stalls,
            feeder_active_stalls=capacity.feeder_active_stalls,
            feeder_held_stalls=capacity.feeder_held_stalls + (1 if capacity.feeder_schedule_id else 0),
            feeder_remaining_stalls=max(0, capacity.feeder_remaining_stalls - 1),
        )
