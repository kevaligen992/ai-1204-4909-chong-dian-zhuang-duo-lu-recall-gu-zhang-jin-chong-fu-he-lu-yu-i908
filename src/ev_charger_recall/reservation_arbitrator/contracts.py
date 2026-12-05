"""M8 data contracts for reservation pre-hold vs. diversion arbitration receipts."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

# Reservation lifecycle states.
HOLD_STATE_HELD = "HELD"
HOLD_STATE_CONFIRMED = "CONFIRMED"
HOLD_STATE_RELEASED = "RELEASED"
HOLD_STATE_CANCELLED = "CANCELLED"
HOLD_STATE_EXPIRED = "EXPIRED"
TERMINAL_HOLD_STATES = frozenset(
    {HOLD_STATE_CONFIRMED, HOLD_STATE_RELEASED, HOLD_STATE_CANCELLED, HOLD_STATE_EXPIRED}
)

# Top-level receipt decisions.
DECISION_HOLD_PREFERRED = "HOLD_PREFERRED"
DECISION_BROADCAST_ONLY = "BROADCAST_ONLY"
DECISION_ALL_REJECTED = "ALL_REJECTED"

# Per-station disposition inside a receipt.
DISPOSITION_HELD = "HELD"
DISPOSITION_DIVERT = "DIVERT"
DISPOSITION_REJECTED = "REJECTED"

# Stable rejection reason codes (single attribution per station).
REASON_STATION_NO_FREE_STALL = "station_free_stall_exhausted"
REASON_FEEDER_KW_HEADROOM = "feeder_kw_headroom_below_required"
REASON_FEEDER_STALL_QUOTA = "feeder_concurrent_stall_quota_full"
REASON_FEEDER_KW_AND_STALL = "feeder_kw_and_stall_quota_exhausted"
REASON_NOT_PLAYABLE = "station_not_in_playable_set"


class ReservationEpochConflict(RuntimeError):
    """Raised when a request's expected epochs/digests no longer match live WAL state."""

    def __init__(self, field_name: str, expected: Any, actual: Any) -> None:
        self.field_name = field_name
        self.expected = expected
        self.actual = actual
        super().__init__(
            f"reservation_epoch_conflict: {field_name} expected={expected!r} actual={actual!r}"
        )


@dataclass(frozen=True)
class ReservationConfig:
    """Policy knobs governing TTL holds, diversion breadth, and feeder reserve margin."""

    hold_ttl_seconds: int = 300
    max_holds_per_query: int = 1
    diversion_alternatives_limit: int = 2
    default_decision: str = DECISION_HOLD_PREFERRED
    reserve_margin_kw: float = 15.0
    default_min_charge_kw: float = 30.0

    @classmethod
    def from_policy(cls, policy: dict[str, Any] | None) -> "ReservationConfig":
        cfg = (policy or {}).get("reservation_arbitrator", {})
        decision = str(cfg.get("default_decision", DECISION_HOLD_PREFERRED))
        if decision not in (DECISION_HOLD_PREFERRED, DECISION_BROADCAST_ONLY):
            raise ValueError(f"Unsupported reservation default_decision: {decision}")
        return cls(
            hold_ttl_seconds=max(30, int(cfg.get("hold_ttl_seconds", 300))),
            max_holds_per_query=max(1, int(cfg.get("max_holds_per_query", 1))),
            diversion_alternatives_limit=max(0, int(cfg.get("diversion_alternatives_limit", 2))),
            default_decision=decision,
            reserve_margin_kw=max(0.0, float(cfg.get("reserve_margin_kw", 15.0))),
            default_min_charge_kw=max(1.0, float(cfg.get("default_min_charge_kw", 30.0))),
        )


@dataclass(frozen=True)
class StationCapacity:
    """Live, hold-adjusted capacity view for one station and its upstream feeder."""

    station_id: str
    feeder_id: str
    total_stalls: int
    catalog_busy_stalls: int
    station_held_stalls: int
    free_stalls: int
    feeder_id_value: str = ""
    feeder_schedule_id: str = ""
    tariff_band: str = "OFF_PEAK_OPEN"
    feeder_cap_kw: float = 0.0
    feeder_base_load_kw: float = 0.0
    feeder_held_kw: float = 0.0
    feeder_available_kw: float = 0.0
    feeder_max_stalls: int = 0
    feeder_active_stalls: int = 0
    feeder_held_stalls: int = 0
    feeder_remaining_stalls: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "station_id": self.station_id,
            "feeder_id": self.feeder_id,
            "total_stalls": self.total_stalls,
            "catalog_busy_stalls": self.catalog_busy_stalls,
            "station_held_stalls": self.station_held_stalls,
            "free_stalls": self.free_stalls,
            "feeder_schedule_id": self.feeder_schedule_id,
            "tariff_band": self.tariff_band,
            "feeder_cap_kw": round(self.feeder_cap_kw, 3),
            "feeder_base_load_kw": round(self.feeder_base_load_kw, 3),
            "feeder_held_kw": round(self.feeder_held_kw, 3),
            "feeder_available_kw": round(self.feeder_available_kw, 3),
            "feeder_max_stalls": self.feeder_max_stalls,
            "feeder_active_stalls": self.feeder_active_stalls,
            "feeder_held_stalls": self.feeder_held_stalls,
            "feeder_remaining_stalls": self.feeder_remaining_stalls,
        }


@dataclass(frozen=True)
class StationReservationVerdict:
    """Per-station arbitration outcome carried inside the reservation receipt."""

    station_id: str
    feeder_id: str
    disposition: str
    reason_code: str
    detail: str
    required_charge_kw: float
    held_stalls: int
    held_kw: float
    final_rank: int
    capacity: StationCapacity | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "station_id": self.station_id,
            "feeder_id": self.feeder_id,
            "disposition": self.disposition,
            "reason_code": self.reason_code,
            "detail": self.detail,
            "required_charge_kw": round(self.required_charge_kw, 3),
            "held_stalls": self.held_stalls,
            "held_kw": round(self.held_kw, 3),
            "final_rank": self.final_rank,
            "capacity": self.capacity.to_dict() if self.capacity is not None else None,
        }


@dataclass(frozen=True)
class ReservationReceipt:
    """Idempotent, epoch-stamped receipt proving hold/divert arbitration without over-allocation."""

    receipt_id: str
    idempotency_key: str
    query_id: str
    driver_id: str
    decision: str
    status: str
    created_at: int
    expires_at: int
    hold_id: str
    hold_ttl_seconds: int
    required_charge_kw: float
    fault_epoch: int
    throttle_epoch: int
    fault_digest: str
    throttle_digest: str
    primary_hold: StationReservationVerdict | None
    diversion_alternatives: tuple[StationReservationVerdict, ...]
    rejected: tuple[StationReservationVerdict, ...]
    idempotent_replay: bool
    replay_count: int
    capacity_telemetry: dict[str, Any] = field(default_factory=dict)
    receipt_checksum: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "receipt_id": self.receipt_id,
            "idempotency_key": self.idempotency_key,
            "query_id": self.query_id,
            "driver_id": self.driver_id,
            "decision": self.decision,
            "status": self.status,
            "created_at": self.created_at,
            "expires_at": self.expires_at,
            "hold_id": self.hold_id,
            "hold_ttl_seconds": self.hold_ttl_seconds,
            "required_charge_kw": round(self.required_charge_kw, 3),
            "fault_epoch": self.fault_epoch,
            "throttle_epoch": self.throttle_epoch,
            "fault_digest": self.fault_digest,
            "throttle_digest": self.throttle_digest,
            "primary_hold": self.primary_hold.to_dict() if self.primary_hold is not None else None,
            "diversion_alternatives": [v.to_dict() for v in self.diversion_alternatives],
            "rejected": [v.to_dict() for v in self.rejected],
            "idempotent_replay": self.idempotent_replay,
            "replay_count": self.replay_count,
            "capacity_telemetry": dict(self.capacity_telemetry),
            "receipt_checksum": self.receipt_checksum,
        }


@dataclass(frozen=True)
class HoldFinalizationResult:
    """Result of confirming or releasing a previously held reservation."""

    hold_id: str
    previous_state: str
    current_state: str
    station_id: str
    feeder_id: str
    freed_stalls: int
    freed_kw: float
    finalized_at: int
    found: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "hold_id": self.hold_id,
            "previous_state": self.previous_state,
            "current_state": self.current_state,
            "station_id": self.station_id,
            "feeder_id": self.feeder_id,
            "freed_stalls": self.freed_stalls,
            "freed_kw": round(self.freed_kw, 3),
            "finalized_at": self.finalized_at,
            "found": self.found,
        }
