"""SQLite WAL state database for fault rules, grid throttle epochs, and recall ledgers."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import tempfile
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any


def compute_stable_digest(payload: Any) -> str:
    """Compute a deterministic SHA-256 hex digest over JSON-serializable state."""
    encoded = json.dumps(payload, sort_keys=True, ensure_ascii=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def load_json_file(path: str | Path) -> dict[str, Any]:
    """Load a UTF-8 JSON object from disk."""
    target = Path(path)
    with target.open("r", encoding="utf-8") as handle:
        data = json.load(handle)
    if not isinstance(data, dict):
        raise ValueError(f"Expected JSON object at {target}, got {type(data).__name__}")
    return data


def load_policy_config(policy_path: str | Path | None = None) -> dict[str, Any]:
    """Load charger recall policy JSON from explicit path, env var, or repo default."""
    if policy_path is None:
        env_path = os.environ.get("EV_CHARGER_POLICY_PATH")
        if env_path:
            policy_path = Path(env_path)
        else:
            policy_path = Path(__file__).resolve().parents[3] / "configs" / "charger_recall_policy.json"
    return load_json_file(policy_path)


def atomic_write_json(target_path: str | Path, payload: dict[str, Any]) -> Path:
    """Atomically write JSON to disk using temp file + fsync + os.replace."""
    dest = Path(target_path).resolve()
    dest.parent.mkdir(parents=True, exist_ok=True)
    serialized = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    fd, tmp_name = tempfile.mkstemp(prefix=".ledger_tmp_", suffix=".json", dir=str(dest.parent))
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(serialized)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, dest)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise
    return dest


class GridStateDatabase:
    """Thread-safe SQLite WAL store managing fault barriers, grid throttles, epochs, and ledgers."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=15.0, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        return conn

    def _init_schema(self) -> None:
        with self._lock, self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS fault_rules (
                    rule_id TEXT PRIMARY KEY,
                    station_id TEXT NOT NULL,
                    action TEXT NOT NULL,
                    severity INTEGER NOT NULL,
                    derate_ratio REAL NOT NULL DEFAULT 1.0,
                    start_ts INTEGER NOT NULL,
                    end_ts INTEGER NOT NULL,
                    updated_at INTEGER NOT NULL,
                    reason TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_fault_rules_station ON fault_rules(station_id);

                CREATE TABLE IF NOT EXISTS grid_throttles (
                    schedule_id TEXT PRIMARY KEY,
                    feeder_id TEXT NOT NULL,
                    start_ts INTEGER NOT NULL,
                    end_ts INTEGER NOT NULL,
                    feeder_cap_kw REAL NOT NULL,
                    current_load_kw REAL NOT NULL,
                    max_concurrent_stalls INTEGER NOT NULL,
                    active_stalls INTEGER NOT NULL,
                    tariff_band TEXT NOT NULL,
                    updated_at INTEGER NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_grid_throttles_feeder ON grid_throttles(feeder_id);

                CREATE TABLE IF NOT EXISTS state_epochs (
                    domain_key TEXT PRIMARY KEY,
                    epoch_version INTEGER NOT NULL,
                    state_digest TEXT NOT NULL,
                    updated_at INTEGER NOT NULL
                );

                CREATE TABLE IF NOT EXISTS recall_ledgers (
                    ledger_id TEXT PRIMARY KEY,
                    query_id TEXT NOT NULL,
                    driver_id TEXT NOT NULL,
                    query_ts INTEGER NOT NULL,
                    fault_epoch INTEGER NOT NULL,
                    throttle_epoch INTEGER NOT NULL,
                    fault_digest TEXT NOT NULL,
                    throttle_digest TEXT NOT NULL,
                    recalled_count INTEGER NOT NULL,
                    playable_count INTEGER NOT NULL,
                    rejected_count INTEGER NOT NULL,
                    conserved INTEGER NOT NULL,
                    payload_json TEXT NOT NULL,
                    created_at INTEGER NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_recall_ledgers_created ON recall_ledgers(created_at DESC);

                CREATE TABLE IF NOT EXISTS reservation_holds (
                    hold_id TEXT PRIMARY KEY,
                    idempotency_key TEXT NOT NULL UNIQUE,
                    query_id TEXT NOT NULL,
                    driver_id TEXT NOT NULL,
                    station_id TEXT NOT NULL,
                    feeder_id TEXT NOT NULL,
                    held_stalls INTEGER NOT NULL,
                    held_kw REAL NOT NULL,
                    required_charge_kw REAL NOT NULL,
                    state TEXT NOT NULL,
                    created_at INTEGER NOT NULL,
                    expires_at INTEGER NOT NULL,
                    finalized_at INTEGER,
                    fault_epoch INTEGER NOT NULL,
                    throttle_epoch INTEGER NOT NULL,
                    fault_digest TEXT NOT NULL,
                    throttle_digest TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_reservation_holds_state ON reservation_holds(state, expires_at);
                CREATE INDEX IF NOT EXISTS idx_reservation_holds_query ON reservation_holds(query_id);

                CREATE TABLE IF NOT EXISTS reservation_receipts (
                    receipt_id TEXT PRIMARY KEY,
                    idempotency_key TEXT NOT NULL UNIQUE,
                    query_id TEXT NOT NULL,
                    driver_id TEXT NOT NULL,
                    decision TEXT NOT NULL,
                    status TEXT NOT NULL,
                    created_at INTEGER NOT NULL,
                    fault_epoch INTEGER NOT NULL,
                    throttle_epoch INTEGER NOT NULL,
                    fault_digest TEXT NOT NULL,
                    throttle_digest TEXT NOT NULL,
                    idempotent_replay INTEGER NOT NULL DEFAULT 0,
                    payload_json TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_reservation_receipts_created ON reservation_receipts(created_at DESC);
                """
            )
            now_ts = int(time.time())
            for domain_key in ("fault_barrier", "grid_throttler", "reservation_arbitrator"):
                row = conn.execute(
                    "SELECT domain_key FROM state_epochs WHERE domain_key = ?",
                    (domain_key,),
                ).fetchone()
                if row is None:
                    empty_digest = compute_stable_digest({"domain": domain_key, "items": []})
                    conn.execute(
                        "INSERT INTO state_epochs (domain_key, epoch_version, state_digest, updated_at) "
                        "VALUES (?, 1, ?, ?)",
                        (domain_key, empty_digest, now_ts),
                    )

    def get_journal_mode(self) -> str:
        """Return active SQLite journal mode (expected: wal)."""
        with self._lock, self._connect() as conn:
            row = conn.execute("PRAGMA journal_mode;").fetchone()
            return str(row[0]).lower() if row else ""

    def get_epoch(self, domain_key: str) -> tuple[int, str]:
        """Return (epoch_version, state_digest) for a state domain."""
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "SELECT epoch_version, state_digest FROM state_epochs WHERE domain_key = ?",
                (domain_key,),
            ).fetchone()
            if row is None:
                return 0, compute_stable_digest({"domain": domain_key, "items": []})
            return int(row["epoch_version"]), str(row["state_digest"])

    def _bump_epoch_locked(self, conn: sqlite3.Connection, domain_key: str, snapshot_items: list[dict[str, Any]]) -> tuple[int, str]:
        row = conn.execute(
            "SELECT epoch_version FROM state_epochs WHERE domain_key = ?",
            (domain_key,),
        ).fetchone()
        next_epoch = int(row["epoch_version"]) + 1 if row else 1
        digest = compute_stable_digest({"domain": domain_key, "epoch": next_epoch, "items": snapshot_items})
        now_ts = int(time.time())
        conn.execute(
            """
            INSERT INTO state_epochs (domain_key, epoch_version, state_digest, updated_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(domain_key) DO UPDATE SET
                epoch_version = excluded.epoch_version,
                state_digest = excluded.state_digest,
                updated_at = excluded.updated_at
            """,
            (domain_key, next_epoch, digest, now_ts),
        )
        return next_epoch, digest

    def upsert_fault_rules(self, rules: list[dict[str, Any]]) -> tuple[int, str]:
        """Persist fault rules and atomically advance fault_barrier epoch."""
        with self._lock, self._connect() as conn:
            for item in rules:
                conn.execute(
                    """
                    INSERT INTO fault_rules (
                        rule_id, station_id, action, severity, derate_ratio,
                        start_ts, end_ts, updated_at, reason
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(rule_id) DO UPDATE SET
                        station_id = excluded.station_id,
                        action = excluded.action,
                        severity = excluded.severity,
                        derate_ratio = excluded.derate_ratio,
                        start_ts = excluded.start_ts,
                        end_ts = excluded.end_ts,
                        updated_at = excluded.updated_at,
                        reason = excluded.reason
                    """,
                    (
                        str(item["rule_id"]),
                        str(item["station_id"]),
                        str(item["action"]),
                        int(item["severity"]),
                        float(item.get("derate_ratio", 1.0)),
                        int(item["start_ts"]),
                        int(item["end_ts"]),
                        int(item["updated_at"]),
                        str(item["reason"]),
                    ),
                )
            rows = conn.execute("SELECT * FROM fault_rules ORDER BY rule_id ASC").fetchall()
            snapshot = [dict(r) for r in rows]
            return self._bump_epoch_locked(conn, "fault_barrier", snapshot)

    def delete_fault_rule(self, rule_id: str) -> tuple[bool, int, str]:
        """Remove a fault rule by ID and advance fault_barrier epoch when removed."""
        with self._lock, self._connect() as conn:
            cur = conn.execute("DELETE FROM fault_rules WHERE rule_id = ?", (rule_id,))
            rows = conn.execute("SELECT * FROM fault_rules ORDER BY rule_id ASC").fetchall()
            snapshot = [dict(r) for r in rows]
            if cur.rowcount > 0:
                epoch, digest = self._bump_epoch_locked(conn, "fault_barrier", snapshot)
                return True, epoch, digest
            epoch, digest = self.get_epoch("fault_barrier")
            return False, epoch, digest

    def list_fault_rules(self, station_id: str | None = None) -> list[dict[str, Any]]:
        """Query persisted fault barrier rules, optionally filtered by station_id."""
        with self._lock, self._connect() as conn:
            if station_id:
                rows = conn.execute(
                    "SELECT * FROM fault_rules WHERE station_id = ? ORDER BY rule_id ASC",
                    (station_id,),
                ).fetchall()
            else:
                rows = conn.execute("SELECT * FROM fault_rules ORDER BY station_id ASC, rule_id ASC").fetchall()
            return [dict(r) for r in rows]

    def upsert_grid_throttles(self, schedules: list[dict[str, Any]]) -> tuple[int, str]:
        """Persist grid throttling schedules and atomically advance grid_throttler epoch."""
        now_ts = int(time.time())
        with self._lock, self._connect() as conn:
            for item in schedules:
                conn.execute(
                    """
                    INSERT INTO grid_throttles (
                        schedule_id, feeder_id, start_ts, end_ts, feeder_cap_kw,
                        current_load_kw, max_concurrent_stalls, active_stalls,
                        tariff_band, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(schedule_id) DO UPDATE SET
                        feeder_id = excluded.feeder_id,
                        start_ts = excluded.start_ts,
                        end_ts = excluded.end_ts,
                        feeder_cap_kw = excluded.feeder_cap_kw,
                        current_load_kw = excluded.current_load_kw,
                        max_concurrent_stalls = excluded.max_concurrent_stalls,
                        active_stalls = excluded.active_stalls,
                        tariff_band = excluded.tariff_band,
                        updated_at = excluded.updated_at
                    """,
                    (
                        str(item["schedule_id"]),
                        str(item["feeder_id"]),
                        int(item["start_ts"]),
                        int(item["end_ts"]),
                        float(item["feeder_cap_kw"]),
                        float(item["current_load_kw"]),
                        int(item["max_concurrent_stalls"]),
                        int(item["active_stalls"]),
                        str(item.get("tariff_band", "PEAK_SHEDDING")),
                        int(item.get("updated_at", now_ts)),
                    ),
                )
            rows = conn.execute("SELECT * FROM grid_throttles ORDER BY schedule_id ASC").fetchall()
            snapshot = [dict(r) for r in rows]
            return self._bump_epoch_locked(conn, "grid_throttler", snapshot)

    def list_grid_throttles(self, feeder_id: str | None = None) -> list[dict[str, Any]]:
        """Query persisted grid throttling schedules."""
        with self._lock, self._connect() as conn:
            if feeder_id:
                rows = conn.execute(
                    "SELECT * FROM grid_throttles WHERE feeder_id = ? ORDER BY start_ts ASC, schedule_id ASC",
                    (feeder_id,),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM grid_throttles ORDER BY feeder_id ASC, start_ts ASC, schedule_id ASC"
                ).fetchall()
            return [dict(r) for r in rows]

    def insert_ledger_record(self, record: dict[str, Any]) -> None:
        """Persist a recall conservation ledger entry."""
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO recall_ledgers (
                    ledger_id, query_id, driver_id, query_ts,
                    fault_epoch, throttle_epoch, fault_digest, throttle_digest,
                    recalled_count, playable_count, rejected_count, conserved,
                    payload_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    str(record["ledger_id"]),
                    str(record["query_id"]),
                    str(record["driver_id"]),
                    int(record["query_ts"]),
                    int(record["fault_epoch"]),
                    int(record["throttle_epoch"]),
                    str(record["fault_digest"]),
                    str(record["throttle_digest"]),
                    int(record["recalled_count"]),
                    int(record["playable_count"]),
                    int(record["rejected_count"]),
                    1 if record["conserved"] else 0,
                    json.dumps(record, ensure_ascii=False, sort_keys=True),
                    int(record["created_at"]),
                ),
            )

    def list_ledger_records(self, limit: int = 20) -> list[dict[str, Any]]:
        """Fetch most recent recall ledger entries."""
        with self._lock, self._connect() as conn:
            rows = conn.execute(
                "SELECT payload_json FROM recall_ledgers ORDER BY created_at DESC, ledger_id DESC LIMIT ?",
                (max(1, int(limit)),),
            ).fetchall()
            return [json.loads(str(r["payload_json"])) for r in rows]

    def get_ledger_record(self, ledger_id: str) -> dict[str, Any] | None:
        """Fetch a single ledger entry by ledger_id."""
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "SELECT payload_json FROM recall_ledgers WHERE ledger_id = ?",
                (ledger_id,),
            ).fetchone()
            return json.loads(str(row["payload_json"])) if row else None

    # ------------------------------------------------------------------
    # M8 reservation_arbitrator: serialized hold/divert quota transactions
    # ------------------------------------------------------------------

    @contextmanager
    def immediate_transaction(self):
        """Open a serialized BEGIN IMMEDIATE write transaction (WAL) with lock held until commit."""
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE;")
                yield conn
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    def get_epoch_conn(self, conn: sqlite3.Connection, domain_key: str) -> tuple[int, str]:
        """Read (epoch_version, state_digest) inside an open transaction."""
        row = conn.execute(
            "SELECT epoch_version, state_digest FROM state_epochs WHERE domain_key = ?",
            (domain_key,),
        ).fetchone()
        if row is None:
            return 0, compute_stable_digest({"domain": domain_key, "items": []})
        return int(row["epoch_version"]), str(row["state_digest"])

    def bump_epoch_conn(
        self,
        conn: sqlite3.Connection,
        domain_key: str,
        snapshot_items: list[dict[str, Any]],
    ) -> tuple[int, str]:
        """Advance a domain epoch inside an open transaction."""
        return self._bump_epoch_locked(conn, domain_key, snapshot_items)

    def purge_expired_holds_conn(self, conn: sqlite3.Connection, now_ts: int) -> int:
        """Expire HELD reservations whose TTL elapsed; freed stalls/kw immediately return to the pool."""
        cur = conn.execute(
            "UPDATE reservation_holds SET state = 'EXPIRED', finalized_at = ? "
            "WHERE state = 'HELD' AND expires_at <= ?",
            (now_ts, now_ts),
        )
        return int(cur.rowcount)

    def get_receipt_conn(self, conn: sqlite3.Connection, idempotency_key: str) -> dict[str, Any] | None:
        """Fetch a persisted reservation receipt by idempotency key inside a transaction."""
        row = conn.execute(
            "SELECT payload_json FROM reservation_receipts WHERE idempotency_key = ?",
            (idempotency_key,),
        ).fetchone()
        return json.loads(str(row["payload_json"])) if row else None

    def get_receipt(self, idempotency_key: str) -> dict[str, Any] | None:
        """Fetch a persisted reservation receipt by idempotency key."""
        with self._lock, self._connect() as conn:
            return self.get_receipt_conn(conn, idempotency_key)

    def active_holds_conn(self, conn: sqlite3.Connection, now_ts: int) -> list[dict[str, Any]]:
        """Return all currently HELD (non-expired) reservation rows inside a transaction."""
        rows = conn.execute(
            "SELECT * FROM reservation_holds WHERE state = 'HELD' AND expires_at > ? "
            "ORDER BY created_at ASC, hold_id ASC",
            (now_ts,),
        ).fetchall()
        return [dict(r) for r in rows]

    def throttle_rows_conn(self, conn: sqlite3.Connection) -> list[dict[str, Any]]:
        """Read the newest grid throttle schedule rows inside a transaction (no cache)."""
        rows = conn.execute(
            "SELECT * FROM grid_throttles ORDER BY feeder_id ASC, start_ts ASC, schedule_id ASC"
        ).fetchall()
        return [dict(r) for r in rows]

    def insert_hold_conn(self, conn: sqlite3.Connection, hold: dict[str, Any]) -> None:
        """Persist a HELD reservation row inside a transaction."""
        conn.execute(
            """
            INSERT INTO reservation_holds (
                hold_id, idempotency_key, query_id, driver_id, station_id, feeder_id,
                held_stalls, held_kw, required_charge_kw, state, created_at, expires_at,
                finalized_at, fault_epoch, throttle_epoch, fault_digest, throttle_digest
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                str(hold["hold_id"]),
                str(hold["idempotency_key"]),
                str(hold["query_id"]),
                str(hold["driver_id"]),
                str(hold["station_id"]),
                str(hold["feeder_id"]),
                int(hold["held_stalls"]),
                float(hold["held_kw"]),
                float(hold["required_charge_kw"]),
                str(hold["state"]),
                int(hold["created_at"]),
                int(hold["expires_at"]),
                hold.get("finalized_at"),
                int(hold["fault_epoch"]),
                int(hold["throttle_epoch"]),
                str(hold["fault_digest"]),
                str(hold["throttle_digest"]),
            ),
        )

    def insert_receipt_conn(self, conn: sqlite3.Connection, receipt: dict[str, Any]) -> None:
        """Persist a reservation decision receipt inside a transaction."""
        conn.execute(
            """
            INSERT INTO reservation_receipts (
                receipt_id, idempotency_key, query_id, driver_id, decision, status,
                created_at, fault_epoch, throttle_epoch, fault_digest, throttle_digest,
                idempotent_replay, payload_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                str(receipt["receipt_id"]),
                str(receipt["idempotency_key"]),
                str(receipt["query_id"]),
                str(receipt["driver_id"]),
                str(receipt["decision"]),
                str(receipt["status"]),
                int(receipt["created_at"]),
                int(receipt["fault_epoch"]),
                int(receipt["throttle_epoch"]),
                str(receipt["fault_digest"]),
                str(receipt["throttle_digest"]),
                1 if receipt.get("idempotent_replay") else 0,
                json.dumps(receipt, ensure_ascii=False, sort_keys=True),
            ),
        )

    def update_receipt_payload_conn(self, conn: sqlite3.Connection, receipt: dict[str, Any]) -> None:
        """Overwrite a reservation receipt payload (e.g. increment idempotent replay counter)."""
        conn.execute(
            "UPDATE reservation_receipts SET idempotent_replay = ?, payload_json = ? WHERE receipt_id = ?",
            (
                1 if receipt.get("idempotent_replay") else 0,
                json.dumps(receipt, ensure_ascii=False, sort_keys=True),
                str(receipt["receipt_id"]),
            ),
        )

    def finalize_hold_conn(
        self,
        conn: sqlite3.Connection,
        hold_id: str,
        terminal_state: str,
        finalized_at: int,
    ) -> dict[str, Any] | None:
        """Transition a HELD reservation to CONFIRMED / RELEASED / CANCELLED inside a transaction."""
        row = conn.execute(
            "SELECT * FROM reservation_holds WHERE hold_id = ?",
            (hold_id,),
        ).fetchone()
        if row is None:
            return None
        hold = dict(row)
        if hold["state"] != "HELD":
            return hold
        conn.execute(
            "UPDATE reservation_holds SET state = ?, finalized_at = ? WHERE hold_id = ?",
            (terminal_state, finalized_at, hold_id),
        )
        hold["state"] = terminal_state
        hold["finalized_at"] = finalized_at
        return hold

    def get_hold(self, hold_id: str) -> dict[str, Any] | None:
        """Fetch a single reservation hold by hold_id."""
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM reservation_holds WHERE hold_id = ?",
                (hold_id,),
            ).fetchone()
            return dict(row) if row else None

    def list_active_holds(self, now_ts: int | None = None) -> list[dict[str, Any]]:
        """List all currently HELD reservations (purges expired rows first)."""
        ts = int(time.time()) if now_ts is None else int(now_ts)
        with self.immediate_transaction() as conn:
            self.purge_expired_holds_conn(conn, ts)
            return self.active_holds_conn(conn, ts)

    def list_recent_receipts(self, limit: int = 20) -> list[dict[str, Any]]:
        """Fetch most recent reservation decision receipts."""
        with self._lock, self._connect() as conn:
            rows = conn.execute(
                "SELECT payload_json FROM reservation_receipts "
                "ORDER BY created_at DESC, receipt_id DESC LIMIT ?",
                (max(1, int(limit)),),
            ).fetchall()
            return [json.loads(str(r["payload_json"])) for r in rows]
