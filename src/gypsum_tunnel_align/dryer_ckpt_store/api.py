"""SQLite WAL repository for dryer rule versions, commits, and tier checkpoints."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import json
import sqlite3
import threading
from typing import Any, Iterator, Mapping, Sequence

from gypsum_tunnel_align.dryer_ckpt_store.types import (
    AssemblyRow,
    CommitFoldRow,
    CommitOutcome,
    DryerRuleVersion,
    FragmentRow,
    OptimisticLockError,
    RetractOutcome,
    RetractionConflictError,
    RuleVersionNotFoundError,
    TierCheckpointRow,
    TierDeltaPayload,
    ValveCheckpointRow,
)

DEFAULT_RULE_V1 = DryerRuleVersion("v1.0-std-gypsum", 12.5, 175.0, 0.05, 4.0, 2.5, True, 1)
DEFAULT_RULE_V2 = DryerRuleVersion("v2.0-high-density", 10.8, 168.0, 0.035, 3.0, 1.8, False, 1)

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS dryer_rule_versions (
    rule_version TEXT PRIMARY KEY, target_wetness_pct REAL NOT NULL, max_exhaust_temp_c REAL NOT NULL,
    valve_step_lr REAL NOT NULL, drift_temp_scale REAL NOT NULL, max_grad_norm REAL NOT NULL,
    is_active INTEGER NOT NULL DEFAULT 0, lock_epoch INTEGER NOT NULL DEFAULT 1, created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS deck_commits (
    batch_key TEXT NOT NULL, rule_version TEXT NOT NULL, record_count INTEGER NOT NULL,
    retracted INTEGER NOT NULL DEFAULT 0, payload_digest TEXT NOT NULL, deltas_json TEXT NOT NULL,
    committed_at TEXT NOT NULL, commit_seq INTEGER, valve_applied INTEGER NOT NULL DEFAULT 1,
    PRIMARY KEY (batch_key, rule_version),
    FOREIGN KEY (rule_version) REFERENCES dryer_rule_versions(rule_version)
);
CREATE TABLE IF NOT EXISTS tier_checkpoints (
    rule_version TEXT NOT NULL, zone_id TEXT NOT NULL, deck_level INTEGER NOT NULL, active_count INTEGER NOT NULL,
    anchor_wetness_q TEXT NOT NULL, anchor_temp_q TEXT NOT NULL, sum_wet_dev_q TEXT NOT NULL,
    sum_wet_sq_q TEXT NOT NULL, sum_temp_dev_q TEXT NOT NULL, sum_temp_sq_q TEXT NOT NULL,
    sum_valve_grad_q TEXT NOT NULL, lock_version INTEGER NOT NULL DEFAULT 1, digest TEXT NOT NULL,
    updated_at TEXT NOT NULL, PRIMARY KEY (rule_version, zone_id, deck_level),
    FOREIGN KEY (rule_version) REFERENCES dryer_rule_versions(rule_version)
);
CREATE TABLE IF NOT EXISTS valve_checkpoints (
    rule_version TEXT PRIMARY KEY, step_index INTEGER NOT NULL DEFAULT 0,
    micro_batches_folded INTEGER NOT NULL DEFAULT 0, openings_json TEXT NOT NULL DEFAULT '{}',
    pending_counts_json TEXT NOT NULL DEFAULT '{}', pending_grad_q_json TEXT NOT NULL DEFAULT '{}',
    valve_epoch INTEGER NOT NULL DEFAULT 1, updated_at TEXT NOT NULL,
    FOREIGN KEY (rule_version) REFERENCES dryer_rule_versions(rule_version)
);
CREATE TABLE IF NOT EXISTS batch_assemblies (
    batch_key TEXT NOT NULL, rule_version TEXT NOT NULL, status TEXT NOT NULL,
    fragment_total INTEGER NOT NULL DEFAULT 0, fragment_count INTEGER NOT NULL DEFAULT 0,
    sample_count INTEGER NOT NULL DEFAULT 0, active_count INTEGER NOT NULL DEFAULT 0,
    watermark_ts INTEGER, merged_deltas_json TEXT NOT NULL DEFAULT '[]', assembly_digest TEXT NOT NULL DEFAULT '',
    retention_mode TEXT NOT NULL DEFAULT 'delta_only', raw_bytes INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL, updated_at TEXT NOT NULL, finalized_at TEXT,
    PRIMARY KEY (batch_key, rule_version),
    FOREIGN KEY (rule_version) REFERENCES dryer_rule_versions(rule_version)
);
CREATE TABLE IF NOT EXISTS batch_fragments (
    fragment_id TEXT NOT NULL, batch_key TEXT NOT NULL, rule_version TEXT NOT NULL,
    fragment_index INTEGER NOT NULL DEFAULT 0, sample_count INTEGER NOT NULL DEFAULT 0,
    active_count INTEGER NOT NULL DEFAULT 0, delta_json TEXT NOT NULL, received_at TEXT NOT NULL,
    PRIMARY KEY (batch_key, rule_version, fragment_id),
    FOREIGN KEY (batch_key, rule_version) REFERENCES batch_assemblies(batch_key, rule_version)
);
CREATE TABLE IF NOT EXISTS assembly_samples (
    batch_key TEXT NOT NULL, rule_version TEXT NOT NULL, sample_id TEXT NOT NULL,
    fragment_id TEXT NOT NULL, zone_id TEXT NOT NULL, deck_level INTEGER NOT NULL, event_ts INTEGER NOT NULL,
    payload_json TEXT, payload_bytes INTEGER NOT NULL DEFAULT 0, retained INTEGER NOT NULL DEFAULT 1,
    ingested_active INTEGER NOT NULL DEFAULT 0, received_at TEXT NOT NULL,
    PRIMARY KEY (batch_key, rule_version, sample_id),
    FOREIGN KEY (batch_key, rule_version) REFERENCES batch_assemblies(batch_key, rule_version)
);
CREATE INDEX IF NOT EXISTS idx_assembly_samples_lookup ON assembly_samples(batch_key, rule_version, sample_id);
"""


def _utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _tier_digest(rule_version: str, zone_id: str, deck_level: int, vals: Sequence[int]) -> str:
    return hashlib.sha256("|".join([rule_version, zone_id, str(deck_level), *(str(v) for v in vals)]).encode()).hexdigest()[:16]


class DryerCheckpointStore:
    """Transactional SQLite WAL store with optimistic locking and version isolation."""

    def __init__(self, db_path: str = ":memory:") -> None:
        self._db_path = db_path
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(db_path, timeout=10.0, isolation_level=None, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.execute("PRAGMA foreign_keys = ON;")
            if db_path != ":memory:":
                self._conn.execute("PRAGMA journal_mode = WAL;")
                self._conn.execute("PRAGMA synchronous = NORMAL;")
            self._conn.executescript(_SCHEMA_SQL)
            self._migrate_schema(self._conn)
            if self._conn.execute("SELECT COUNT(*) FROM dryer_rule_versions").fetchone()[0] == 0:
                self.register_rule_version(DEFAULT_RULE_V1, activate=True)
                self.register_rule_version(DEFAULT_RULE_V2, activate=False)

    @staticmethod
    def _migrate_schema(conn: sqlite3.Connection) -> None:
        """Add recovery-era columns to databases created by the initial snapshot."""
        columns = {str(r["name"]) for r in conn.execute("PRAGMA table_info(deck_commits)").fetchall()}
        if "commit_seq" not in columns:
            conn.execute("ALTER TABLE deck_commits ADD COLUMN commit_seq INTEGER")
        if "valve_applied" not in columns:
            conn.execute("ALTER TABLE deck_commits ADD COLUMN valve_applied INTEGER NOT NULL DEFAULT 1")
        conn.execute("UPDATE deck_commits SET commit_seq = rowid WHERE commit_seq IS NULL")

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    @contextmanager
    def _immediate_tx(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                yield self._conn
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    @staticmethod
    def _to_rule(r: sqlite3.Row) -> DryerRuleVersion:
        return DryerRuleVersion(
            str(r["rule_version"]), float(r["target_wetness_pct"]), float(r["max_exhaust_temp_c"]),
            float(r["valve_step_lr"]), float(r["drift_temp_scale"]), float(r["max_grad_norm"]),
            bool(r["is_active"]), int(r["lock_epoch"]), str(r["created_at"]),
        )

    def register_rule_version(self, rule: DryerRuleVersion, activate: bool = False) -> DryerRuleVersion:
        now, flag = rule.created_at or _utc_now(), 1 if activate else 0
        with self._immediate_tx() as conn:
            if activate:
                conn.execute("UPDATE dryer_rule_versions SET is_active=0, lock_epoch=lock_epoch+1")
            conn.execute(
                "INSERT INTO dryer_rule_versions VALUES (?,?,?,?,?,?,?,?,?) "
                "ON CONFLICT(rule_version) DO UPDATE SET target_wetness_pct=excluded.target_wetness_pct, "
                "max_exhaust_temp_c=excluded.max_exhaust_temp_c, valve_step_lr=excluded.valve_step_lr, "
                "drift_temp_scale=excluded.drift_temp_scale, max_grad_norm=excluded.max_grad_norm, "
                "is_active=CASE WHEN ?=1 THEN 1 ELSE dryer_rule_versions.is_active END",
                (rule.rule_version, rule.target_wetness_pct, rule.max_exhaust_temp_c, rule.valve_step_lr,
                 rule.drift_temp_scale, rule.max_grad_norm, flag, max(1, rule.lock_epoch), now, flag),
            )
            return self._to_rule(conn.execute("SELECT * FROM dryer_rule_versions WHERE rule_version=?", (rule.rule_version,)).fetchone())

    def get_active_rule(self) -> DryerRuleVersion:
        with self._lock:
            row = self._conn.execute("SELECT * FROM dryer_rule_versions WHERE is_active=1 LIMIT 1").fetchone()
            if row is None:
                raise RuleVersionNotFoundError("No active dryer rule version configured")
            return self._to_rule(row)

    def list_rule_versions(self) -> tuple[DryerRuleVersion, ...]:
        with self._lock:
            return tuple(self._to_rule(r) for r in self._conn.execute("SELECT * FROM dryer_rule_versions ORDER BY rule_version ASC"))

    def switch_active_rule(self, target_version: str, expected_lock_epoch: int | None = None) -> DryerRuleVersion:
        """Atomically switch or roll back active rule version with optimistic locking."""
        with self._immediate_tx() as conn:
            cur = conn.execute("SELECT * FROM dryer_rule_versions WHERE is_active=1 LIMIT 1").fetchone()
            if cur is None:
                raise RuleVersionNotFoundError("No active dryer rule version")
            if expected_lock_epoch is not None and int(cur["lock_epoch"]) != expected_lock_epoch:
                raise OptimisticLockError(f"Active rule epoch conflict: expected {expected_lock_epoch}, actual {cur['lock_epoch']}")
            tgt = conn.execute("SELECT * FROM dryer_rule_versions WHERE rule_version=?", (target_version,)).fetchone()
            if tgt is None:
                raise RuleVersionNotFoundError(f"Unknown rule_version: {target_version}")
            new_epoch = max(int(cur["lock_epoch"]), int(tgt["lock_epoch"])) + 1
            conn.execute("UPDATE dryer_rule_versions SET is_active=0, lock_epoch=?", (new_epoch,))
            conn.execute("UPDATE dryer_rule_versions SET is_active=1, lock_epoch=? WHERE rule_version=?", (new_epoch, target_version))
            return self._to_rule(conn.execute("SELECT * FROM dryer_rule_versions WHERE rule_version=?", (target_version,)).fetchone())

    def _compute_version_digest(self, conn: sqlite3.Connection, rule_version: str) -> str:
        rows = conn.execute(
            "SELECT zone_id, deck_level, active_count, digest FROM tier_checkpoints WHERE rule_version=? ORDER BY zone_id, deck_level",
            (rule_version,),
        ).fetchall()
        tiers = [(r["zone_id"], int(r["deck_level"]), int(r["active_count"]), r["digest"]) for r in rows if int(r["active_count"]) > 0]
        return hashlib.sha256(json.dumps({"rule_version": rule_version, "tiers": tiers}, separators=(",", ":")).encode()).hexdigest()[:16]

    def _apply_deltas(self, conn: sqlite3.Connection, rule_version: str, deltas: Sequence[TierDeltaPayload], sign: int, now: str) -> None:
        for d in deltas:
            row = conn.execute(
                "SELECT * FROM tier_checkpoints WHERE rule_version=? AND zone_id=? AND deck_level=?",
                (rule_version, d.zone_id, d.deck_level),
            ).fetchone()
            dv = (d.active_count, d.sum_wet_dev_q, d.sum_wet_sq_q, d.sum_temp_dev_q, d.sum_temp_sq_q, d.sum_valve_grad_q)
            if row is None:
                if sign < 0:
                    raise OptimisticLockError(f"Cannot retract missing tier ({d.zone_id}, {d.deck_level})")
                conn.execute(
                    "INSERT INTO tier_checkpoints VALUES (?,?,?,?,?,?,?,?,?,?,?,1,?,?)",
                    (rule_version, d.zone_id, d.deck_level, d.active_count, str(d.anchor_wetness_q), str(d.anchor_temp_q),
                     *(str(v) for v in dv[1:]), _tier_digest(rule_version, d.zone_id, d.deck_level, dv), now),
                )
            else:
                expected_lock = int(row["lock_version"])
                cv = tuple(int(row[k]) for k in ("active_count", "sum_wet_dev_q", "sum_wet_sq_q", "sum_temp_dev_q", "sum_temp_sq_q", "sum_valve_grad_q"))
                nv = tuple(c + sign * x for c, x in zip(cv, dv))
                if nv[0] < 0:
                    raise OptimisticLockError(f"Negative active_count on ({d.zone_id}, {d.deck_level})")
                cur = conn.execute(
                    "UPDATE tier_checkpoints SET active_count=?, sum_wet_dev_q=?, sum_wet_sq_q=?, sum_temp_dev_q=?, "
                    "sum_temp_sq_q=?, sum_valve_grad_q=?, lock_version=lock_version+1, digest=?, updated_at=? "
                    "WHERE rule_version=? AND zone_id=? AND deck_level=? AND lock_version=?",
                    (nv[0], *(str(v) for v in nv[1:]), _tier_digest(rule_version, d.zone_id, d.deck_level, nv), now,
                     rule_version, d.zone_id, d.deck_level, expected_lock),
                )
                if cur.rowcount != 1:
                    raise OptimisticLockError(f"Optimistic lock conflict on ({d.zone_id}, {d.deck_level})")

    def commit_tier_deltas(
        self, batch_key: str, rule_version: str, deltas: Sequence[TierDeltaPayload],
        payload_digest: str, expected_lock_epoch: int | None = None,
        apply_valve_step: bool = True,
    ) -> CommitOutcome:
        """Idempotently commit fixed-point tier deltas under an optimistic lock check."""
        now = _utc_now()
        with self._immediate_tx() as conn:
            rule_row = conn.execute("SELECT * FROM dryer_rule_versions WHERE rule_version=?", (rule_version,)).fetchone()
            if rule_row is None:
                raise RuleVersionNotFoundError(f"Unknown rule_version: {rule_version}")
            if expected_lock_epoch is not None and int(rule_row["lock_epoch"]) != expected_lock_epoch:
                raise OptimisticLockError(f"Commit lock_epoch conflict: expected {expected_lock_epoch}, actual {rule_row['lock_epoch']}")
            existing = conn.execute("SELECT * FROM deck_commits WHERE batch_key=? AND rule_version=?", (batch_key, rule_version)).fetchone()
            if existing is not None:
                return CommitOutcome(batch_key, rule_version, True, int(existing["record_count"]), self._compute_version_digest(conn, rule_version), int(rule_row["lock_epoch"]))
            total = sum(d.active_count for d in deltas)
            next_seq = int(conn.execute("SELECT COALESCE(MAX(commit_seq), 0) + 1 FROM deck_commits").fetchone()[0])
            conn.execute(
                "INSERT INTO deck_commits "
                "(batch_key, rule_version, record_count, retracted, payload_digest, deltas_json, "
                "committed_at, commit_seq, valve_applied) VALUES (?,?,?,0,?,?,?,?,?)",
                (batch_key, rule_version, total, payload_digest, json.dumps([d.to_serializable() for d in deltas], separators=(",", ":")),
                 now, next_seq, 1 if apply_valve_step else 0),
            )
            self._apply_deltas(conn, rule_version, deltas, sign=1, now=now)
            return CommitOutcome(batch_key, rule_version, False, total, self._compute_version_digest(conn, rule_version), int(rule_row["lock_epoch"]))

    def retract_commit(
        self, batch_key: str, rule_version: str, expected_lock_epoch: int | None = None
    ) -> RetractOutcome:
        """Atomically retract a committed batch's exact fixed-point deltas (idempotent replay)."""
        now = _utc_now()
        with self._immediate_tx() as conn:
            rule_row = conn.execute("SELECT * FROM dryer_rule_versions WHERE rule_version=?", (rule_version,)).fetchone()
            if rule_row is None:
                raise RuleVersionNotFoundError(f"Unknown rule_version: {rule_version}")
            if expected_lock_epoch is not None and int(rule_row["lock_epoch"]) != expected_lock_epoch:
                raise OptimisticLockError(
                    f"Retract lock_epoch conflict: expected {expected_lock_epoch}, actual {rule_row['lock_epoch']}"
                )
            row = conn.execute("SELECT * FROM deck_commits WHERE batch_key=? AND rule_version=?", (batch_key, rule_version)).fetchone()
            if row is None:
                raise KeyError(f"Commit not found for batch_key={batch_key}, rule={rule_version}")
            if int(row["retracted"]) == 1:
                return RetractOutcome(batch_key, rule_version, True, 0, self._compute_version_digest(conn, rule_version))
            deltas = [TierDeltaPayload.from_serializable(x) for x in json.loads(str(row["deltas_json"]))]
            self._apply_deltas(conn, rule_version, deltas, sign=-1, now=now)
            conn.execute("UPDATE deck_commits SET retracted=1 WHERE batch_key=? AND rule_version=?", (batch_key, rule_version))
            return RetractOutcome(batch_key, rule_version, False, int(row["record_count"]), self._compute_version_digest(conn, rule_version))

    def retract_commit_strict(
        self, batch_key: str, rule_version: str, expected_lock_epoch: int | None = None,
    ) -> RetractOutcome:
        """CAS-style retraction that rejects missing/already-retracted batches and stale epochs.

        Concurrent strict retractions of the same batch serialize on ``BEGIN IMMEDIATE``;
        the loser observes ``retracted=1`` and receives :class:`RetractionConflictError`.
        """
        now = _utc_now()
        with self._immediate_tx() as conn:
            rule_row = conn.execute("SELECT * FROM dryer_rule_versions WHERE rule_version=?", (rule_version,)).fetchone()
            if rule_row is None:
                raise RuleVersionNotFoundError(f"Unknown rule_version: {rule_version}")
            if expected_lock_epoch is not None and int(rule_row["lock_epoch"]) != expected_lock_epoch:
                raise OptimisticLockError(
                    f"Retract lock_epoch conflict: expected {expected_lock_epoch}, actual {rule_row['lock_epoch']}"
                )
            row = conn.execute("SELECT * FROM deck_commits WHERE batch_key=? AND rule_version=?", (batch_key, rule_version)).fetchone()
            if row is None:
                raise KeyError(f"Commit not found for batch_key={batch_key}, rule={rule_version}")
            if int(row["retracted"]) == 1:
                raise RetractionConflictError(
                    f"Batch {batch_key}@{rule_version} already retracted; concurrent/duplicate retraction rejected"
                )
            deltas = [TierDeltaPayload.from_serializable(x) for x in json.loads(str(row["deltas_json"]))]
            self._apply_deltas(conn, rule_version, deltas, sign=-1, now=now)
            cur = conn.execute(
                "UPDATE deck_commits SET retracted=1 WHERE batch_key=? AND rule_version=? AND retracted=0",
                (batch_key, rule_version),
            )
            if cur.rowcount != 1:
                raise RetractionConflictError(f"Retraction CAS lost for batch_key={batch_key}, rule={rule_version}")
            return RetractOutcome(batch_key, rule_version, False, int(row["record_count"]), self._compute_version_digest(conn, rule_version))

    def load_tier_checkpoints(self, rule_version: str) -> tuple[TierCheckpointRow, ...]:
        """Load all isolated tier checkpoints belonging strictly to rule_version."""
        with self._lock:
            rows = self._conn.execute("SELECT * FROM tier_checkpoints WHERE rule_version=? ORDER BY zone_id, deck_level", (rule_version,)).fetchall()
            return tuple(
                TierCheckpointRow(
                    str(r["rule_version"]), str(r["zone_id"]), int(r["deck_level"]), int(r["active_count"]),
                    int(r["anchor_wetness_q"]), int(r["anchor_temp_q"]), int(r["sum_wet_dev_q"]), int(r["sum_wet_sq_q"]),
                    int(r["sum_temp_dev_q"]), int(r["sum_temp_sq_q"]), int(r["sum_valve_grad_q"]),
                    int(r["lock_version"]), str(r["digest"]), str(r["updated_at"]),
                )
                for r in rows
            )

    def list_commits(self, rule_version: str | None = None) -> list[dict[str, object]]:
        with self._lock:
            sql = "SELECT batch_key, rule_version, record_count, retracted, payload_digest, committed_at FROM deck_commits"
            params = (rule_version,) if rule_version is not None else ()
            if rule_version is not None:
                sql += " WHERE rule_version=?"
            rows = self._conn.execute(sql + " ORDER BY committed_at ASC, batch_key ASC", params).fetchall()
            return [
                {"batch_key": str(r["batch_key"]), "rule_version": str(r["rule_version"]), "record_count": int(r["record_count"]),
                 "retracted": bool(r["retracted"]), "payload_digest": str(r["payload_digest"]), "committed_at": str(r["committed_at"])}
                for r in rows
            ]

    def version_digest(self, rule_version: str) -> str:
        with self._lock:
            return self._compute_version_digest(self._conn, rule_version)

    # ------------------------------------------------------------------
    # Durable valve projection (openings + pending gradient progress)
    # ------------------------------------------------------------------

    def save_valve_checkpoint(
        self, rule_version: str, *, step_index: int, micro_batches_folded: int,
        openings_pct: Mapping[str, float], zone_counts: Mapping[str, int],
        zone_grad_sums_q: Mapping[str, int],
    ) -> ValveCheckpointRow:
        """Upsert the full valve controller snapshot for one rule version."""
        now = _utc_now()
        openings_json = json.dumps({k: float(v) for k, v in sorted(openings_pct.items())}, separators=(",", ":"))
        counts_json = json.dumps({k: int(v) for k, v in sorted(zone_counts.items())}, separators=(",", ":"))
        grads_json = json.dumps({k: str(int(v)) for k, v in sorted(zone_grad_sums_q.items())}, separators=(",", ":"))
        with self._immediate_tx() as conn:
            conn.execute(
                "INSERT INTO valve_checkpoints "
                "(rule_version, step_index, micro_batches_folded, openings_json, pending_counts_json, "
                "pending_grad_q_json, valve_epoch, updated_at) VALUES (?,?,?,?,?,?,1,?) "
                "ON CONFLICT(rule_version) DO UPDATE SET step_index=excluded.step_index, "
                "micro_batches_folded=excluded.micro_batches_folded, openings_json=excluded.openings_json, "
                "pending_counts_json=excluded.pending_counts_json, pending_grad_q_json=excluded.pending_grad_q_json, "
                "valve_epoch=valve_checkpoints.valve_epoch+1, updated_at=excluded.updated_at",
                (rule_version, int(step_index), int(micro_batches_folded), openings_json, counts_json, grads_json, now),
            )
            return self.load_valve_checkpoint(rule_version)  # type: ignore[return-value]

    def load_valve_checkpoint(self, rule_version: str) -> ValveCheckpointRow | None:
        with self._lock:
            r = self._conn.execute(
                "SELECT * FROM valve_checkpoints WHERE rule_version=?", (rule_version,)
            ).fetchone()
        if r is None:
            return None
        return ValveCheckpointRow(
            rule_version=str(r["rule_version"]), step_index=int(r["step_index"]),
            micro_batches_folded=int(r["micro_batches_folded"]),
            openings_pct={k: float(v) for k, v in json.loads(str(r["openings_json"])).items()},
            zone_counts={k: int(v) for k, v in json.loads(str(r["pending_counts_json"])).items()},
            zone_grad_sums_q={k: int(v) for k, v in json.loads(str(r["pending_grad_q_json"])).items()},
            valve_epoch=int(r["valve_epoch"]), updated_at=str(r["updated_at"]),
        )

    # ------------------------------------------------------------------
    # Logical batch reassembly (out-of-order fragments + sample retention)
    # ------------------------------------------------------------------

    def save_assembly(self, row: AssemblyRow) -> None:
        """Insert or update a batch assembly progress row."""
        with self._immediate_tx() as conn:
            conn.execute(
                "INSERT INTO batch_assemblies "
                "(batch_key, rule_version, status, fragment_total, fragment_count, sample_count, active_count, "
                "watermark_ts, merged_deltas_json, assembly_digest, retention_mode, raw_bytes, "
                "created_at, updated_at, finalized_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) "
                "ON CONFLICT(batch_key, rule_version) DO UPDATE SET status=excluded.status, "
                "fragment_total=excluded.fragment_total, fragment_count=excluded.fragment_count, "
                "sample_count=excluded.sample_count, active_count=excluded.active_count, "
                "watermark_ts=excluded.watermark_ts, merged_deltas_json=excluded.merged_deltas_json, "
                "assembly_digest=excluded.assembly_digest, retention_mode=excluded.retention_mode, "
                "raw_bytes=excluded.raw_bytes, updated_at=excluded.updated_at, finalized_at=excluded.finalized_at",
                (row.batch_key, row.rule_version, row.status, row.fragment_total, row.fragment_count,
                 row.sample_count, row.active_count, row.watermark_ts, row.merged_deltas_json, row.assembly_digest,
                 row.retention_mode, row.raw_bytes, row.created_at, row.updated_at, row.finalized_at),
            )

    @staticmethod
    def _to_assembly_row(r: sqlite3.Row) -> AssemblyRow:
        return AssemblyRow(
            batch_key=str(r["batch_key"]), rule_version=str(r["rule_version"]), status=str(r["status"]),
            fragment_total=int(r["fragment_total"]), fragment_count=int(r["fragment_count"]),
            sample_count=int(r["sample_count"]), active_count=int(r["active_count"]),
            watermark_ts=None if r["watermark_ts"] is None else int(r["watermark_ts"]),
            merged_deltas_json=str(r["merged_deltas_json"]), assembly_digest=str(r["assembly_digest"]),
            retention_mode=str(r["retention_mode"]), raw_bytes=int(r["raw_bytes"]),
            created_at=str(r["created_at"]), updated_at=str(r["updated_at"]),
            finalized_at=None if r["finalized_at"] is None else str(r["finalized_at"]),
        )

    def get_assembly(self, batch_key: str, rule_version: str) -> AssemblyRow | None:
        with self._lock:
            r = self._conn.execute(
                "SELECT * FROM batch_assemblies WHERE batch_key=? AND rule_version=?",
                (batch_key, rule_version),
            ).fetchone()
        return self._to_assembly_row(r) if r is not None else None

    def list_assemblies(self, status: str | None = None) -> tuple[AssemblyRow, ...]:
        sql = "SELECT * FROM batch_assemblies"
        params: tuple[Any, ...] = ()
        if status is not None:
            sql += " WHERE status=?"
            params = (status,)
        sql += " ORDER BY rowid ASC"
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
        return tuple(self._to_assembly_row(r) for r in rows)

    def add_fragment(
        self, *, fragment_id: str, batch_key: str, rule_version: str, fragment_index: int,
        sample_count: int, active_count: int, delta_json: str,
    ) -> bool:
        """Insert a fragment ledger row; return False when the fragment id is a retransmit."""
        now = _utc_now()
        with self._immediate_tx() as conn:
            cur = conn.execute(
                "INSERT OR IGNORE INTO batch_fragments "
                "(fragment_id, batch_key, rule_version, fragment_index, sample_count, active_count, delta_json, received_at) "
                "VALUES (?,?,?,?,?,?,?,?)",
                (fragment_id, batch_key, rule_version, int(fragment_index), int(sample_count),
                 int(active_count), delta_json, now),
            )
            return cur.rowcount == 1

    def list_fragments(self, batch_key: str, rule_version: str) -> tuple[FragmentRow, ...]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM batch_fragments WHERE batch_key=? AND rule_version=? "
                "ORDER BY fragment_index ASC, rowid ASC",
                (batch_key, rule_version),
            ).fetchall()
        return tuple(
            FragmentRow(
                fragment_id=str(r["fragment_id"]), batch_key=str(r["batch_key"]),
                rule_version=str(r["rule_version"]), fragment_index=int(r["fragment_index"]),
                sample_count=int(r["sample_count"]), active_count=int(r["active_count"]),
                delta_json=str(r["delta_json"]), received_at=str(r["received_at"]),
            )
            for r in rows
        )

    def existing_assembly_sample_ids(self, batch_key: str, rule_version: str) -> set[str]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT sample_id FROM assembly_samples WHERE batch_key=? AND rule_version=?",
                (batch_key, rule_version),
            ).fetchall()
        return {str(r["sample_id"]) for r in rows}

    def add_assembly_samples(self, rows: Sequence[tuple[Any, ...]]) -> int:
        """Bulk-insert retained raw sample rows; duplicate sample ids are ignored."""
        if not rows:
            return 0
        with self._immediate_tx() as conn:
            conn.executemany(
                "INSERT OR IGNORE INTO assembly_samples "
                "(batch_key, rule_version, sample_id, fragment_id, zone_id, deck_level, event_ts, "
                "payload_json, payload_bytes, retained, ingested_active, received_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                rows,
            )
        return len(rows)

    def count_assembly_samples(self, batch_key: str, rule_version: str) -> int:
        with self._lock:
            return int(self._conn.execute(
                "SELECT COUNT(*) FROM assembly_samples WHERE batch_key=? AND rule_version=?",
                (batch_key, rule_version),
            ).fetchone()[0])

    def assembly_payload_bytes(self, batch_key: str, rule_version: str) -> int:
        with self._lock:
            return int(self._conn.execute(
                "SELECT COALESCE(SUM(payload_bytes), 0) FROM assembly_samples "
                "WHERE batch_key=? AND rule_version=? AND retained=1",
                (batch_key, rule_version),
            ).fetchone()[0])

    def retained_totals(self) -> tuple[int, int]:
        """Return (retained sample rows with payload, total payload bytes)."""
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) AS n, COALESCE(SUM(payload_bytes), 0) AS b FROM assembly_samples WHERE retained=1"
            ).fetchone()
        return int(row["n"]), int(row["b"])

    def purge_assembly_payloads(self, batch_key: str, rule_version: str) -> int:
        """Drop raw payloads for one assembly while keeping sample-id dedup index rows."""
        with self._immediate_tx() as conn:
            cur = conn.execute(
                "UPDATE assembly_samples SET payload_json=NULL, payload_bytes=0, retained=0 "
                "WHERE batch_key=? AND rule_version=? AND retained=1",
                (batch_key, rule_version),
            )
            conn.execute(
                "UPDATE batch_assemblies SET raw_bytes=0, updated_at=? WHERE batch_key=? AND rule_version=?",
                (_utc_now(), batch_key, rule_version),
            )
            return int(cur.rowcount)

    def list_finalized_assemblies_for_eviction(self) -> tuple[AssemblyRow, ...]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM batch_assemblies WHERE status='finalized' ORDER BY finalized_at ASC, rowid ASC"
            ).fetchall()
        return tuple(self._to_assembly_row(r) for r in rows)

    def load_assembly_sample_payloads(self, batch_key: str, rule_version: str) -> list[dict[str, Any]]:
        """Load retained raw sample payloads for audit/recompute (only where retention kept them)."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT payload_json FROM assembly_samples WHERE batch_key=? AND rule_version=? "
                "AND payload_json IS NOT NULL ORDER BY event_ts, sample_id",
                (batch_key, rule_version),
            ).fetchall()
        return [json.loads(str(r["payload_json"])) for r in rows]

    def list_commit_folds(self, rule_version: str | None = None) -> tuple[CommitFoldRow, ...]:
        """Load ledger commits in true insertion (rowid) order with exact per-tier deltas."""
        sql = (
            "SELECT batch_key, rule_version, record_count, retracted, valve_applied, commit_seq, deltas_json "
            "FROM deck_commits"
        )
        params: tuple[Any, ...] = ()
        if rule_version is not None:
            sql += " WHERE rule_version=?"
            params = (rule_version,)
        sql += " ORDER BY rowid ASC"
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
        folds: list[CommitFoldRow] = []
        for r in rows:
            deltas = tuple(TierDeltaPayload.from_serializable(x) for x in json.loads(str(r["deltas_json"])))
            seq = int(r["commit_seq"]) if r["commit_seq"] is not None else 0
            folds.append(
                CommitFoldRow(
                    batch_key=str(r["batch_key"]), rule_version=str(r["rule_version"]),
                    record_count=int(r["record_count"]), retracted=bool(int(r["retracted"])),
                    valve_applied=bool(int(r["valve_applied"])) if r["valve_applied"] is not None else True,
                    commit_seq=seq, deltas=deltas,
                )
            )
        return tuple(folds)
