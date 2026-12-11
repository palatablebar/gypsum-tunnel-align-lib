"""Public contracts for durable logical-batch reassembly, recovery, and sample retention."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any

from gypsum_tunnel_align.dryer_ckpt_store.types import (
    TierDeltaPayload,
    OptimisticLockError,
)


class BatchAssemblyError(ValueError):
    """A fragment topology or assembly state violates the batch reassembly contract."""


class BatchStateConflictError(OptimisticLockError):
    """A fragment/retraction races a finalized or retracted assembly and must be rejected (HTTP 409)."""


# Retention modes -------------------------------------------------------------

RETENTION_DELTA_ONLY = "delta_only"
RETENTION_BOUNDED = "bounded"
RETENTION_FULL = "full"
RETENTION_MODES = (RETENTION_DELTA_ONLY, RETENTION_BOUNDED, RETENTION_FULL)


@dataclass(frozen=True, slots=True)
class SampleRetentionPolicy:
    """Tiered raw-sample retention with explicit latency and memory budgets.

    - ``delta_only``: never persist raw sample payloads; the exact integer per-tier
      ``deltas_json`` ledger is sufficient for tier/valve replay and exact retraction.
      Best control-path latency and smallest disk footprint.
    - ``bounded``: persist raw payloads for in-flight assemblies and the newest
      ``keep_finalized_batches`` finalized batches, capped by ``max_raw_samples`` /
      ``max_raw_bytes``; oldest payloads are evicted under pressure while sample-id
      dedup index rows and integer deltas are retained.
    - ``full``: retain every raw sample for forensic recompute / policy re-masking;
      disk and write cost grow linearly with N and must be paired with WAL batching.
    """

    mode: str = RETENTION_DELTA_ONLY
    max_raw_samples: int = 200_000
    max_raw_bytes: int = 64 * 1024 * 1024
    keep_finalized_batches: int = 64
    latency_budget_ms: float = 25.0
    memory_budget_kib: float = 256.0 * 1024.0

    def __post_init__(self) -> None:
        if self.mode not in RETENTION_MODES:
            raise BatchAssemblyError(f"Unknown retention mode: {self.mode!r}")
        if self.max_raw_samples < 1 or self.max_raw_bytes < 1:
            raise BatchAssemblyError("Retention budgets must be positive")
        if self.keep_finalized_batches < 0:
            raise BatchAssemblyError("keep_finalized_batches must be non-negative")

    @classmethod
    def full(cls) -> "SampleRetentionPolicy":
        return cls(mode=RETENTION_FULL)

    @classmethod
    def bounded(
        cls,
        *,
        max_raw_samples: int = 200_000,
        max_raw_bytes: int = 64 * 1024 * 1024,
        keep_finalized_batches: int = 64,
    ) -> "SampleRetentionPolicy":
        return cls(
            mode=RETENTION_BOUNDED,
            max_raw_samples=max_raw_samples,
            max_raw_bytes=max_raw_bytes,
            keep_finalized_batches=keep_finalized_batches,
        )

    def with_mode(self, mode: str) -> "SampleRetentionPolicy":
        return SampleRetentionPolicy(
            mode=mode,
            max_raw_samples=self.max_raw_samples,
            max_raw_bytes=self.max_raw_bytes,
            keep_finalized_batches=self.keep_finalized_batches,
            latency_budget_ms=self.latency_budget_ms,
            memory_budget_kib=self.memory_budget_kib,
        )

    def retains_payloads(self) -> bool:
        return self.mode in (RETENTION_FULL, RETENTION_BOUNDED)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


# Assembly progress and acknowledgements --------------------------------------


@dataclass(frozen=True, slots=True)
class AssemblyProgress:
    """Durable view of one logical batch assembled from arbitrary-order fragments."""

    batch_key: str
    rule_version: str
    status: str
    fragment_total: int
    fragment_count: int
    received_indexes: tuple[int, ...]
    fragment_ids: tuple[str, ...]
    sample_count: int
    active_count: int
    watermark_ts: int | None
    assembly_digest: str
    retention_mode: str
    raw_bytes: int
    created_at: str
    updated_at: str
    finalized_at: str | None = None
    merged_deltas: tuple[TierDeltaPayload, ...] = field(default_factory=tuple)

    @property
    def complete(self) -> bool:
        if self.fragment_total <= 0:
            return False
        if any(i < 0 for i in self.received_indexes):
            # Fragments addressed only by id: completion is counted by distinct fragment rows.
            return self.fragment_count >= self.fragment_total
        return set(range(self.fragment_total)).issubset(set(self.received_indexes))

    def to_dict(self, include_deltas: bool = False) -> dict[str, Any]:
        out: dict[str, Any] = {
            "batch_key": self.batch_key,
            "rule_version": self.rule_version,
            "status": self.status,
            "fragment_total": self.fragment_total,
            "fragment_count": self.fragment_count,
            "received_indexes": list(self.received_indexes),
            "fragment_ids": list(self.fragment_ids),
            "sample_count": self.sample_count,
            "active_count": self.active_count,
            "watermark_ts": self.watermark_ts,
            "assembly_digest": self.assembly_digest,
            "retention_mode": self.retention_mode,
            "raw_bytes": self.raw_bytes,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "finalized_at": self.finalized_at,
            "complete": self.complete,
        }
        if include_deltas:
            out["merged_deltas"] = [d.to_serializable() for d in self.merged_deltas]
        return out


@dataclass(frozen=True, slots=True)
class FragmentAck:
    """Result of staging one fragment."""

    batch_key: str
    rule_version: str
    fragment_id: str
    fragment_index: int | None
    inserted: bool
    retransmitted: bool
    should_finalize: bool
    finalized_already: bool
    progress: AssemblyProgress
    fragment_ingest: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_key": self.batch_key,
            "rule_version": self.rule_version,
            "fragment_id": self.fragment_id,
            "fragment_index": self.fragment_index,
            "inserted": self.inserted,
            "retransmitted": self.retransmitted,
            "should_finalize": self.should_finalize,
            "finalized_already": self.finalized_already,
            "assembly": self.progress.to_dict(),
            "fragment_ingest": self.fragment_ingest,
        }


@dataclass(frozen=True, slots=True)
class RecoveryStats:
    """Outcome of boot-time state recovery."""

    recovered_assemblies: int = 0
    recovered_fragments: int = 0
    recovered_sample_index_rows: int = 0
    pending_batches: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    valve_checkpoint_present: bool = False
    valve_rebuilt_commits: int = 0
    valve_openings_pct: dict[str, float] = field(default_factory=dict)
    valve_epoch: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "recovered_assemblies": self.recovered_assemblies,
            "recovered_fragments": self.recovered_fragments,
            "recovered_sample_index_rows": self.recovered_sample_index_rows,
            "pending_batches": list(self.pending_batches),
            "valve_checkpoint_present": self.valve_checkpoint_present,
            "valve_rebuilt_commits": self.valve_rebuilt_commits,
            "valve_openings_pct": dict(sorted(self.valve_openings_pct.items())),
            "valve_epoch": self.valve_epoch,
        }


# Benchmark / drill reports ----------------------------------------------------


@dataclass(frozen=True, slots=True)
class RetentionModeStats:
    mode: str
    items: int
    fragments: int
    total_ms: float
    p95_fragment_ms: float
    db_bytes: int
    wal_bytes: int
    peak_memory_kib: float
    retained_payload_rows: int
    retained_payload_bytes: int
    split_whole_valve_max_delta: float
    parity_passed: bool
    memory_caps_held: bool
    latency_within_budget: bool

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class RetentionBenchmarkReport:
    seed: int
    items: int
    fragments: int
    policy_budget: dict[str, Any]
    modes: tuple[RetentionModeStats, ...]
    parity_passed: bool
    budget_held: bool
    recommendation: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "seed": self.seed,
            "items": self.items,
            "fragments": self.fragments,
            "policy_budget": self.policy_budget,
            "modes": [m.to_dict() for m in self.modes],
            "parity_passed": self.parity_passed,
            "budget_held": self.budget_held,
            "recommendation": self.recommendation,
        }


@dataclass(frozen=True, slots=True)
class RecoveryCheck:
    name: str
    passed: bool
    detail: str
    metric: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class RecoveryDrillReport:
    seed: int
    all_passed: bool
    checks: tuple[RecoveryCheck, ...]
    split_whole_max_valve_delta: float
    restart_valve_delta: float
    retention_benchmark: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "seed": self.seed,
            "all_passed": self.all_passed,
            "split_whole_max_valve_delta": self.split_whole_max_valve_delta,
            "restart_valve_delta": self.restart_valve_delta,
            "checks": [c.to_dict() for c in self.checks],
            "retention_benchmark": self.retention_benchmark,
        }
