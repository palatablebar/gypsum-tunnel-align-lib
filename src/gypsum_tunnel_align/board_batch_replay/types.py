"""Public contracts for five-mode parity verification, fault replay, and benchmarks."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any


@dataclass(frozen=True, slots=True)
class FiveModeParityReport:
    """Comparison across single, micro-batch, full-batch, shuffled, and sharded runs."""

    rule_version: str
    sample_count: int
    active_count: int
    micro_batch_size: int
    mode_digests: dict[str, str]
    all_digests_equal: bool
    max_tier_abs_delta: float
    max_valve_abs_delta: float
    padded_isolation_delta: float
    passed: bool

    def to_dict(self) -> dict[str, Any]:
        out = asdict(self)
        out["mode_digests"] = dict(sorted(self.mode_digests.items()))
        return out


@dataclass(frozen=True, slots=True)
class FaultCheckOutcome:
    """Outcome of a single deterministic fault-injection verification check."""

    check_name: str
    passed: bool
    detail: str
    max_delta: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class FaultReplayReport:
    """Aggregated outcome of all fault-replay and five-mode parity scenarios."""

    seed: int
    all_passed: bool
    parity: FiveModeParityReport
    checks: tuple[FaultCheckOutcome, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "seed": self.seed,
            "all_passed": self.all_passed,
            "parity": self.parity.to_dict(),
            "checks": [c.to_dict() for c in self.checks],
        }


@dataclass(frozen=True, slots=True)
class BenchmarkResult:
    """Throughput, P95 batch latency, and tracemalloc peak memory metrics."""

    total_items: int
    batch_count: int
    batch_size: int
    elapsed_sec: float
    items_per_sec: float
    p95_batch_ms: float
    peak_memory_kib: float
    bytes_per_item: float
    tier_count: int
    digest: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "total_items": self.total_items,
            "batch_count": self.batch_count,
            "batch_size": self.batch_size,
            "elapsed_sec": round(self.elapsed_sec, 6),
            "items_per_sec": round(self.items_per_sec, 2),
            "p95_batch_ms": round(self.p95_batch_ms, 4),
            "peak_memory_kib": round(self.peak_memory_kib, 2),
            "bytes_per_item": round(self.bytes_per_item, 2),
            "tier_count": self.tier_count,
            "digest": self.digest,
        }
