"""Public contracts for micro-batch steam valve gradient accumulation and clipping."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


class ValveRuleMismatchError(ValueError):
    """Raised when gradients from a stale rule version are folded into an active valve buffer."""


@dataclass(frozen=True, slots=True)
class ValveStepConfig:
    """Bounds and learning-rate decay schedule for steam regulating valve updates."""

    initial_opening_pct: float = 55.0
    min_opening_pct: float = 10.0
    max_opening_pct: float = 95.0
    decay_rate: float = 0.08


@dataclass(frozen=True, slots=True)
class ZoneValveUpdate:
    """Single-zone steam valve step output after mean normalization and norm clipping."""

    zone_id: str
    active_count: int
    raw_mean_gradient: float
    clipped_gradient: float
    prev_opening_pct: float
    new_opening_pct: float
    delta_opening_pct: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "zone_id": self.zone_id,
            "active_count": self.active_count,
            "raw_mean_gradient": self.raw_mean_gradient,
            "clipped_gradient": self.clipped_gradient,
            "prev_opening_pct": self.prev_opening_pct,
            "new_opening_pct": self.new_opening_pct,
            "delta_opening_pct": self.delta_opening_pct,
        }


@dataclass(frozen=True, slots=True)
class ValveAccumState:
    """Snapshot of pending integer-scaled micro-batch valve gradients for one rule version."""

    rule_version: str
    step_index: int
    micro_batches_folded: int
    zone_counts: dict[str, int]
    zone_grad_sums_q: dict[str, int]
    openings_pct: dict[str, float]

    def to_dict(self) -> dict[str, Any]:
        return {
            "rule_version": self.rule_version,
            "step_index": self.step_index,
            "micro_batches_folded": self.micro_batches_folded,
            "zone_counts": dict(sorted(self.zone_counts.items())),
            "zone_grad_sums_q": {k: str(v) for k, v in sorted(self.zone_grad_sums_q.items())},
            "openings_pct": dict(sorted(self.openings_pct.items())),
        }


@dataclass(frozen=True, slots=True)
class ValveStepResult:
    """Deterministic outcome of applying one clipped, decayed steam valve step."""

    rule_version: str
    step_index: int
    effective_lr: float
    global_grad_norm: float
    clip_factor: float
    was_clipped: bool
    updates: tuple[ZoneValveUpdate, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "rule_version": self.rule_version,
            "step_index": self.step_index,
            "effective_lr": self.effective_lr,
            "global_grad_norm": self.global_grad_norm,
            "clip_factor": self.clip_factor,
            "was_clipped": self.was_clipped,
            "updates": [u.to_dict() for u in self.updates],
        }
