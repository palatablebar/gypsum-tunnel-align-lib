"""Public contracts for integer-scaled fixed-point multi-deck tier reduction."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any


class TierMismatchError(ValueError):
    """Raised when attempting to merge or retract incompatible tier accumulators."""


@dataclass(frozen=True, slots=True)
class TierAccumulator:
    """Exact 10^9 micro-unit fixed-point accumulator for a (zone, deck) tier."""

    rule_version: str
    zone_id: str
    deck_level: int
    active_count: int
    anchor_wetness_q: int
    anchor_temp_q: int
    sum_wet_dev_q: int
    sum_wet_sq_q: int
    sum_temp_dev_q: int
    sum_temp_sq_q: int
    sum_valve_grad_q: int

    def tier_key(self) -> tuple[str, int]:
        return (self.zone_id, self.deck_level)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class TierSummary:
    """Floating-point summary materialized from an exact fixed-point TierAccumulator."""

    rule_version: str
    zone_id: str
    deck_level: int
    active_count: int
    wetness_mean: float
    wetness_variance: float
    wetness_std: float
    exhaust_temp_mean: float
    exhaust_temp_variance: float
    exhaust_temp_std: float
    mean_valve_gradient: float
    empty_guarded: bool

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class TierReductionSnapshot:
    """Complete deterministic snapshot of reduced accumulators and materialized summaries."""

    rule_version: str
    accumulators: dict[tuple[str, int], TierAccumulator]
    summaries: tuple[TierSummary, ...]
    total_active_count: int
    digest: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "rule_version": self.rule_version,
            "tier_count": len(self.summaries),
            "total_active_count": self.total_active_count,
            "digest": self.digest,
            "summaries": [s.to_dict() for s in self.summaries],
        }
