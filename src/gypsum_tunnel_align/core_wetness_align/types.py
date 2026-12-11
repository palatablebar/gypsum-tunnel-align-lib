"""Public contracts for high-baseline moisture centering and variance-guarded scaling."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True, slots=True)
class AlignMetrics:
    """Exact shifted-center first and second moments for a numeric sequence."""

    count: int
    anchor: float
    mean: float
    variance: float
    std_dev: float
    zero_variance_guarded: bool
    empty_guarded: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "count": self.count,
            "anchor": self.anchor,
            "mean": self.mean,
            "variance": self.variance,
            "std_dev": self.std_dev,
            "zero_variance_guarded": self.zero_variance_guarded,
            "empty_guarded": self.empty_guarded,
        }


@dataclass(frozen=True, slots=True)
class ZoneScaleProfile:
    """Per-zone dry-basis wetness and exhaust temperature alignment statistics."""

    zone_id: str
    rule_version: str
    wetness: AlignMetrics
    exhaust_temp: AlignMetrics

    def to_dict(self) -> dict[str, Any]:
        return {
            "zone_id": self.zone_id,
            "rule_version": self.rule_version,
            "wetness": self.wetness.to_dict(),
            "exhaust_temp": self.exhaust_temp.to_dict(),
        }


@dataclass(frozen=True, slots=True)
class AlignedBoardSample:
    """Centered and scale-normalized board sample tied to an active dryer rule version."""

    sample_id: str
    zone_id: str
    deck_level: int
    event_ts: int
    rule_version: str
    is_active: bool
    weight: float
    dry_basis_wetness: float
    exhaust_temp_c: float
    wetness_z: float
    temp_z: float
    wetness_target_gap: float
    temp_headroom_c: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "sample_id": self.sample_id,
            "zone_id": self.zone_id,
            "deck_level": self.deck_level,
            "event_ts": self.event_ts,
            "rule_version": self.rule_version,
            "is_active": self.is_active,
            "weight": self.weight,
            "wetness_z": self.wetness_z,
            "temp_z": self.temp_z,
            "wetness_target_gap": self.wetness_target_gap,
            "temp_headroom_c": self.temp_headroom_c,
        }


@dataclass(frozen=True, slots=True)
class WetnessAlignResult:
    """Batch-level moisture and exhaust-air alignment result across all zones."""

    rule_version: str
    samples: tuple[AlignedBoardSample, ...]
    zone_profiles: dict[str, ZoneScaleProfile]
    zero_variance_zones: tuple[str, ...]
    empty_zones: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "rule_version": self.rule_version,
            "sample_count": len(self.samples),
            "zero_variance_zones": list(self.zero_variance_zones),
            "empty_zones": list(self.empty_zones),
            "zone_profiles": {k: v.to_dict() for k, v in sorted(self.zone_profiles.items())},
        }
