"""Public contracts for board surface over-calcination drift detection and isolation."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True, slots=True)
class CalcineGuardConfig:
    """Thresholds controlling over-calcination risk scoring and outlier zone isolation."""

    isolation_score_threshold: float = 6.0
    over_dry_weight: float = 1.5
    volatility_weight: float = 0.75
    min_temp_scale: float = 1e-6


@dataclass(frozen=True, slots=True)
class ZoneDriftAssessment:
    """Per-zone thermal scorching score, normalized attention weight, and isolation decision."""

    zone_id: str
    rule_version: str
    active_count: int
    mean_wetness: float
    mean_exhaust_temp_c: float
    max_tier_temp_c: float
    temp_std: float
    raw_risk_score: float
    normalized_weight: float
    isolated: bool
    isolation_reason: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "zone_id": self.zone_id,
            "rule_version": self.rule_version,
            "active_count": self.active_count,
            "mean_wetness": self.mean_wetness,
            "mean_exhaust_temp_c": self.mean_exhaust_temp_c,
            "max_tier_temp_c": self.max_tier_temp_c,
            "temp_std": self.temp_std,
            "raw_risk_score": self.raw_risk_score,
            "normalized_weight": self.normalized_weight,
            "isolated": self.isolated,
            "isolation_reason": self.isolation_reason,
        }


@dataclass(frozen=True, slots=True)
class CalcineDriftReport:
    """Tunnel-wide over-calcination drift report across all drying zones."""

    rule_version: str
    assessments: tuple[ZoneDriftAssessment, ...]
    isolated_zones: tuple[str, ...]
    healthy_zones: tuple[str, ...]
    total_weight_sum: float
    max_risk_score: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "rule_version": self.rule_version,
            "zone_count": len(self.assessments),
            "isolated_zones": list(self.isolated_zones),
            "healthy_zones": list(self.healthy_zones),
            "total_weight_sum": self.total_weight_sum,
            "max_risk_score": self.max_risk_score,
            "assessments": [a.to_dict() for a in self.assessments],
        }
