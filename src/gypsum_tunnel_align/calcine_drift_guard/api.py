"""Overflow-safe over-calcination risk normalization and outlier zone isolation."""

from __future__ import annotations

from collections import defaultdict
from fractions import Fraction
import math
from typing import Mapping

from gypsum_tunnel_align.calcine_drift_guard.types import (
    CalcineDriftReport,
    CalcineGuardConfig,
    ZoneDriftAssessment,
)
from gypsum_tunnel_align.dryer_ckpt_store.types import DryerRuleVersion
from gypsum_tunnel_align.tunnel_tier_reduce.api import MICRO_SCALE
from gypsum_tunnel_align.tunnel_tier_reduce.types import TierAccumulator, TierReductionSnapshot


def compute_stable_risk_weights(
    zone_scores: Mapping[str, float],
    active_flags: Mapping[str, bool] | None = None,
    temp_scale: float = 4.0,
) -> dict[str, float]:
    """Compute overflow- and underflow-safe normalized exponential weights.

    Inactive or masked zones strictly receive weight 0.0 and do not enter the
    normalization denominator. Active scores are shifted by their maximum before
    exponentiation so extreme positive (+1e6) or negative (-1e6) inputs never
    produce Inf, NaN, or zero-division.
    """
    scale = max(1e-6, float(temp_scale))
    ordered_zones = sorted(zone_scores.keys())
    weights: dict[str, float] = {z: 0.0 for z in ordered_zones}

    active_scaled: list[tuple[str, float]] = []
    for zone in ordered_zones:
        if active_flags is not None and not active_flags.get(zone, False):
            continue
        raw_val = float(zone_scores[zone])
        if not math.isfinite(raw_val):
            continue
        active_scaled.append((zone, raw_val / scale))

    if not active_scaled:
        return weights

    max_scaled = max(val for _, val in active_scaled)
    exps: list[tuple[str, float]] = []
    denom = 0.0
    for zone, scaled in active_scaled:
        shifted = scaled - max_scaled
        # Clamp deep negative exponents to avoid denormalized float jitter while preserving 0.0.
        term = 0.0 if shifted < -700.0 else math.exp(shifted)
        exps.append((zone, term))
        denom += term

    if denom <= 0.0 or not math.isfinite(denom):
        uniform = 1.0 / len(exps)
        for zone, _ in exps:
            weights[zone] = uniform
        return weights

    for zone, term in exps:
        weights[zone] = term / denom
    return weights


def _zone_stats_from_accumulators(
    accumulators: list[TierAccumulator],
) -> tuple[int, float, float, float, float]:
    total_n = 0
    sum_wet_dev = 0
    sum_temp_dev = 0
    sum_temp_sq = 0
    anchor_wet_q = accumulators[0].anchor_wetness_q
    anchor_temp_q = accumulators[0].anchor_temp_q
    max_tier_temp = -math.inf

    for acc in accumulators:
        if acc.active_count <= 0:
            continue
        total_n += acc.active_count
        sum_wet_dev += acc.sum_wet_dev_q
        sum_temp_dev += acc.sum_temp_dev_q
        sum_temp_sq += acc.sum_temp_sq_q
        tier_temp = float(
            Fraction(
                acc.anchor_temp_q * acc.active_count + acc.sum_temp_dev_q,
                acc.active_count * MICRO_SCALE,
            )
        )
        if tier_temp > max_tier_temp:
            max_tier_temp = tier_temp

    if total_n <= 0:
        return (0, 0.0, 0.0, 0.0, 0.0)

    mean_wet = float(Fraction(anchor_wet_q * total_n + sum_wet_dev, total_n * MICRO_SCALE))
    mean_temp = float(Fraction(anchor_temp_q * total_n + sum_temp_dev, total_n * MICRO_SCALE))
    var_num = max(0, total_n * sum_temp_sq - sum_temp_dev * sum_temp_dev)
    temp_var = float(Fraction(var_num, total_n * total_n * MICRO_SCALE * MICRO_SCALE))
    temp_std = math.sqrt(temp_var) if temp_var > 0.0 else 0.0
    return (total_n, mean_wet, mean_temp, max_tier_temp, temp_std)


class CalcineDriftGuard:
    """Evaluates surface scorching risk across drying zones under active rule thresholds."""

    def __init__(self, config: CalcineGuardConfig | None = None) -> None:
        self._config = config or CalcineGuardConfig()

    def _compute_raw_risk(
        self,
        mean_wetness: float,
        mean_temp_c: float,
        max_tier_temp_c: float,
        temp_std: float,
        rule: DryerRuleVersion,
    ) -> float:
        temp_excess = max(mean_temp_c, max_tier_temp_c) - rule.max_exhaust_temp_c
        over_dry_deficit = max(0.0, rule.target_wetness_pct - mean_wetness)
        return (
            temp_excess
            + self._config.over_dry_weight * over_dry_deficit
            + self._config.volatility_weight * temp_std
        )

    def _classify_isolation(
        self,
        mean_temp_c: float,
        max_tier_temp_c: float,
        raw_risk: float,
        rule: DryerRuleVersion,
    ) -> tuple[bool, str]:
        if max_tier_temp_c > rule.max_exhaust_temp_c:
            return (True, "tier_exhaust_temp_exceeded")
        if mean_temp_c > rule.max_exhaust_temp_c:
            return (True, "zone_exhaust_temp_exceeded")
        if raw_risk >= self._config.isolation_score_threshold:
            return (True, "calcine_risk_threshold_exceeded")
        return (False, "nominal")

    def evaluate(
        self,
        snapshot: TierReductionSnapshot,
        rule: DryerRuleVersion,
    ) -> CalcineDriftReport:
        by_zone: dict[str, list[TierAccumulator]] = defaultdict(list)
        for (_, _), acc in sorted(snapshot.accumulators.items()):
            by_zone[acc.zone_id].append(acc)

        if not by_zone:
            return CalcineDriftReport(
                rule_version=rule.rule_version,
                assessments=(),
                isolated_zones=(),
                healthy_zones=(),
                total_weight_sum=0.0,
                max_risk_score=0.0,
            )

        zone_stats: dict[str, tuple[int, float, float, float, float, float]] = {}
        raw_scores: dict[str, float] = {}
        active_flags: dict[str, bool] = {}

        for zone_id in sorted(by_zone.keys()):
            n, mean_wet, mean_temp, max_t, temp_std = _zone_stats_from_accumulators(
                by_zone[zone_id]
            )
            if n <= 0:
                raw_scores[zone_id] = 0.0
                active_flags[zone_id] = False
                zone_stats[zone_id] = (0, 0.0, 0.0, 0.0, 0.0, 0.0)
                continue
            risk = self._compute_raw_risk(mean_wet, mean_temp, max_t, temp_std, rule)
            raw_scores[zone_id] = risk
            active_flags[zone_id] = True
            zone_stats[zone_id] = (n, mean_wet, mean_temp, max_t, temp_std, risk)

        weights = compute_stable_risk_weights(
            raw_scores,
            active_flags=active_flags,
            temp_scale=max(self._config.min_temp_scale, rule.drift_temp_scale),
        )

        assessments: list[ZoneDriftAssessment] = []
        isolated: list[str] = []
        healthy: list[str] = []
        max_risk = -math.inf

        for zone_id in sorted(by_zone.keys()):
            n, mean_wet, mean_temp, max_t, temp_std, risk = zone_stats[zone_id]
            if n <= 0:
                assessments.append(
                    ZoneDriftAssessment(
                        zone_id=zone_id,
                        rule_version=rule.rule_version,
                        active_count=0,
                        mean_wetness=0.0,
                        mean_exhaust_temp_c=0.0,
                        max_tier_temp_c=0.0,
                        temp_std=0.0,
                        raw_risk_score=0.0,
                        normalized_weight=0.0,
                        isolated=False,
                        isolation_reason="empty_zone",
                    )
                )
                continue
            is_iso, reason = self._classify_isolation(mean_temp, max_t, risk, rule)
            if is_iso:
                isolated.append(zone_id)
            else:
                healthy.append(zone_id)
            if risk > max_risk:
                max_risk = risk
            assessments.append(
                ZoneDriftAssessment(
                    zone_id=zone_id,
                    rule_version=rule.rule_version,
                    active_count=n,
                    mean_wetness=mean_wet,
                    mean_exhaust_temp_c=mean_temp,
                    max_tier_temp_c=max_t,
                    temp_std=temp_std,
                    raw_risk_score=risk,
                    normalized_weight=weights[zone_id],
                    isolated=is_iso,
                    isolation_reason=reason,
                )
            )

        return CalcineDriftReport(
            rule_version=rule.rule_version,
            assessments=tuple(assessments),
            isolated_zones=tuple(sorted(isolated)),
            healthy_zones=tuple(sorted(healthy)),
            total_weight_sum=sum(weights.values()),
            max_risk_score=0.0 if max_risk == -math.inf else max_risk,
        )


def evaluate_calcine_drift(
    snapshot: TierReductionSnapshot,
    rule: DryerRuleVersion,
    config: CalcineGuardConfig | None = None,
) -> CalcineDriftReport:
    """Functional shortcut to evaluate tunnel-wide surface calcination drift."""
    return CalcineDriftGuard(config=config).evaluate(snapshot, rule)
