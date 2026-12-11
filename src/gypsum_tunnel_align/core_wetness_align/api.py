"""High-baseline dry-basis moisture centering and scale-guarded alignment service."""

from __future__ import annotations

from collections import defaultdict
from fractions import Fraction
import math
from typing import Iterable, Sequence

from gypsum_tunnel_align.core_wetness_align.types import (
    AlignedBoardSample,
    AlignMetrics,
    WetnessAlignResult,
    ZoneScaleProfile,
)
from gypsum_tunnel_align.deck_board_ingest.types import MaskedBoardRecord
from gypsum_tunnel_align.dryer_ckpt_store.types import DryerRuleVersion

_MICRO_UNIT_SCALE = 10**9
_STD_FLOOR = 1e-12


def _quantize_micro(value: float) -> int:
    return int(round(value * _MICRO_UNIT_SCALE))


def compute_shifted_moments(
    values: Sequence[float],
    anchor_hint: float | None = None,
    std_floor: float = _STD_FLOOR,
) -> AlignMetrics:
    """Compute cancellation-free mean and variance using integer-scaled shifted moments.

    Every value is converted to exact arbitrary-precision micro-units relative to an
    order-independent anchor so large baseline offsets (e.g. 1e7 + 0.01) never suffer
    floating-point catastrophic cancellation.
    """
    n = len(values)
    if n == 0:
        return AlignMetrics(
            count=0,
            anchor=0.0 if anchor_hint is None else float(anchor_hint),
            mean=0.0,
            variance=0.0,
            std_dev=0.0,
            zero_variance_guarded=True,
            empty_guarded=True,
        )

    quantized = [_quantize_micro(v) for v in values]
    anchor_q = (
        _quantize_micro(anchor_hint)
        if anchor_hint is not None
        else min(quantized)
    )
    sum_dev = 0
    sum_sq_dev = 0
    for qv in quantized:
        dev = qv - anchor_q
        sum_dev += dev
        sum_sq_dev += dev * dev

    mean_frac = Fraction(anchor_q * n + sum_dev, n * _MICRO_UNIT_SCALE)
    var_num = n * sum_sq_dev - sum_dev * sum_dev
    if var_num < 0:
        var_num = 0
    var_frac = Fraction(var_num, n * n * _MICRO_UNIT_SCALE * _MICRO_UNIT_SCALE)
    mean_val = float(mean_frac)
    var_val = float(var_frac)
    std_val = math.sqrt(var_val) if var_val > 0.0 else 0.0
    zero_var = std_val <= std_floor or n < 2
    return AlignMetrics(
        count=n,
        anchor=float(Fraction(anchor_q, _MICRO_UNIT_SCALE)),
        mean=mean_val,
        variance=var_val,
        std_dev=std_val,
        zero_variance_guarded=zero_var,
        empty_guarded=False,
    )


class CoreWetnessAligner:
    """Aligns moisture and exhaust temperature per zone under an active rule version."""

    def __init__(self, std_floor: float = _STD_FLOOR) -> None:
        self._std_floor = std_floor

    def _safe_zscore(self, value: float, metrics: AlignMetrics) -> float:
        if metrics.empty_guarded or metrics.zero_variance_guarded:
            return 0.0
        if metrics.std_dev <= self._std_floor:
            return 0.0
        return (value - metrics.mean) / metrics.std_dev

    def align(
        self,
        records: Iterable[MaskedBoardRecord],
        rule: DryerRuleVersion,
    ) -> WetnessAlignResult:
        rec_list = list(records)
        zone_active_wet: dict[str, list[float]] = defaultdict(list)
        zone_active_temp: dict[str, list[float]] = defaultdict(list)
        zones_seen: set[str] = set()

        for rec in rec_list:
            zones_seen.add(rec.zone_id)
            if rec.is_active and rec.weight > 0.0:
                zone_active_wet[rec.zone_id].append(rec.dry_basis_wetness)
                zone_active_temp[rec.zone_id].append(rec.exhaust_temp_c)

        zone_profiles: dict[str, ZoneScaleProfile] = {}
        zero_var_zones: list[str] = []
        empty_zones: list[str] = []

        for zone_id in sorted(zones_seen):
            wet_metrics = compute_shifted_moments(
                zone_active_wet[zone_id],
                anchor_hint=rule.target_wetness_pct,
                std_floor=self._std_floor,
            )
            temp_metrics = compute_shifted_moments(
                zone_active_temp[zone_id],
                anchor_hint=rule.max_exhaust_temp_c,
                std_floor=self._std_floor,
            )
            if wet_metrics.empty_guarded:
                empty_zones.append(zone_id)
            elif wet_metrics.zero_variance_guarded or temp_metrics.zero_variance_guarded:
                zero_var_zones.append(zone_id)
            zone_profiles[zone_id] = ZoneScaleProfile(
                zone_id=zone_id,
                rule_version=rule.rule_version,
                wetness=wet_metrics,
                exhaust_temp=temp_metrics,
            )

        aligned_items: list[AlignedBoardSample] = []
        for rec in rec_list:
            if not rec.is_active or rec.weight <= 0.0:
                aligned_items.append(
                    AlignedBoardSample(
                        sample_id=rec.sample_id,
                        zone_id=rec.zone_id,
                        deck_level=rec.deck_level,
                        event_ts=rec.event_ts,
                        rule_version=rule.rule_version,
                        is_active=False,
                        weight=0.0,
                        dry_basis_wetness=0.0,
                        exhaust_temp_c=0.0,
                        wetness_z=0.0,
                        temp_z=0.0,
                        wetness_target_gap=0.0,
                        temp_headroom_c=0.0,
                    )
                )
                continue

            profile = zone_profiles[rec.zone_id]
            wet_z = self._safe_zscore(rec.dry_basis_wetness, profile.wetness)
            temp_z = self._safe_zscore(rec.exhaust_temp_c, profile.exhaust_temp)
            aligned_items.append(
                AlignedBoardSample(
                    sample_id=rec.sample_id,
                    zone_id=rec.zone_id,
                    deck_level=rec.deck_level,
                    event_ts=rec.event_ts,
                    rule_version=rule.rule_version,
                    is_active=True,
                    weight=rec.weight,
                    dry_basis_wetness=rec.dry_basis_wetness,
                    exhaust_temp_c=rec.exhaust_temp_c,
                    wetness_z=wet_z,
                    temp_z=temp_z,
                    wetness_target_gap=rec.dry_basis_wetness - rule.target_wetness_pct,
                    temp_headroom_c=rule.max_exhaust_temp_c - rec.exhaust_temp_c,
                )
            )

        return WetnessAlignResult(
            rule_version=rule.rule_version,
            samples=tuple(aligned_items),
            zone_profiles=zone_profiles,
            zero_variance_zones=tuple(sorted(zero_var_zones)),
            empty_zones=tuple(sorted(empty_zones)),
        )


def align_wetness_batch(
    records: Iterable[MaskedBoardRecord],
    rule: DryerRuleVersion,
    std_floor: float = _STD_FLOOR,
) -> WetnessAlignResult:
    """Functional shortcut to center and scale a masked board moisture batch."""
    return CoreWetnessAligner(std_floor=std_floor).align(records, rule)
