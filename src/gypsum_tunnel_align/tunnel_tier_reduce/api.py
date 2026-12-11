"""Order-invariant 10^9 micro-unit fixed-point reduction and exact retraction."""

from __future__ import annotations

from fractions import Fraction
import hashlib
import json
import math
from typing import Iterable, Mapping

from gypsum_tunnel_align.deck_board_ingest.types import MaskedBoardRecord
from gypsum_tunnel_align.dryer_ckpt_store.types import (
    DryerRuleVersion,
    TierCheckpointRow,
    TierDeltaPayload,
)
from gypsum_tunnel_align.tunnel_tier_reduce.types import (
    TierAccumulator,
    TierMismatchError,
    TierReductionSnapshot,
    TierSummary,
)

MICRO_SCALE: int = 10**9


def _to_micro(value: float) -> int:
    return int(round(value * MICRO_SCALE))


def _check_compatible(left: TierAccumulator, right: TierAccumulator) -> None:
    if (
        left.rule_version != right.rule_version
        or left.zone_id != right.zone_id
        or left.deck_level != right.deck_level
        or left.anchor_wetness_q != right.anchor_wetness_q
        or left.anchor_temp_q != right.anchor_temp_q
    ):
        raise TierMismatchError(
            f"Incompatible tiers: ({left.rule_version},{left.zone_id},{left.deck_level}) "
            f"vs ({right.rule_version},{right.zone_id},{right.deck_level})"
        )


def merge_two_accumulators(left: TierAccumulator, right: TierAccumulator) -> TierAccumulator:
    """Commutative and associative exact fixed-point addition of two tier states."""
    _check_compatible(left, right)
    return TierAccumulator(
        left.rule_version, left.zone_id, left.deck_level,
        left.active_count + right.active_count,
        left.anchor_wetness_q, left.anchor_temp_q,
        left.sum_wet_dev_q + right.sum_wet_dev_q,
        left.sum_wet_sq_q + right.sum_wet_sq_q,
        left.sum_temp_dev_q + right.sum_temp_dev_q,
        left.sum_temp_sq_q + right.sum_temp_sq_q,
        left.sum_valve_grad_q + right.sum_valve_grad_q,
    )


def retract_two_accumulators(total: TierAccumulator, delta: TierAccumulator) -> TierAccumulator:
    """Exact invertible subtraction of a late-arriving batch delta from a tier state."""
    _check_compatible(total, delta)
    if delta.active_count > total.active_count:
        raise TierMismatchError(f"Cannot retract {delta.active_count} from {total.active_count}")
    return TierAccumulator(
        total.rule_version, total.zone_id, total.deck_level,
        total.active_count - delta.active_count,
        total.anchor_wetness_q, total.anchor_temp_q,
        total.sum_wet_dev_q - delta.sum_wet_dev_q,
        total.sum_wet_sq_q - delta.sum_wet_sq_q,
        total.sum_temp_dev_q - delta.sum_temp_dev_q,
        total.sum_temp_sq_q - delta.sum_temp_sq_q,
        total.sum_valve_grad_q - delta.sum_valve_grad_q,
    )


def materialize_summary(acc: TierAccumulator) -> TierSummary:
    """Convert an exact integer accumulator into IEEE-754 double summary statistics."""
    n = acc.active_count
    if n <= 0:
        return TierSummary(acc.rule_version, acc.zone_id, acc.deck_level, 0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, True)
    scale_sq = MICRO_SCALE * MICRO_SCALE
    wet_mean = float(Fraction(acc.anchor_wetness_q * n + acc.sum_wet_dev_q, n * MICRO_SCALE))
    wet_var = float(Fraction(max(0, n * acc.sum_wet_sq_q - acc.sum_wet_dev_q**2), n * n * scale_sq))
    temp_mean = float(Fraction(acc.anchor_temp_q * n + acc.sum_temp_dev_q, n * MICRO_SCALE))
    temp_var = float(Fraction(max(0, n * acc.sum_temp_sq_q - acc.sum_temp_dev_q**2), n * n * scale_sq))
    grad_mean = float(Fraction(acc.sum_valve_grad_q, n * MICRO_SCALE))
    return TierSummary(
        acc.rule_version, acc.zone_id, acc.deck_level, n,
        wet_mean, wet_var, math.sqrt(wet_var) if wet_var > 0.0 else 0.0,
        temp_mean, temp_var, math.sqrt(temp_var) if temp_var > 0.0 else 0.0,
        grad_mean, False,
    )


def accumulator_to_delta(acc: TierAccumulator) -> TierDeltaPayload:
    """Convert an in-memory TierAccumulator to a serializable checkpoint delta."""
    return TierDeltaPayload(
        acc.zone_id, acc.deck_level, acc.active_count, acc.anchor_wetness_q, acc.anchor_temp_q,
        acc.sum_wet_dev_q, acc.sum_wet_sq_q, acc.sum_temp_dev_q, acc.sum_temp_sq_q, acc.sum_valve_grad_q,
    )


def accumulator_from_checkpoint(row: TierCheckpointRow) -> TierAccumulator:
    """Hydrate a TierAccumulator from a persisted SQLite checkpoint row."""
    return TierAccumulator(
        row.rule_version, row.zone_id, row.deck_level, row.active_count, row.anchor_wetness_q,
        row.anchor_temp_q, row.sum_wet_dev_q, row.sum_wet_sq_q, row.sum_temp_dev_q,
        row.sum_temp_sq_q, row.sum_valve_grad_q,
    )


def accumulator_from_delta(rule_version: str, delta: TierDeltaPayload) -> TierAccumulator:
    """Rebuild a TierAccumulator from a ledger delta payload (exact integer state)."""
    return TierAccumulator(
        rule_version, delta.zone_id, delta.deck_level, delta.active_count,
        delta.anchor_wetness_q, delta.anchor_temp_q, delta.sum_wet_dev_q, delta.sum_wet_sq_q,
        delta.sum_temp_dev_q, delta.sum_temp_sq_q, delta.sum_valve_grad_q,
    )


def snapshot_from_deltas(
    rule_version: str, deltas: Iterable[TierDeltaPayload]
) -> TierReductionSnapshot:
    """Materialize a canonical snapshot from an arbitrary-order sequence of ledger deltas."""
    acc_map = {
        (d.zone_id, d.deck_level): accumulator_from_delta(rule_version, d)
        for d in deltas
        if d.active_count > 0
    }
    return merge_tier_maps([acc_map], rule_version)


def _snapshot_digest(rule_version: str, accumulators: Mapping[tuple[str, int], TierAccumulator]) -> str:
    canonical = [
        [
            a.zone_id, a.deck_level, a.active_count, str(a.anchor_wetness_q), str(a.anchor_temp_q),
            str(a.sum_wet_dev_q), str(a.sum_wet_sq_q), str(a.sum_temp_dev_q),
            str(a.sum_temp_sq_q), str(a.sum_valve_grad_q),
        ]
        for _, a in sorted(accumulators.items())
        if a.active_count > 0
    ]
    raw = json.dumps({"rule_version": rule_version, "tiers": canonical}, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


def _build_snapshot(rule_version: str, accumulators: dict[tuple[str, int], TierAccumulator]) -> TierReductionSnapshot:
    clean_map = {k: accumulators[k] for k in sorted(accumulators.keys()) if accumulators[k].active_count > 0}
    summaries = tuple(materialize_summary(clean_map[k]) for k in sorted(clean_map.keys()))
    total_active = sum(a.active_count for a in clean_map.values())
    return TierReductionSnapshot(rule_version, clean_map, summaries, total_active, _snapshot_digest(rule_version, clean_map))


def merge_tier_maps(
    maps: Iterable[Mapping[tuple[str, int], TierAccumulator]], rule_version: str
) -> TierReductionSnapshot:
    """Merge arbitrary shard or micro-batch tier accumulator maps in any order."""
    merged: dict[tuple[str, int], TierAccumulator] = {}
    for tier_map in maps:
        for key, acc in tier_map.items():
            if acc.rule_version != rule_version:
                raise TierMismatchError(f"Rule version mismatch: expected {rule_version}, got {acc.rule_version}")
            merged[key] = merge_two_accumulators(merged[key], acc) if key in merged else acc
    return _build_snapshot(rule_version, merged)


def retract_tier_maps(
    base_map: Mapping[tuple[str, int], TierAccumulator],
    delta_map: Mapping[tuple[str, int], TierAccumulator],
    rule_version: str,
) -> TierReductionSnapshot:
    """Subtract a late-arriving batch delta map from a base tier accumulator map."""
    updated = dict(base_map)
    for key, delta in delta_map.items():
        if key not in updated:
            raise TierMismatchError(f"Cannot retract missing tier key {key}")
        res = retract_two_accumulators(updated[key], delta)
        if res.active_count == 0:
            updated.pop(key, None)
        else:
            updated[key] = res
    return _build_snapshot(rule_version, updated)


class TunnelTierReducer:
    """Streaming O(Z*D)-state fixed-point reducer for multi-deck gypsum board batches."""

    def __init__(self, rule: DryerRuleVersion) -> None:
        self._rule = rule
        self._anchor_wet_q = _to_micro(rule.target_wetness_pct)
        self._anchor_temp_q = _to_micro(rule.max_exhaust_temp_c)
        self._state: dict[tuple[str, int], list[int]] = {}

    @property
    def rule_version(self) -> str:
        return self._rule.rule_version

    def fold_record(self, rec: MaskedBoardRecord) -> None:
        """Fold a single record in O(1) memory; masked records add zero contribution."""
        if not rec.is_active or rec.weight <= 0.0:
            return
        key = (rec.zone_id, rec.deck_level)
        w_dev = _to_micro(rec.dry_basis_wetness) - self._anchor_wet_q
        t_dev = _to_micro(rec.exhaust_temp_c) - self._anchor_temp_q
        v_grad = w_dev - (t_dev // 4)
        bucket = self._state.get(key)
        if bucket is None:
            self._state[key] = [1, w_dev, w_dev * w_dev, t_dev, t_dev * t_dev, v_grad]
        else:
            bucket[0] += 1
            bucket[1] += w_dev
            bucket[2] += w_dev * w_dev
            bucket[3] += t_dev
            bucket[4] += t_dev * t_dev
            bucket[5] += v_grad

    def fold_batch(self, records: Iterable[MaskedBoardRecord]) -> None:
        for rec in records:
            self.fold_record(rec)

    def snapshot(self) -> TierReductionSnapshot:
        accumulators = {
            (z, d): TierAccumulator(
                self._rule.rule_version, z, d, b[0], self._anchor_wet_q, self._anchor_temp_q,
                b[1], b[2], b[3], b[4], b[5],
            )
            for (z, d), b in self._state.items()
            if b[0] > 0
        }
        return _build_snapshot(self._rule.rule_version, accumulators)


def reduce_records_to_tiers(records: Iterable[MaskedBoardRecord], rule: DryerRuleVersion) -> TierReductionSnapshot:
    """Reduce a batch of masked board records into an exact fixed-point tier snapshot."""
    reducer = TunnelTierReducer(rule)
    reducer.fold_batch(records)
    return reducer.snapshot()
