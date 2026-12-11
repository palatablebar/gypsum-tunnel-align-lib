"""Exact micro-batch steam valve gradient accumulator with norm clipping and version isolation."""

from __future__ import annotations

from fractions import Fraction
import math
from typing import Mapping, Sequence

from gypsum_tunnel_align.dryer_ckpt_store.types import DryerRuleVersion
from gypsum_tunnel_align.steam_valve_step.types import (
    ValveAccumState,
    ValveRuleMismatchError,
    ValveStepConfig,
    ValveStepResult,
    ZoneValveUpdate,
)
from gypsum_tunnel_align.tunnel_tier_reduce.api import MICRO_SCALE, snapshot_from_deltas
from gypsum_tunnel_align.tunnel_tier_reduce.types import TierReductionSnapshot


class SteamValveController:
    """Accumulates fixed-point valve gradients across micro-batches with strict rule isolation."""

    def __init__(
        self,
        rule: DryerRuleVersion,
        config: ValveStepConfig | None = None,
    ) -> None:
        self._rule = rule
        self._config = config or ValveStepConfig()
        self._step_index: int = 0
        self._micro_batches_folded: int = 0
        self._zone_counts: dict[str, int] = {}
        self._zone_grad_sums_q: dict[str, int] = {}
        self._openings: dict[str, float] = {}
        self._isolated_versions: dict[str, ValveAccumState] = {}

    @property
    def rule(self) -> DryerRuleVersion:
        return self._rule

    def _capture_state(self) -> ValveAccumState:
        return ValveAccumState(
            rule_version=self._rule.rule_version,
            step_index=self._step_index,
            micro_batches_folded=self._micro_batches_folded,
            zone_counts=dict(self._zone_counts),
            zone_grad_sums_q=dict(self._zone_grad_sums_q),
            openings_pct=dict(self._openings),
        )

    def current_state(self) -> ValveAccumState:
        return self._capture_state()

    def restore_state(
        self,
        *,
        step_index: int,
        openings_pct: dict[str, float],
        zone_counts: dict[str, int] | None = None,
        zone_grad_sums_q: dict[str, int] | None = None,
        micro_batches_folded: int = 0,
        rule: DryerRuleVersion | None = None,
    ) -> ValveAccumState:
        """Hydrate the exact controller state (openings + pending progress) from a checkpoint."""
        if rule is not None:
            self._rule = rule
        self._step_index = int(step_index)
        self._openings = {str(z): float(v) for z, v in openings_pct.items()}
        self._zone_counts = {str(z): int(v) for z, v in (zone_counts or {}).items()}
        self._zone_grad_sums_q = {str(z): int(v) for z, v in (zone_grad_sums_q or {}).items()}
        self._micro_batches_folded = int(micro_batches_folded)
        return self._capture_state()

    def switch_rule(self, new_rule: DryerRuleVersion) -> ValveAccumState:
        """Isolate pending gradients on rule switch or rollback to avoid cross-version bleed."""
        if new_rule.rule_version == self._rule.rule_version:
            self._rule = new_rule
            return self._capture_state()

        # Archive completed openings of current version without carrying pending gradients across.
        self._isolated_versions[self._rule.rule_version] = ValveAccumState(
            rule_version=self._rule.rule_version,
            step_index=self._step_index,
            micro_batches_folded=0,
            zone_counts={},
            zone_grad_sums_q={},
            openings_pct=dict(self._openings),
        )
        self._rule = new_rule
        prior = self._isolated_versions.get(new_rule.rule_version)
        if prior is not None:
            self._step_index = prior.step_index
            self._openings = dict(prior.openings_pct)
        else:
            self._step_index = 0
            self._openings = {}
        self._micro_batches_folded = 0
        self._zone_counts = {}
        self._zone_grad_sums_q = {}
        return self._capture_state()

    def accumulate_snapshot(self, snapshot: TierReductionSnapshot) -> ValveAccumState:
        """Fold exact integer-scaled tier gradients from a micro-batch snapshot."""
        if snapshot.rule_version != self._rule.rule_version:
            raise ValveRuleMismatchError(
                f"Snapshot rule_version '{snapshot.rule_version}' does not match "
                f"active valve rule '{self._rule.rule_version}'"
            )
        for (_, _), acc in sorted(snapshot.accumulators.items()):
            if acc.active_count <= 0:
                continue
            zone = acc.zone_id
            self._zone_counts[zone] = self._zone_counts.get(zone, 0) + acc.active_count
            self._zone_grad_sums_q[zone] = (
                self._zone_grad_sums_q.get(zone, 0) + acc.sum_valve_grad_q
            )
            self._openings.setdefault(zone, self._config.initial_opening_pct)
        self._micro_batches_folded += 1
        return self._capture_state()

    def fold_zone_contributions(
        self,
        zone_counts: Mapping[str, int],
        zone_grad_sums_q: Mapping[str, int],
        micro_batches_folded: int = 1,
    ) -> ValveAccumState:
        """Fold pre-aggregated per-zone exact integer valve contributions (ledger replay)."""
        for zone, count in zone_counts.items():
            count_i = int(count)
            if count_i <= 0:
                continue
            zone = str(zone)
            self._zone_counts[zone] = self._zone_counts.get(zone, 0) + count_i
            self._zone_grad_sums_q[zone] = (
                self._zone_grad_sums_q.get(zone, 0) + int(zone_grad_sums_q.get(zone, 0))
            )
            self._openings.setdefault(zone, self._config.initial_opening_pct)
        self._micro_batches_folded += int(micro_batches_folded)
        return self._capture_state()

    def apply_step(self) -> ValveStepResult:
        """Normalize accumulated gradients, apply L2 norm clipping, decay LR, and step."""
        active_zones = sorted(
            z for z, cnt in self._zone_counts.items() if cnt > 0
        )
        effective_lr = self._rule.valve_step_lr / (
            1.0 + self._config.decay_rate * self._step_index
        )
        if not active_zones:
            return ValveStepResult(
                rule_version=self._rule.rule_version,
                step_index=self._step_index,
                effective_lr=effective_lr,
                global_grad_norm=0.0,
                clip_factor=1.0,
                was_clipped=False,
                updates=(),
            )

        raw_means: dict[str, float] = {}
        sq_sum = 0.0
        for zone in active_zones:
            cnt = self._zone_counts[zone]
            grad_q = self._zone_grad_sums_q[zone]
            mean_g = float(Fraction(grad_q, cnt * MICRO_SCALE))
            raw_means[zone] = mean_g
            sq_sum += mean_g * mean_g

        global_norm = math.sqrt(sq_sum)
        max_norm = max(1e-9, float(self._rule.max_grad_norm))
        if global_norm > max_norm:
            clip_factor = max_norm / global_norm
            was_clipped = True
        else:
            clip_factor = 1.0
            was_clipped = False

        updates: list[ZoneValveUpdate] = []
        for zone in active_zones:
            prev_open = self._openings.get(zone, self._config.initial_opening_pct)
            clipped_g = raw_means[zone] * clip_factor
            proposed = prev_open + effective_lr * clipped_g
            clamped = max(
                self._config.min_opening_pct,
                min(self._config.max_opening_pct, proposed),
            )
            self._openings[zone] = clamped
            updates.append(
                ZoneValveUpdate(
                    zone_id=zone,
                    active_count=self._zone_counts[zone],
                    raw_mean_gradient=raw_means[zone],
                    clipped_gradient=clipped_g,
                    prev_opening_pct=prev_open,
                    new_opening_pct=clamped,
                    delta_opening_pct=clamped - prev_open,
                )
            )

        completed_step = self._step_index
        self._step_index += 1
        self._micro_batches_folded = 0
        self._zone_counts = {}
        self._zone_grad_sums_q = {}
        return ValveStepResult(
            rule_version=self._rule.rule_version,
            step_index=completed_step,
            effective_lr=effective_lr,
            global_grad_norm=global_norm,
            clip_factor=clip_factor,
            was_clipped=was_clipped,
            updates=tuple(updates),
        )


def compute_valve_update_from_snapshot(
    snapshot: TierReductionSnapshot,
    rule: DryerRuleVersion,
    config: ValveStepConfig | None = None,
) -> ValveStepResult:
    """Convenience one-shot steam valve step evaluation for a single tier snapshot."""
    controller = SteamValveController(rule, config=config)
    controller.accumulate_snapshot(snapshot)
    return controller.apply_step()


def zone_contributions_from_deltas(
    deltas: Sequence[Any],
) -> tuple[dict[str, int], dict[str, int]]:
    """Aggregate ledger per-tier deltas into the per-zone valve fold used by the controller."""
    zone_counts: dict[str, int] = {}
    zone_grad_sums_q: dict[str, int] = {}
    for delta in deltas:
        if int(delta.active_count) <= 0:
            continue
        zone = str(delta.zone_id)
        zone_counts[zone] = zone_counts.get(zone, 0) + int(delta.active_count)
        zone_grad_sums_q[zone] = zone_grad_sums_q.get(zone, 0) + int(delta.sum_valve_grad_q)
    return zone_counts, zone_grad_sums_q


def rebuild_valve_controller(
    rule: DryerRuleVersion,
    folds: Sequence[Any],
    config: ValveStepConfig | None = None,
) -> SteamValveController:
    """Deterministically rebuild the authoritative valve trajectory from active ledger folds.

    Each finalized logical batch is replayed in commit (rowid) order as exactly one
    ``accumulate_snapshot`` + ``apply_step`` pair. Retracting a bad batch and rebuilding
    therefore yields byte-identical openings to a world where that batch never arrived
    (including the shifted learning-rate decay indices of later batches).
    """
    controller = SteamValveController(rule, config=config)
    ordered = sorted(
        folds,
        key=lambda fold: (
            int(getattr(fold, "commit_seq", getattr(fold, "sequence", 0)) or 0),
            str(getattr(fold, "batch_key", "")),
        ),
    )
    for fold in ordered:
        deltas = tuple(getattr(fold, "deltas", ()))
        if not deltas:
            # Mirror the live path: an all-masked commit folds an empty snapshot and the
            # empty apply_step leaves step_index unchanged.
            empty_snap = snapshot_from_deltas(rule.rule_version, ())
            controller.accumulate_snapshot(empty_snap)
            controller.apply_step()
            continue
        snapshot = snapshot_from_deltas(rule.rule_version, deltas)
        controller.accumulate_snapshot(snapshot)
        controller.apply_step()
    return controller
