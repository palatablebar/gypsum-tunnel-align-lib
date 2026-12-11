"""End-to-end orchestrator propagating active rule versions across all drying tunnel modules."""

from __future__ import annotations

from typing import Any, Sequence

from gypsum_tunnel_align.board_batch_replay.api import verify_five_mode_parity
from gypsum_tunnel_align.calcine_drift_guard.api import CalcineDriftGuard
from gypsum_tunnel_align.core_wetness_align.api import CoreWetnessAligner
from gypsum_tunnel_align.deck_board_ingest.api import DeckBoardIngestor, make_synthetic_deck_samples
from gypsum_tunnel_align.deck_board_ingest.types import BoardMoistureSample, IngestPolicy
from gypsum_tunnel_align.dryer_ckpt_store.api import DryerCheckpointStore
from gypsum_tunnel_align.dryer_ckpt_store.types import DryerRuleVersion
from gypsum_tunnel_align.steam_valve_step.api import SteamValveController
from gypsum_tunnel_align.tunnel_tier_reduce.api import (
    accumulator_from_checkpoint,
    accumulator_to_delta,
    merge_tier_maps,
    reduce_records_to_tiers,
)
from gypsum_tunnel_align.tunnel_tier_reduce.types import TierReductionSnapshot


class GypsumTunnelOrchestrator:
    """Coordinates ingestion, alignment, fixed-point tier reduction, valve control, and drift guard."""

    def __init__(self, db_path: str = ":memory:") -> None:
        self._store = DryerCheckpointStore(db_path=db_path)
        self._ingestor = DeckBoardIngestor()
        self._aligner = CoreWetnessAligner()
        self._drift_guard = CalcineDriftGuard()
        self._valve_controller = SteamValveController(self._store.get_active_rule())
        self._last_watermark_ts: int | None = None
        self._last_quarantined_count: int = 0

    def close(self) -> None:
        self._store.close()

    @property
    def store(self) -> DryerCheckpointStore:
        return self._store

    def _hydrate_snapshot(self, rule_version: str) -> TierReductionSnapshot:
        rows = self._store.load_tier_checkpoints(rule_version)
        acc_map = {(r.zone_id, r.deck_level): accumulator_from_checkpoint(r) for r in rows if r.active_count > 0}
        return merge_tier_maps([acc_map], rule_version)

    def _rule_by_version(self, rule_version: str | None) -> tuple[DryerRuleVersion, DryerRuleVersion]:
        active = self._store.get_active_rule()
        if self._valve_controller.rule.rule_version != active.rule_version:
            self._valve_controller.switch_rule(active)
        if rule_version is None or rule_version == active.rule_version:
            return (active, active)
        target = next((r for r in self._store.list_rule_versions() if r.rule_version == rule_version), active)
        return (active, target)

    def submit_deck_batch(
        self, batch_key: str, samples: Sequence[BoardMoistureSample],
        watermark_ts: int | None = None, expected_lock_epoch: int | None = None, apply_valve_step: bool = True,
    ) -> dict[str, Any]:
        """Ingest, align, reduce, persist, step steam valves, and evaluate calcination drift."""
        active_rule, _ = self._rule_by_version(None)
        ingest_report = self._ingestor.ingest(samples, policy=IngestPolicy(watermark_ts=watermark_ts))
        self._last_watermark_ts = watermark_ts
        self._last_quarantined_count = len(ingest_report.quarantined_future_ids)

        align_result = self._aligner.align(ingest_report.records, active_rule)
        batch_snap = reduce_records_to_tiers(ingest_report.records, active_rule)
        deltas = [accumulator_to_delta(acc) for _, acc in sorted(batch_snap.accumulators.items())]
        commit = self._store.commit_tier_deltas(
            batch_key, active_rule.rule_version, deltas, ingest_report.digest, expected_lock_epoch
        )

        valve_step_dict: dict[str, Any] | None = None
        if not commit.idempotent_replay:
            self._valve_controller.accumulate_snapshot(batch_snap)
            if apply_valve_step:
                valve_step_dict = self._valve_controller.apply_step().to_dict()

        full_snap = self._hydrate_snapshot(active_rule.rule_version)
        drift_report = self._drift_guard.evaluate(full_snap, active_rule)
        return {
            "active_rule_version": active_rule.rule_version,
            "lock_epoch": commit.lock_epoch,
            "commit": commit.to_dict(),
            "ingest": ingest_report.to_dict(),
            "alignment": {
                "rule_version": align_result.rule_version,
                "zero_variance_zones": list(align_result.zero_variance_zones),
                "empty_zones": list(align_result.empty_zones),
            },
            "tiers": full_snap.to_dict(),
            "valve_step": valve_step_dict,
            "valve_state": self._valve_controller.current_state().to_dict(),
            "calcine_drift": drift_report.to_dict(),
            "checkpoint_digest": commit.checkpoint_digest,
        }

    def retract_deck_batch(self, batch_key: str, rule_version: str | None = None) -> dict[str, Any]:
        """Retract a previously committed late-arriving batch with exact integer subtraction."""
        _, target_rule = self._rule_by_version(rule_version)
        outcome = self._store.retract_commit(batch_key, target_rule.rule_version)
        full_snap = self._hydrate_snapshot(target_rule.rule_version)
        drift_report = self._drift_guard.evaluate(full_snap, target_rule)
        return {
            "retract": outcome.to_dict(),
            "tiers": full_snap.to_dict(),
            "calcine_drift": drift_report.to_dict(),
            "checkpoint_digest": outcome.checkpoint_digest,
        }

    def rollback_rule_version(self, target_version: str, expected_lock_epoch: int | None = None) -> dict[str, Any]:
        """Switch or roll back active dryer rule version and isolate stale accumulators."""
        new_rule = self._store.switch_active_rule(target_version, expected_lock_epoch)
        valve_state = self._valve_controller.switch_rule(new_rule)
        full_snap = self._hydrate_snapshot(new_rule.rule_version)
        drift_report = self._drift_guard.evaluate(full_snap, new_rule)
        return {
            "active_rule": new_rule.to_dict(),
            "valve_state": valve_state.to_dict(),
            "tiers": full_snap.to_dict(),
            "calcine_drift": drift_report.to_dict(),
            "checkpoint_digest": self._store.version_digest(new_rule.rule_version),
        }

    def get_state(self, rule_version: str | None = None) -> dict[str, Any]:
        """Query current active rule, tier checkpoints, valve openings, and calcine risk."""
        active_rule, target_rule = self._rule_by_version(rule_version)
        snap = self._hydrate_snapshot(target_rule.rule_version)
        drift = self._drift_guard.evaluate(snap, target_rule)
        commits = self._store.list_commits(target_rule.rule_version)
        return {
            "active_rule_version": active_rule.rule_version,
            "queried_rule_version": target_rule.rule_version,
            "rule": target_rule.to_dict(),
            "available_rules": [r.rule_version for r in self._store.list_rule_versions()],
            "commit_count": len(commits),
            "active_commit_count": sum(1 for c in commits if not c["retracted"]),
            "checkpoint_digest": self._store.version_digest(target_rule.rule_version),
            "last_watermark_ts": self._last_watermark_ts,
            "last_quarantined_count": self._last_quarantined_count,
            "tiers": snap.to_dict(),
            "valve_state": self._valve_controller.current_state().to_dict(),
            "calcine_drift": drift.to_dict(),
        }

    def reconcile(self, rule_version: str | None = None) -> dict[str, Any]:
        """Reconcile persisted commits against materialized tier checkpoints and parity check."""
        _, target_rule = self._rule_by_version(rule_version)
        commits = self._store.list_commits(target_rule.rule_version)
        expected_active = sum(int(c["record_count"]) for c in commits if not bool(c["retracted"]))
        snap = self._hydrate_snapshot(target_rule.rule_version)
        probe = make_synthetic_deck_samples(count=24, seed=9909, include_faults=True)
        parity = verify_five_mode_parity(probe, target_rule, 4, 9909, 1_700_000_000 + 24 * 5)
        return {
            "rule_version": target_rule.rule_version,
            "counts_reconciled": snap.total_active_count == expected_active,
            "expected_active_records": expected_active,
            "checkpoint_active_records": snap.total_active_count,
            "checkpoint_digest": self._store.version_digest(target_rule.rule_version),
            "snapshot_digest": snap.digest,
            "commit_ledger": commits,
            "parity_probe": parity.to_dict(),
        }

    def run_demo(self, seed: int = 9909) -> dict[str, Any]:
        """Execute a realistic end-to-end fiber-gypsum drying tunnel demonstration."""
        base_ts = 1_700_000_000
        samples = make_synthetic_deck_samples(count=48, seed=seed, include_faults=True, base_ts=base_ts)
        samples.append(
            BoardMoistureSample(
                f"BRD-{seed}-HOT01", "ZONE-D", 4, base_ts + 200, 7.2, 189.5, 452.0, shard_id="shard-2", batch_key=f"demo-{seed}"
            )
        )
        watermark_ts = base_ts + 48 * 5
        submission = self.submit_deck_batch(f"demo-{seed}", samples, watermark_ts=watermark_ts, apply_valve_step=True)
        active_rule = self._store.get_active_rule()
        parity = verify_five_mode_parity(samples, active_rule, 5, seed, watermark_ts)
        return {
            "status": "ok",
            "active_rule_version": active_rule.rule_version,
            "watermark_ts": watermark_ts,
            "quarantined_count": submission["ingest"]["quarantined_future_count"],
            "masked_count": submission["ingest"]["masked_count"],
            "active_count": submission["ingest"]["active_count"],
            "isolated_zones": submission["calcine_drift"]["isolated_zones"],
            "batch_parity_max_delta": max(parity.max_tier_abs_delta, parity.max_valve_abs_delta, parity.padded_isolation_delta),
            "five_mode_parity_passed": parity.passed,
            "checkpoint_digest": submission["checkpoint_digest"],
            "valve_step": submission["valve_step"],
            "calcine_drift": submission["calcine_drift"],
        }
