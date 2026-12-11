"""End-to-end orchestrator propagating active rule versions across all drying tunnel modules.

Recovery contract implemented here:

* Valve openings and the committed step/decay index are durably projected from the
  SQLite commit ledger and a ``valve_checkpoints`` snapshot; boot rebuilds the exact
  trajectory, so a process restart never loses valve position.
* Logical batches may arrive as shuffled, overlapping or retransmitted fragments over
  the same batch interface. Fragments are durably merged into one canonical ledger
  batch and produce exactly one valve step, identical to a whole-batch submission.
* Retraction uses strict CAS conflict rejection and then rebuilds the valve trajectory
  from every still-active commit, yielding the exact counterfactual valve position of
  a world that never received the retracted bad batch (decay indices shift correctly).
"""

from __future__ import annotations

from dataclasses import replace
import threading
from typing import Any, Sequence

from gypsum_tunnel_align.batch_assembly.api import BatchAssemblyService
from gypsum_tunnel_align.batch_assembly.types import (
    BatchStateConflictError,
    SampleRetentionPolicy,
)
from gypsum_tunnel_align.board_batch_replay.api import verify_five_mode_parity
from gypsum_tunnel_align.calcine_drift_guard.api import CalcineDriftGuard
from gypsum_tunnel_align.core_wetness_align.api import CoreWetnessAligner
from gypsum_tunnel_align.deck_board_ingest.api import DeckBoardIngestor, make_synthetic_deck_samples
from gypsum_tunnel_align.deck_board_ingest.types import BoardMoistureSample, IngestPolicy
from gypsum_tunnel_align.dryer_ckpt_store.api import DryerCheckpointStore
from gypsum_tunnel_align.dryer_ckpt_store.types import (
    DryerRuleVersion,
    RetractionConflictError,
)
from gypsum_tunnel_align.steam_valve_step.api import SteamValveController, rebuild_valve_controller
from gypsum_tunnel_align.steam_valve_step.types import ValveStepConfig
from gypsum_tunnel_align.tunnel_tier_reduce.api import (
    accumulator_from_checkpoint,
    accumulator_to_delta,
    merge_tier_maps,
    reduce_records_to_tiers,
)
from gypsum_tunnel_align.tunnel_tier_reduce.types import TierReductionSnapshot


class GypsumTunnelOrchestrator:
    """Coordinates ingestion, alignment, fixed-point tier reduction, valve control, and drift guard."""

    def __init__(
        self,
        db_path: str = ":memory:",
        *,
        retention_policy: SampleRetentionPolicy | None = None,
        valve_config: ValveStepConfig | None = None,
        auto_recover: bool = True,
    ) -> None:
        self._store = DryerCheckpointStore(db_path=db_path)
        self._ingestor = DeckBoardIngestor()
        self._aligner = CoreWetnessAligner()
        self._drift_guard = CalcineDriftGuard()
        self._valve_config = valve_config
        active_rule = self._store.get_active_rule()
        self._valve_controller = SteamValveController(active_rule, config=valve_config)
        self._retention_policy = retention_policy or SampleRetentionPolicy()
        self._assembler = BatchAssemblyService(
            self._store, policy=self._retention_policy, ingestor=self._ingestor
        )
        self._mutation_lock = threading.RLock()
        # Per-batch in-flight retraction claims: a second concurrent retract of the same
        # logical batch loses the non-blocking claim and is rejected with 409, while a
        # later sequential duplicate still converges idempotently through the ledger.
        self._retract_claims_guard = threading.Lock()
        self._retract_claims: dict[str, threading.Lock] = {}
        self._last_watermark_ts: int | None = None
        self._last_quarantined_count: int = 0
        self._recovery_report = None
        if auto_recover:
            self._boot_recover()

    def close(self) -> None:
        self._store.close()

    @property
    def store(self) -> DryerCheckpointStore:
        return self._store

    @property
    def assembly_service(self) -> BatchAssemblyService:
        return self._assembler

    @property
    def retention_policy(self) -> SampleRetentionPolicy:
        return self._retention_policy

    # ------------------------------------------------------------------
    # Recovery / valve projection
    # ------------------------------------------------------------------

    def _hydrate_snapshot(self, rule_version: str) -> TierReductionSnapshot:
        rows = self._store.load_tier_checkpoints(rule_version)
        acc_map = {(r.zone_id, r.deck_level): accumulator_from_checkpoint(r) for r in rows if r.active_count > 0}
        return merge_tier_maps([acc_map], rule_version)

    def _active_valve_folds(self, rule_version: str) -> list[Any]:
        return [
            fold
            for fold in self._store.list_commit_folds(rule_version)
            if not fold.retracted and fold.valve_applied
        ]

    def _persist_valve_checkpoint(self) -> Any:
        state = self._valve_controller.current_state()
        return self._store.save_valve_checkpoint(
            state.rule_version,
            step_index=state.step_index,
            micro_batches_folded=state.micro_batches_folded,
            openings_pct=state.openings_pct,
            zone_counts=state.zone_counts,
            zone_grad_sums_q=state.zone_grad_sums_q,
        )

    def _hydrate_valve_projection(self, rule: DryerRuleVersion) -> SteamValveController:
        """Rebuild the authoritative valve trajectory from the ledger, or restore the checkpoint."""
        folds = self._active_valve_folds(rule.rule_version)
        if folds:
            controller = rebuild_valve_controller(rule, folds, self._valve_config)
        else:
            controller = SteamValveController(rule, config=self._valve_config)
            checkpoint = self._store.load_valve_checkpoint(rule.rule_version)
            if checkpoint is not None:
                controller.restore_state(
                    step_index=checkpoint.step_index,
                    openings_pct=checkpoint.openings_pct,
                    zone_counts=checkpoint.zone_counts,
                    zone_grad_sums_q=checkpoint.zone_grad_sums_q,
                    micro_batches_folded=checkpoint.micro_batches_folded,
                    rule=rule,
                )
        self._valve_controller = controller
        self._persist_valve_checkpoint()
        return controller

    def _boot_recover(self) -> None:
        """Recover pending fragment progress and reconcile valve state with the durable ledger."""
        recovery = self._assembler.recover()
        active_rule = self._store.get_active_rule()
        checkpoint = self._store.load_valve_checkpoint(active_rule.rule_version)
        saved = self._hydrate_valve_projection(active_rule)
        state = saved.current_state()
        checkpoint_row = self._store.load_valve_checkpoint(active_rule.rule_version)
        self._recovery_report = replace(
            recovery,
            valve_checkpoint_present=checkpoint is not None,
            valve_rebuilt_commits=len(self._active_valve_folds(active_rule.rule_version)),
            valve_openings_pct=dict(state.openings_pct),
            valve_epoch=checkpoint_row.valve_epoch if checkpoint_row is not None else 0,
        )

    def recovery_report(self) -> Any:
        """Return the boot-time recovery report (or re-run reconciliation when called explicitly)."""
        if self._recovery_report is None:
            self._boot_recover()
        return self._recovery_report

    def recover(self) -> dict[str, Any]:
        """Explicit recovery entry point used by the ``POST /recover`` route and operators."""
        with self._mutation_lock:
            self._boot_recover()
            return self._recovery_report.to_dict()

    def _rule_by_version(self, rule_version: str | None) -> tuple[DryerRuleVersion, DryerRuleVersion]:
        active = self._store.get_active_rule()
        if self._valve_controller.rule.rule_version != active.rule_version:
            self._valve_controller.switch_rule(active)
        if rule_version is None or rule_version == active.rule_version:
            return (active, active)
        target = next((r for r in self._store.list_rule_versions() if r.rule_version == rule_version), active)
        return (active, target)

    # ------------------------------------------------------------------
    # Submission: whole batch and durable fragment assembly share one path
    # ------------------------------------------------------------------

    def submit_deck_batch(
        self,
        batch_key: str,
        samples: Sequence[BoardMoistureSample],
        watermark_ts: int | None = None,
        expected_lock_epoch: int | None = None,
        apply_valve_step: bool = True,
        *,
        fragment_id: str | None = None,
        fragment_index: int | None = None,
        fragment_total: int | None = None,
        finalize: bool | None = None,
        allow_late_supplement: bool = False,
        retention_mode: str | None = None,
    ) -> dict[str, Any]:
        """Submit a whole batch, or stage/finalize fragments of one logical batch.

        Fragment deliveries carry ``fragment_id``/``fragment_index``/``fragment_total``
        (or ``finalize=True``). All fragments of the same ``batch_key`` are canonically
        merged into a single ledger commit and a single valve step, independent of the
        order/chunking in which samples arrive.
        """
        is_fragment = (
            fragment_id is not None
            or fragment_index is not None
            or fragment_total is not None
            or finalize is not None
        )
        if is_fragment:
            return self._submit_fragment(
                batch_key=batch_key,
                samples=samples,
                watermark_ts=watermark_ts,
                expected_lock_epoch=expected_lock_epoch,
                apply_valve_step=apply_valve_step,
                fragment_id=fragment_id,
                fragment_index=fragment_index,
                fragment_total=fragment_total,
                finalize=finalize,
                allow_late_supplement=allow_late_supplement,
                retention_mode=retention_mode,
            )
        return self._submit_whole(
            batch_key, samples, watermark_ts, expected_lock_epoch, apply_valve_step,
            allow_late_supplement=allow_late_supplement,
        )

    def submit_fragment(
        self,
        batch_key: str,
        samples: Sequence[BoardMoistureSample],
        *,
        fragment_id: str | None = None,
        fragment_index: int | None = None,
        fragment_total: int | None = None,
        finalize: bool | None = None,
        watermark_ts: int | None = None,
        expected_lock_epoch: int | None = None,
        apply_valve_step: bool = True,
        allow_late_supplement: bool = False,
        retention_mode: str | None = None,
    ) -> dict[str, Any]:
        """Explicit fragment entry point for SDK/CLI callers."""
        return self._submit_fragment(
            batch_key=batch_key,
            samples=samples,
            watermark_ts=watermark_ts,
            expected_lock_epoch=expected_lock_epoch,
            apply_valve_step=apply_valve_step,
            fragment_id=fragment_id,
            fragment_index=fragment_index,
            fragment_total=fragment_total,
            finalize=finalize,
            allow_late_supplement=allow_late_supplement,
            retention_mode=retention_mode,
        )

    def _submit_whole(
        self,
        batch_key: str,
        samples: Sequence[BoardMoistureSample],
        watermark_ts: int | None,
        expected_lock_epoch: int | None,
        apply_valve_step: bool,
        allow_late_supplement: bool = False,
    ) -> dict[str, Any]:
        """Ingest, align, reduce, persist, step steam valves, and evaluate calcination drift."""
        with self._mutation_lock:
            active_rule, _ = self._rule_by_version(None)

            # A plain whole request for a key with an open fragment assembly joins that
            # assembly as a finalizing piece instead of creating a competing commit.
            open_row = self._assembler.get_row(batch_key, active_rule.rule_version)
            if open_row is not None and open_row.status == "assembling":
                return self._submit_fragment(
                    batch_key=batch_key,
                    samples=samples,
                    watermark_ts=watermark_ts,
                    expected_lock_epoch=expected_lock_epoch,
                    apply_valve_step=apply_valve_step,
                    fragment_id=f"whole-{len(samples)}-{samples[0].sample_id}",
                    fragment_index=None,
                    fragment_total=None,
                    finalize=True,
                    allow_late_supplement=False,
                    retention_mode=None,
                )

            # Late samples for an already finalized logical batch are booked as a separate
            # deterministic supplement commit; identical retries stay idempotent via sample ids.
            if allow_late_supplement:
                known_ids = (
                    self._store.existing_assembly_sample_ids(batch_key, active_rule.rule_version)
                    if open_row is not None
                    else set()
                )
                commit_exists = any(
                    fold.batch_key == batch_key
                    for fold in self._store.list_commit_folds(active_rule.rule_version)
                )
                has_new_samples = any(s.sample_id not in known_ids for s in samples)
                if commit_exists and has_new_samples:
                    late_key = self._assembler.next_late_key(batch_key, active_rule.rule_version)
                    return self._submit_whole(
                        late_key, samples, watermark_ts, expected_lock_epoch,
                        apply_valve_step, allow_late_supplement=False,
                    )

            ingest_report = self._ingestor.ingest(samples, policy=IngestPolicy(watermark_ts=watermark_ts))
            self._last_watermark_ts = watermark_ts
            self._last_quarantined_count = len(ingest_report.quarantined_future_ids)

            align_result = self._aligner.align(ingest_report.records, active_rule)
            batch_snap = reduce_records_to_tiers(ingest_report.records, active_rule)
            deltas = [accumulator_to_delta(acc) for _, acc in sorted(batch_snap.accumulators.items())]
            commit = self._store.commit_tier_deltas(
                batch_key, active_rule.rule_version, deltas, ingest_report.digest,
                expected_lock_epoch, apply_valve_step=apply_valve_step,
            )

            valve_step_dict: dict[str, Any] | None = None
            if not commit.idempotent_replay:
                if apply_valve_step:
                    self._valve_controller.accumulate_snapshot(batch_snap)
                    valve_step_dict = self._valve_controller.apply_step().to_dict()
                    self._persist_valve_checkpoint()
                assembly_progress = self._assembler.record_whole_batch_retention(
                    batch_key=batch_key,
                    rule=active_rule,
                    samples=samples,
                    deltas=deltas,
                    digest=batch_snap.digest,
                    policy=self._retention_policy,
                ).to_dict()
            else:
                assembly_progress = None

            full_snap = self._hydrate_snapshot(active_rule.rule_version)
            drift_report = self._drift_guard.evaluate(full_snap, active_rule)
            return {
                "status": "ok",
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
                "assembly": assembly_progress,
                "retention_policy": self._retention_policy.to_dict(),
            }

    def _submit_fragment(
        self,
        *,
        batch_key: str,
        samples: Sequence[BoardMoistureSample],
        watermark_ts: int | None,
        expected_lock_epoch: int | None,
        apply_valve_step: bool,
        fragment_id: str | None,
        fragment_index: int | None,
        fragment_total: int | None,
        finalize: bool | None,
        allow_late_supplement: bool,
        retention_mode: str | None,
    ) -> dict[str, Any]:
        with self._mutation_lock:
            active_rule, _ = self._rule_by_version(None)
            policy = (
                self._retention_policy.with_mode(retention_mode)
                if retention_mode
                else self._retention_policy
            )
            try:
                ack = self._assembler.stage_fragment(
                    batch_key=batch_key,
                    rule=active_rule,
                    samples=samples,
                    fragment_id=fragment_id,
                    fragment_index=fragment_index,
                    fragment_total=fragment_total,
                    watermark_ts=watermark_ts,
                    finalize=finalize,
                    policy=policy,
                )
            except BatchStateConflictError:
                if not allow_late_supplement:
                    raise
                # Samples arriving for an already finalized logical batch are booked as a
                # deterministic late-supplement ledger batch (and one canonical valve step).
                late_key = self._assembler.next_late_key(batch_key, active_rule.rule_version)
                return self._submit_whole(
                    late_key, samples, watermark_ts, expected_lock_epoch, apply_valve_step
                )

            self._last_watermark_ts = watermark_ts
            self._last_quarantined_count = int(
                ack.fragment_ingest.get("quarantined_future_count", 0)
            )

            if ack.finalized_already:
                return {
                    "status": "fragment_replayed",
                    "active_rule_version": active_rule.rule_version,
                    "batch_key": batch_key,
                    "fragment": ack.to_dict(),
                    "assembly": ack.progress.to_dict(),
                    "valve_step": None,
                    "valve_state": self._valve_controller.current_state().to_dict(),
                    "checkpoint_digest": self._store.version_digest(active_rule.rule_version),
                }

            if not ack.should_finalize:
                return {
                    "status": "fragment_accepted",
                    "active_rule_version": active_rule.rule_version,
                    "batch_key": batch_key,
                    "fragment": ack.to_dict(),
                    "assembly": ack.progress.to_dict(),
                    "valve_step": None,
                    "valve_state": self._valve_controller.current_state().to_dict(),
                    "checkpoint_digest": self._store.version_digest(active_rule.rule_version),
                }

            finalized = self._assembler.finalize_assembly(
                batch_key=batch_key,
                rule=active_rule,
                expected_lock_epoch=expected_lock_epoch,
                apply_valve_step=apply_valve_step,
            )
            commit = finalized.commit
            valve_step_dict: dict[str, Any] | None = None
            if not commit.idempotent_replay and apply_valve_step:
                self._valve_controller.accumulate_snapshot(finalized.snapshot)
                valve_step_dict = self._valve_controller.apply_step().to_dict()
                self._persist_valve_checkpoint()

            full_snap = self._hydrate_snapshot(active_rule.rule_version)
            drift_report = self._drift_guard.evaluate(full_snap, active_rule)
            zero_var_zones = sorted({
                s.zone_id
                for s in finalized.snapshot.summaries
                if s.active_count >= 2 and (s.wetness_variance == 0.0 or s.exhaust_temp_variance == 0.0)
            })
            return {
                "status": "batch_finalized",
                "active_rule_version": active_rule.rule_version,
                "lock_epoch": commit.lock_epoch,
                "commit": commit.to_dict(),
                "ingest": ack.fragment_ingest,
                "alignment": {
                    "rule_version": active_rule.rule_version,
                    "zero_variance_zones": zero_var_zones,
                    "empty_zones": [],
                },
                "tiers": full_snap.to_dict(),
                "valve_step": valve_step_dict,
                "valve_state": self._valve_controller.current_state().to_dict(),
                "calcine_drift": drift_report.to_dict(),
                "checkpoint_digest": commit.checkpoint_digest,
                "assembly": finalized.progress.to_dict(),
                "fragment": ack.to_dict(),
                "retention_policy": policy.to_dict(),
            }

    # ------------------------------------------------------------------
    # Retraction with exact valve counterfactual rebuild
    # ------------------------------------------------------------------

    def _acquire_retract_claim(self, batch_key: str) -> threading.Lock:
        """Non-blocking per-batch claim used to reject truly concurrent retractions."""
        with self._retract_claims_guard:
            claim = self._retract_claims.setdefault(batch_key, threading.Lock())
        if not claim.acquire(blocking=False):
            raise RetractionConflictError(
                f"Concurrent retraction already in progress for batch_key={batch_key}"
            )
        return claim

    def retract_deck_batch(
        self,
        batch_key: str,
        rule_version: str | None = None,
        expected_lock_epoch: int | None = None,
        strict: bool = False,
    ) -> dict[str, Any]:
        """Retract a committed batch and rebuild the valve trajectory without it.

        Concurrency protocol:

        * A per-batch non-blocking claim rejects a retraction that overlaps another
          in-flight retraction of the same batch with ``RetractionConflictError``
          (HTTP 409). Different batches retract independently.
        * Default ``strict=False`` uses the store's idempotent retraction: a later
          sequential duplicate returns ``already_retracted=True`` and still rebuilds
          the converged valve projection (baseline idempotency preserved).
        * ``strict=True`` uses the store CAS and raises ``RetractionConflictError``
          even for a sequential duplicate / lost CAS, for callers that want hard
          conflict semantics. ``expected_lock_epoch`` guards rule-version changes.

        After a successful withdrawal the valve trajectory is rebuilt from every
        still-active commit, yielding the exact counterfactual valve position of a
        world that never received the retracted bad batch (decay indices shift).
        """
        claim = self._acquire_retract_claim(batch_key)
        try:
            with self._mutation_lock:
                _, target_rule = self._rule_by_version(rule_version)
                if strict:
                    outcome = self._store.retract_commit_strict(
                        batch_key, target_rule.rule_version, expected_lock_epoch
                    )
                else:
                    outcome = self._store.retract_commit(
                        batch_key, target_rule.rule_version, expected_lock_epoch
                    )

                self._assembler.mark_retracted(batch_key, target_rule.rule_version)

                folds = self._active_valve_folds(target_rule.rule_version)
                rebuilt = rebuild_valve_controller(target_rule, folds, self._valve_config)
                state = rebuilt.current_state()
                if target_rule.rule_version == self._valve_controller.rule.rule_version:
                    self._valve_controller = rebuilt
                    checkpoint_row = self._persist_valve_checkpoint()
                else:
                    checkpoint_row = self._store.save_valve_checkpoint(
                        target_rule.rule_version,
                        step_index=state.step_index,
                        micro_batches_folded=state.micro_batches_folded,
                        openings_pct=state.openings_pct,
                        zone_counts=state.zone_counts,
                        zone_grad_sums_q=state.zone_grad_sums_q,
                    )

                full_snap = self._hydrate_snapshot(target_rule.rule_version)
                drift_report = self._drift_guard.evaluate(full_snap, target_rule)
                return {
                    "retract": outcome.to_dict(),
                    "tiers": full_snap.to_dict(),
                    "calcine_drift": drift_report.to_dict(),
                    "checkpoint_digest": outcome.checkpoint_digest,
                    "valve_state": state.to_dict(),
                    "valve_rebuild": {
                        "rule_version": target_rule.rule_version,
                        "replayed_active_commits": len(folds),
                        "step_index": state.step_index,
                        "openings_pct": dict(sorted(state.openings_pct.items())),
                        "valve_epoch": checkpoint_row.valve_epoch,
                    },
                }
        finally:
            claim.release()

    def rollback_rule_version(
        self, target_version: str, expected_lock_epoch: int | None = None
    ) -> dict[str, Any]:
        """Switch or roll back active dryer rule version and restore its isolated valve projection."""
        with self._mutation_lock:
            new_rule = self._store.switch_active_rule(target_version, expected_lock_epoch)
            valve_state = self._hydrate_valve_projection(new_rule).current_state().to_dict()
            full_snap = self._hydrate_snapshot(new_rule.rule_version)
            drift_report = self._drift_guard.evaluate(full_snap, new_rule)
            return {
                "active_rule": new_rule.to_dict(),
                "valve_state": valve_state,
                "tiers": full_snap.to_dict(),
                "calcine_drift": drift_report.to_dict(),
                "checkpoint_digest": self._store.version_digest(new_rule.rule_version),
            }

    def get_state(self, rule_version: str | None = None) -> dict[str, Any]:
        """Query current active rule, tier checkpoints, valve openings, and calcine risk."""
        with self._mutation_lock:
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
                "assemblies": [
                    p.to_dict()
                    for p in self._assembler.list_progress(target_rule.rule_version)
                ],
                "recovery": self._recovery_report.to_dict() if self._recovery_report is not None else None,
                "retention_policy": self._retention_policy.to_dict(),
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
