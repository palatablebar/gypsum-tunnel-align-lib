"""Five-mode parity verification, fault-replay harness, and streaming memory benchmark."""

from __future__ import annotations

from collections import defaultdict
import math
import random
import time
import tracemalloc
from typing import Sequence

from gypsum_tunnel_align.board_batch_replay.types import (
    BenchmarkResult,
    FaultCheckOutcome,
    FaultReplayReport,
    FiveModeParityReport,
)
from gypsum_tunnel_align.calcine_drift_guard.api import compute_stable_risk_weights
from gypsum_tunnel_align.core_wetness_align.api import compute_shifted_moments
from gypsum_tunnel_align.deck_board_ingest.api import DeckBoardIngestor, make_synthetic_deck_samples
from gypsum_tunnel_align.deck_board_ingest.types import BoardMoistureSample, IngestPolicy, MaskedBoardRecord
from gypsum_tunnel_align.dryer_ckpt_store.api import DEFAULT_RULE_V1, DEFAULT_RULE_V2, DryerCheckpointStore
from gypsum_tunnel_align.dryer_ckpt_store.types import DryerRuleVersion, OptimisticLockError
from gypsum_tunnel_align.steam_valve_step.api import SteamValveController, compute_valve_update_from_snapshot
from gypsum_tunnel_align.steam_valve_step.types import ValveStepResult
from gypsum_tunnel_align.tunnel_tier_reduce.api import (
    TunnelTierReducer,
    accumulator_to_delta,
    merge_tier_maps,
    reduce_records_to_tiers,
)
from gypsum_tunnel_align.tunnel_tier_reduce.types import TierReductionSnapshot


def _max_snapshot_delta(ref: TierReductionSnapshot, other: TierReductionSnapshot) -> float:
    ref_map = {(s.zone_id, s.deck_level): s for s in ref.summaries}
    oth_map = {(s.zone_id, s.deck_level): s for s in other.summaries}
    if set(ref_map.keys()) != set(oth_map.keys()):
        return math.inf
    max_delta = 0.0
    for key, r in ref_map.items():
        o = oth_map[key]
        if r.active_count != o.active_count:
            return math.inf
        max_delta = max(
            max_delta,
            abs(r.wetness_mean - o.wetness_mean),
            abs(r.wetness_variance - o.wetness_variance),
            abs(r.exhaust_temp_mean - o.exhaust_temp_mean),
            abs(r.exhaust_temp_variance - o.exhaust_temp_variance),
            abs(r.mean_valve_gradient - o.mean_valve_gradient),
        )
    return max_delta


def _max_valve_delta(ref: ValveStepResult, other: ValveStepResult) -> float:
    ref_map = {u.zone_id: u for u in ref.updates}
    oth_map = {u.zone_id: u for u in other.updates}
    if set(ref_map.keys()) != set(oth_map.keys()):
        return math.inf
    max_delta = abs(ref.global_grad_norm - other.global_grad_norm)
    for zone, ru in ref_map.items():
        ou = oth_map[zone]
        max_delta = max(
            max_delta,
            abs(ru.raw_mean_gradient - ou.raw_mean_gradient),
            abs(ru.clipped_gradient - ou.clipped_gradient),
            abs(ru.new_opening_pct - ou.new_opening_pct),
        )
    return max_delta


class BoardBatchReplayVerifier:
    """Runs deterministic five-mode parity, fault-injection replay, and memory scaling checks."""

    def verify_five_modes(
        self,
        samples: Sequence[BoardMoistureSample],
        rule: DryerRuleVersion | None = None,
        micro_batch_size: int = 5,
        seed: int = 9909,
        watermark_ts: int | None = None,
    ) -> FiveModeParityReport:
        active_rule = rule or DEFAULT_RULE_V1
        ingestor = DeckBoardIngestor(IngestPolicy(watermark_ts=watermark_ts))
        full_ingest = ingestor.ingest(samples)
        records = list(full_ingest.records)

        full_snap = reduce_records_to_tiers(records, active_rule)
        full_valve = compute_valve_update_from_snapshot(full_snap, active_rule)

        single_red = TunnelTierReducer(active_rule)
        single_ctl = SteamValveController(active_rule)
        for rec in records:
            single_red.fold_record(rec)
            single_ctl.accumulate_snapshot(reduce_records_to_tiers([rec], active_rule))
        single_snap, single_valve = single_red.snapshot(), single_ctl.apply_step()

        step = max(1, micro_batch_size)
        micro_maps = []
        micro_ctl = SteamValveController(active_rule)
        for idx in range(0, len(records), step):
            chunk_snap = reduce_records_to_tiers(records[idx : idx + step], active_rule)
            micro_maps.append(chunk_snap.accumulators)
            micro_ctl.accumulate_snapshot(chunk_snap)
        micro_snap = merge_tier_maps(micro_maps, active_rule.rule_version)
        micro_valve = micro_ctl.apply_step()

        shuffled_samples = list(samples)
        random.Random(seed).shuffle(shuffled_samples)
        shuffled_snap = reduce_records_to_tiers(ingestor.ingest(shuffled_samples).records, active_rule)
        shuffled_valve = compute_valve_update_from_snapshot(shuffled_snap, active_rule)

        shards: dict[str, list[MaskedBoardRecord]] = defaultdict(list)
        for rec in records:
            shards[rec.shard_id].append(rec)
        shard_maps = [reduce_records_to_tiers(r, active_rule).accumulators for _, r in sorted(shards.items())]
        sharded_snap = merge_tier_maps(shard_maps, active_rule.rule_version)
        sharded_valve = compute_valve_update_from_snapshot(sharded_snap, active_rule)

        padded = list(samples) + [
            BoardMoistureSample(
                f"PAD-{i}", "ZONE-A", 1, 1_700_000_000,
                999_999.0 if i % 2 == 0 else -999.0, 888_888.0,
                slot_mask=0 if i % 2 == 0 else 1, board_broken=(i % 3 == 0), shard_id="shard-pad",
            )
            for i in range(6)
        ]
        padded_delta = _max_snapshot_delta(
            full_snap, reduce_records_to_tiers(ingestor.ingest(padded).records, active_rule)
        )

        mode_snaps = {
            "full_batch": full_snap, "single": single_snap, "micro_batch": micro_snap,
            "shuffled": shuffled_snap, "sharded": sharded_snap,
        }
        mode_digests = {k: v.digest for k, v in mode_snaps.items()}
        max_tier = max(_max_snapshot_delta(full_snap, s) for s in mode_snaps.values())
        max_valve = max(
            _max_valve_delta(full_valve, v)
            for v in (single_valve, micro_valve, shuffled_valve, sharded_valve)
        )
        all_eq = len(set(mode_digests.values())) == 1
        passed = all_eq and max_tier <= 1e-12 and max_valve <= 1e-12 and padded_delta <= 1e-12
        return FiveModeParityReport(
            active_rule.rule_version, len(samples), full_ingest.active_count, step,
            mode_digests, all_eq, max_tier, max_valve, padded_delta, passed,
        )

    def run_fault_replay(self, seed: int = 9909) -> FaultReplayReport:
        base_ts = 1_700_000_000
        samples = make_synthetic_deck_samples(count=36, seed=seed, include_faults=True, base_ts=base_ts)
        watermark = base_ts + 36 * 5
        parity = self.verify_five_modes(samples, DEFAULT_RULE_V1, 5, seed, watermark)
        checks: list[FaultCheckOutcome] = []

        shifted = compute_shifted_moments([10_000_000.01, 10_000_000.03, 10_000_000.05])
        base = compute_shifted_moments([0.01, 0.03, 0.05])
        var_delta = abs(shifted.variance - base.variance)
        ing_rep = DeckBoardIngestor(IngestPolicy(watermark_ts=watermark)).ingest(samples)
        checks = [
            FaultCheckOutcome("high_offset_variance_stability", var_delta <= 1e-12, f"delta={var_delta:.12f}", var_delta),
            FaultCheckOutcome("causal_watermark_quarantine", len(ing_rep.quarantined_future_ids) == 1, f"q={list(ing_rep.quarantined_future_ids)}"),
        ]

        store = DryerCheckpointStore(":memory:")
        try:
            v1 = store.get_active_rule()
            snap_a = reduce_records_to_tiers(ing_rep.records[:16], v1)
            deltas_a = [accumulator_to_delta(a) for a in snap_a.accumulators.values()]
            c1 = store.commit_tier_deltas("batch-a", v1.rule_version, deltas_a, snap_a.digest, v1.lock_epoch)
            c1_dup = store.commit_tier_deltas("batch-a", v1.rule_version, deltas_a, snap_a.digest)
            checks.append(FaultCheckOutcome(
                "idempotent_commit_replay",
                c1_dup.idempotent_replay and c1.checkpoint_digest == c1_dup.checkpoint_digest,
                f"digest={c1.checkpoint_digest}",
            ))

            snap_b = reduce_records_to_tiers(ing_rep.records[16:], v1)
            store.commit_tier_deltas("batch-b", v1.rule_version, [accumulator_to_delta(a) for a in snap_b.accumulators.values()], snap_b.digest)
            ret = store.retract_commit("batch-b", v1.rule_version)
            checks.append(FaultCheckOutcome(
                "late_shard_exact_retraction",
                (not ret.already_retracted) and ret.checkpoint_digest == c1.checkpoint_digest,
                f"post={ret.checkpoint_digest}",
            ))

            stale_epoch = v1.lock_epoch
            v2 = store.switch_active_rule(DEFAULT_RULE_V2.rule_version, expected_lock_epoch=stale_epoch)
            lock_rejected = False
            try:
                store.switch_active_rule(DEFAULT_RULE_V1.rule_version, expected_lock_epoch=stale_epoch)
            except OptimisticLockError:
                lock_rejected = True
            checks.append(FaultCheckOutcome("optimistic_lock_version_switch", lock_rejected, f"stale={stale_epoch},active={v2.lock_epoch}"))

            snap_v2 = reduce_records_to_tiers(ing_rep.records, v2)
            store.commit_tier_deltas("batch-v2", v2.rule_version, [accumulator_to_delta(a) for a in snap_v2.accumulators.values()], snap_v2.digest)
            v1_back = store.switch_active_rule(DEFAULT_RULE_V1.rule_version, expected_lock_epoch=v2.lock_epoch)
            v1_dig = store.version_digest(v1_back.rule_version)
            checks.append(FaultCheckOutcome("rollback_version_isolation", v1_dig == c1.checkpoint_digest, f"v1_digest={v1_dig}"))
        finally:
            store.close()

        ext_w = compute_stable_risk_weights({"ZONE-A": 1e5, "ZONE-B": 1e5 - 2.0, "ZONE-C": -1e5}, {"ZONE-A": True, "ZONE-B": True, "ZONE-C": True}, 2.0)
        w_sum = sum(ext_w.values())
        checks.append(FaultCheckOutcome(
            "extreme_score_weight_stability",
            all(math.isfinite(v) for v in ext_w.values()) and abs(w_sum - 1.0) <= 1e-12,
            f"weight_sum={w_sum:.12f}", abs(w_sum - 1.0),
        ))
        return FaultReplayReport(seed, parity.passed and all(c.passed for c in checks), parity, tuple(checks))

    def benchmark(self, total_items: int = 800, batch_count: int = 8, seed: int = 9909) -> BenchmarkResult:
        items, batches = max(16, int(total_items)), max(1, int(batch_count))
        batch_size = max(1, math.ceil(items / batches))
        ingestor, reducer = DeckBoardIngestor(IngestPolicy()), TunnelTierReducer(DEFAULT_RULE_V1)

        tracemalloc.start()
        t_start = time.perf_counter()
        latencies: list[float] = []
        processed = 0
        for b_idx in range(batches):
            cur_n = min(batch_size, items - processed)
            if cur_n <= 0:
                break
            t0 = time.perf_counter()
            raw = make_synthetic_deck_samples(cur_n, seed + b_idx, False, 1_700_000_000 + processed * 5)
            reducer.fold_batch(ingestor.ingest(raw).records)
            latencies.append((time.perf_counter() - t0) * 1000.0)
            processed += cur_n
        snap = reducer.snapshot()
        elapsed = max(1e-9, time.perf_counter() - t_start)
        _, peak_bytes = tracemalloc.get_traced_memory()
        tracemalloc.stop()

        sorted_lat = sorted(latencies)
        p95_ms = sorted_lat[min(len(sorted_lat) - 1, int(math.ceil(0.95 * len(sorted_lat))) - 1)] if sorted_lat else 0.0
        return BenchmarkResult(
            processed, len(latencies), batch_size, elapsed, processed / elapsed,
            p95_ms, peak_bytes / 1024.0, peak_bytes / max(1, processed), len(snap.summaries), snap.digest,
        )


def verify_five_mode_parity(
    samples: Sequence[BoardMoistureSample], rule: DryerRuleVersion | None = None,
    micro_batch_size: int = 5, seed: int = 9909, watermark_ts: int | None = None,
) -> FiveModeParityReport:
    return BoardBatchReplayVerifier().verify_five_modes(samples, rule, micro_batch_size, seed, watermark_ts)


def run_fault_replay(seed: int = 9909) -> FaultReplayReport:
    return BoardBatchReplayVerifier().run_fault_replay(seed=seed)


def run_scaling_benchmark(total_items: int = 800, batch_count: int = 8, seed: int = 9909) -> BenchmarkResult:
    return BoardBatchReplayVerifier().benchmark(total_items=total_items, batch_count=batch_count, seed=seed)
