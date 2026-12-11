"""Unit tests for tunnel_tier_reduce module."""

from __future__ import annotations

from collections import defaultdict
import random
import unittest

from gypsum_tunnel_align.deck_board_ingest import (
    BoardMoistureSample,
    DeckBoardIngestor,
    make_synthetic_deck_samples,
)
from gypsum_tunnel_align.dryer_ckpt_store import DEFAULT_RULE_V1, DEFAULT_RULE_V2
from gypsum_tunnel_align.tunnel_tier_reduce import (
    TierMismatchError,
    TunnelTierReducer,
    merge_tier_maps,
    reduce_records_to_tiers,
    retract_tier_maps,
)


class TestTunnelTierReduce(unittest.TestCase):
    """Verify 10^9 integer fixed-point five-mode equivalence and exact retraction."""

    def test_single_micro_full_shuffled_sharded_exact_equivalence(self) -> None:
        samples = make_synthetic_deck_samples(count=40, seed=303, include_faults=True)
        ing = DeckBoardIngestor()
        records = list(ing.ingest(samples).records)

        full_snap = reduce_records_to_tiers(records, DEFAULT_RULE_V1)

        single_red = TunnelTierReducer(DEFAULT_RULE_V1)
        for rec in records:
            single_red.fold_record(rec)
        single_snap = single_red.snapshot()

        micro_maps = [
            reduce_records_to_tiers(records[i : i + 7], DEFAULT_RULE_V1).accumulators
            for i in range(0, len(records), 7)
        ]
        micro_snap = merge_tier_maps(micro_maps, DEFAULT_RULE_V1.rule_version)

        shuffled = list(records)
        random.Random(99).shuffle(shuffled)
        shuffled_snap = reduce_records_to_tiers(shuffled, DEFAULT_RULE_V1)

        by_shard = defaultdict(list)
        for rec in records:
            by_shard[rec.shard_id].append(rec)
        shard_maps = [
            reduce_records_to_tiers(recs, DEFAULT_RULE_V1).accumulators
            for recs in by_shard.values()
        ]
        sharded_snap = merge_tier_maps(shard_maps, DEFAULT_RULE_V1.rule_version)

        for other in (single_snap, micro_snap, shuffled_snap, sharded_snap):
            self.assertEqual(full_snap.digest, other.digest)
            self.assertEqual(full_snap.summaries, other.summaries)

    def test_high_offset_micro_unit_fixed_point_variance_accuracy(self) -> None:
        base = [
            BoardMoistureSample(f"B{i}", "ZONE-A", 1, 100 + i, 12.0 + 0.01 * i, 150.0 + 0.1 * i)
            for i in range(5)
        ]
        shifted = [
            BoardMoistureSample(
                f"S{i}", "ZONE-A", 1, 100 + i, 1_000_000.0 + 12.0 + 0.01 * i, 150.0 + 0.1 * i
            )
            for i in range(5)
        ]
        ing = DeckBoardIngestor()
        snap_base = reduce_records_to_tiers(ing.ingest(base).records, DEFAULT_RULE_V1)
        snap_shift = reduce_records_to_tiers(ing.ingest(shifted).records, DEFAULT_RULE_V1)
        self.assertAlmostEqual(
            snap_base.summaries[0].wetness_variance,
            snap_shift.summaries[0].wetness_variance,
            delta=1e-12,
        )

    def test_exact_late_batch_retraction_restores_prior_digest(self) -> None:
        samples = make_synthetic_deck_samples(count=24, seed=404, include_faults=False)
        records = list(DeckBoardIngestor().ingest(samples).records)
        snap_a = reduce_records_to_tiers(records[:14], DEFAULT_RULE_V1)
        snap_b = reduce_records_to_tiers(records[14:], DEFAULT_RULE_V1)
        merged = merge_tier_maps(
            [snap_a.accumulators, snap_b.accumulators], DEFAULT_RULE_V1.rule_version
        )
        retracted = retract_tier_maps(
            merged.accumulators, snap_b.accumulators, DEFAULT_RULE_V1.rule_version
        )
        self.assertEqual(retracted.digest, snap_a.digest)
        self.assertEqual(retracted.summaries, snap_a.summaries)

    def test_masked_records_contribute_zero_to_accumulators(self) -> None:
        active_samples = [
            BoardMoistureSample("A1", "ZONE-B", 2, 100, 13.2, 158.0),
            BoardMoistureSample("A2", "ZONE-B", 2, 101, 14.8, 162.0),
        ]
        padded_samples = active_samples + [
            BoardMoistureSample("PAD1", "ZONE-B", 2, 102, 50000.0, 900.0, slot_mask=0),
            BoardMoistureSample("PAD2", "ZONE-B", 2, 103, -999.0, 160.0),
        ]
        ing = DeckBoardIngestor()
        snap_a = reduce_records_to_tiers(ing.ingest(active_samples).records, DEFAULT_RULE_V1)
        snap_p = reduce_records_to_tiers(ing.ingest(padded_samples).records, DEFAULT_RULE_V1)
        self.assertEqual(snap_a.digest, snap_p.digest)
        self.assertEqual(snap_a.total_active_count, 2)
        self.assertEqual(snap_p.total_active_count, 2)

    def test_rejects_cross_rule_version_merge(self) -> None:
        samples = [BoardMoistureSample("X1", "ZONE-A", 1, 100, 12.0, 155.0)]
        records = DeckBoardIngestor().ingest(samples).records
        snap_v1 = reduce_records_to_tiers(records, DEFAULT_RULE_V1)
        snap_v2 = reduce_records_to_tiers(records, DEFAULT_RULE_V2)
        with self.assertRaises(TierMismatchError):
            merge_tier_maps([snap_v1.accumulators, snap_v2.accumulators], DEFAULT_RULE_V1.rule_version)

    def test_rejects_over_retraction_above_active_count(self) -> None:
        s1 = [BoardMoistureSample("X1", "ZONE-A", 1, 100, 12.0, 155.0)]
        s2 = [
            BoardMoistureSample("X1", "ZONE-A", 1, 100, 12.0, 155.0),
            BoardMoistureSample("X2", "ZONE-A", 1, 101, 12.4, 156.0),
        ]
        ing = DeckBoardIngestor()
        small = reduce_records_to_tiers(ing.ingest(s1).records, DEFAULT_RULE_V1)
        large = reduce_records_to_tiers(ing.ingest(s2).records, DEFAULT_RULE_V1)
        with self.assertRaises(TierMismatchError):
            retract_tier_maps(small.accumulators, large.accumulators, DEFAULT_RULE_V1.rule_version)


if __name__ == "__main__":
    unittest.main()
