"""Unit tests for deck_board_ingest module."""

from __future__ import annotations

import math
import random
import unittest

from gypsum_tunnel_align.deck_board_ingest import (
    BoardMoistureSample,
    DeckBoardIngestor,
    IngestPolicy,
    IngestValidationError,
    MaskReason,
    make_synthetic_deck_samples,
    sample_from_dict,
)


class TestDeckBoardIngest(unittest.TestCase):
    """Verify causal watermark gating, zero-contribution masking, and canonical order."""

    def test_causal_watermark_quarantines_future_events(self) -> None:
        samples = [
            BoardMoistureSample("S-1", "ZONE-A", 1, 100, 12.1, 152.0),
            BoardMoistureSample("S-2", "ZONE-A", 1, 105, 12.3, 153.0),
            BoardMoistureSample("S-FUTURE", "ZONE-A", 1, 106, 25.0, 210.0),
        ]
        report = DeckBoardIngestor(IngestPolicy(watermark_ts=105)).ingest(samples)
        self.assertEqual(report.active_count, 2)
        self.assertEqual(report.quarantined_future_ids, ("S-FUTURE",))
        self.assertEqual([r.sample_id for r in report.records], ["S-1", "S-2"])

    def test_masks_empty_slot_broken_board_sentinels_and_non_finite(self) -> None:
        samples = [
            BoardMoistureSample("S-OK", "ZONE-A", 1, 100, 13.0, 155.0),
            BoardMoistureSample("S-PAD", "ZONE-A", 1, 101, 999.0, 999.0, slot_mask=0),
            BoardMoistureSample("S-BRK", "ZONE-A", 1, 102, 13.5, 156.0, board_broken=True),
            BoardMoistureSample("S-OFF", "ZONE-A", 1, 103, 13.5, 156.0, slot_active=False),
            BoardMoistureSample("S-SNT", "ZONE-A", 1, 104, -999.0, 156.0),
            BoardMoistureSample("S-NAN", "ZONE-A", 1, 105, math.nan, 156.0),
            BoardMoistureSample("S-NONE", "ZONE-A", 1, 106, None, 156.0),
        ]
        report = DeckBoardIngestor().ingest(samples)
        self.assertEqual(report.active_count, 1)
        self.assertEqual(report.masked_count, 6)
        by_id = {r.sample_id: r for r in report.records}
        self.assertEqual(by_id["S-PAD"].mask_reason, MaskReason.EMPTY_SLOT)
        self.assertEqual(by_id["S-BRK"].mask_reason, MaskReason.BROKEN_BOARD)
        self.assertEqual(by_id["S-OFF"].mask_reason, MaskReason.INACTIVE_FLAG)
        self.assertEqual(by_id["S-SNT"].mask_reason, MaskReason.MISSING_SENTINEL)
        self.assertEqual(by_id["S-NAN"].mask_reason, MaskReason.NON_FINITE)
        self.assertEqual(by_id["S-NONE"].mask_reason, MaskReason.MISSING_SENTINEL)
        for sid in ("S-PAD", "S-BRK", "S-OFF", "S-SNT", "S-NAN", "S-NONE"):
            self.assertEqual(by_id[sid].weight, 0.0)
            self.assertFalse(by_id[sid].is_active)

    def test_canonical_order_and_digest_invariant_to_input_shuffle(self) -> None:
        samples = make_synthetic_deck_samples(count=20, seed=101, include_faults=True)
        shuffled = list(samples)
        random.Random(77).shuffle(shuffled)
        ing = DeckBoardIngestor(IngestPolicy(watermark_ts=1_700_000_120))
        rep_a = ing.ingest(samples)
        rep_b = ing.ingest(shuffled)
        self.assertEqual(rep_a.digest, rep_b.digest)
        self.assertEqual(rep_a.records, rep_b.records)

    def test_deduplication_is_order_independent(self) -> None:
        s1 = BoardMoistureSample("DUP-1", "ZONE-B", 2, 200, 14.0, 160.0, shard_id="shard-0")
        s2 = BoardMoistureSample("DUP-1", "ZONE-B", 2, 200, 14.5, 162.0, shard_id="shard-1")
        ing = DeckBoardIngestor()
        rep_fwd = ing.ingest([s1, s2])
        rep_rev = ing.ingest([s2, s1])
        self.assertEqual(rep_fwd.digest, rep_rev.digest)
        self.assertEqual(rep_fwd.duplicate_ids, ("DUP-1",))
        self.assertEqual(rep_fwd.records[0].dry_basis_wetness, 14.0)

    def test_rejects_out_of_bounds_deck_level_and_empty_ids(self) -> None:
        ing = DeckBoardIngestor(IngestPolicy(min_deck_level=1, max_deck_level=8))
        with self.assertRaises(IngestValidationError):
            ing.ingest([BoardMoistureSample("S1", "ZONE-A", 9, 100, 12.0, 150.0)])
        with self.assertRaises(IngestValidationError):
            ing.ingest([BoardMoistureSample("", "ZONE-A", 1, 100, 12.0, 150.0)])
        with self.assertRaises(IngestValidationError):
            ing.ingest([BoardMoistureSample("S1", "ZONE-A", 1, -1, 12.0, 150.0)])

    def test_sample_from_dict_parses_and_validates(self) -> None:
        parsed = sample_from_dict(
            {
                "sample_id": "BRD-10",
                "zone_id": "ZONE-C",
                "deck_level": 3,
                "event_ts": 500,
                "dry_basis_wetness": 11.4,
                "exhaust_temp_c": 165.2,
                "slot_mask": 1,
            }
        )
        self.assertEqual(parsed.sample_id, "BRD-10")
        self.assertEqual(parsed.deck_level, 3)
        with self.assertRaises(IngestValidationError):
            sample_from_dict({"sample_id": "ONLY-ID"})


if __name__ == "__main__":
    unittest.main()
