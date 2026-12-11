"""Unit tests for core_wetness_align module."""

from __future__ import annotations

import math
import unittest

from gypsum_tunnel_align.core_wetness_align import (
    CoreWetnessAligner,
    align_wetness_batch,
    compute_shifted_moments,
)
from gypsum_tunnel_align.deck_board_ingest import (
    BoardMoistureSample,
    DeckBoardIngestor,
)
from gypsum_tunnel_align.dryer_ckpt_store import DEFAULT_RULE_V1, DEFAULT_RULE_V2


class TestCoreWetnessAlign(unittest.TestCase):
    """Verify high-baseline cancellation protection, zero-variance guard, and rule propagation."""

    def test_high_baseline_offset_prevents_catastrophic_cancellation(self) -> None:
        base_vals = [0.01, 0.02, 0.03, 0.05, 0.09]
        shifted_vals = [10_000_000.0 + v for v in base_vals]
        m_base = compute_shifted_moments(base_vals)
        m_shift = compute_shifted_moments(shifted_vals)
        self.assertAlmostEqual(m_shift.variance, m_base.variance, delta=1e-12)
        self.assertAlmostEqual(m_shift.std_dev, m_base.std_dev, delta=1e-12)
        self.assertAlmostEqual(m_shift.mean - 10_000_000.0, m_base.mean, delta=1e-9)

    def test_zero_variance_zone_is_guarded_without_nan(self) -> None:
        samples = [
            BoardMoistureSample("S1", "ZONE-A", 1, 100, 14.5, 160.0),
            BoardMoistureSample("S2", "ZONE-A", 2, 101, 14.5, 160.0),
            BoardMoistureSample("S3", "ZONE-A", 3, 102, 14.5, 160.0),
        ]
        ing = DeckBoardIngestor().ingest(samples)
        aligned = align_wetness_batch(ing.records, DEFAULT_RULE_V1)
        self.assertIn("ZONE-A", aligned.zero_variance_zones)
        for item in aligned.samples:
            self.assertEqual(item.wetness_z, 0.0)
            self.assertEqual(item.temp_z, 0.0)
            self.assertTrue(math.isfinite(item.wetness_z))

    def test_all_masked_empty_zone_is_guarded_with_zero_contribution(self) -> None:
        samples = [
            BoardMoistureSample("E1", "ZONE-EMPTY", 1, 100, -999.0, 155.0),
            BoardMoistureSample("E2", "ZONE-EMPTY", 2, 101, 12.0, 155.0, slot_mask=0),
        ]
        ing = DeckBoardIngestor().ingest(samples)
        aligned = CoreWetnessAligner().align(ing.records, DEFAULT_RULE_V1)
        self.assertIn("ZONE-EMPTY", aligned.empty_zones)
        profile = aligned.zone_profiles["ZONE-EMPTY"]
        self.assertTrue(profile.wetness.empty_guarded)
        self.assertEqual(profile.wetness.count, 0)
        for item in aligned.samples:
            self.assertEqual(item.weight, 0.0)
            self.assertEqual(item.wetness_z, 0.0)

    def test_masked_records_do_not_shift_active_zone_moments(self) -> None:
        clean = [
            BoardMoistureSample("A1", "ZONE-B", 1, 100, 11.0, 150.0),
            BoardMoistureSample("A2", "ZONE-B", 1, 101, 13.0, 154.0),
            BoardMoistureSample("A3", "ZONE-B", 1, 102, 15.0, 158.0),
        ]
        with_pad = clean + [
            BoardMoistureSample("P1", "ZONE-B", 1, 103, 99999.0, 99999.0, slot_mask=0),
            BoardMoistureSample("P2", "ZONE-B", 1, 104, -5000.0, 99999.0, board_broken=True),
        ]
        ing = DeckBoardIngestor()
        res_clean = align_wetness_batch(ing.ingest(clean).records, DEFAULT_RULE_V1)
        res_pad = align_wetness_batch(ing.ingest(with_pad).records, DEFAULT_RULE_V1)
        p_clean = res_clean.zone_profiles["ZONE-B"]
        p_pad = res_pad.zone_profiles["ZONE-B"]
        self.assertAlmostEqual(p_clean.wetness.mean, p_pad.wetness.mean, delta=1e-12)
        self.assertAlmostEqual(p_clean.wetness.variance, p_pad.wetness.variance, delta=1e-12)

    def test_rule_version_propagates_to_target_gaps_and_headroom(self) -> None:
        samples = [
            BoardMoistureSample("R1", "ZONE-C", 1, 100, 12.0, 165.0),
            BoardMoistureSample("R2", "ZONE-C", 2, 101, 14.0, 171.0),
        ]
        records = DeckBoardIngestor().ingest(samples).records
        res_v1 = align_wetness_batch(records, DEFAULT_RULE_V1)
        res_v2 = align_wetness_batch(records, DEFAULT_RULE_V2)
        self.assertEqual(res_v1.rule_version, DEFAULT_RULE_V1.rule_version)
        self.assertEqual(res_v2.rule_version, DEFAULT_RULE_V2.rule_version)
        self.assertAlmostEqual(res_v1.samples[0].wetness_target_gap, 12.0 - 12.5, delta=1e-12)
        self.assertAlmostEqual(res_v2.samples[0].wetness_target_gap, 12.0 - 10.8, delta=1e-12)
        self.assertAlmostEqual(res_v1.samples[0].temp_headroom_c, 175.0 - 165.0, delta=1e-12)
        self.assertAlmostEqual(res_v2.samples[0].temp_headroom_c, 168.0 - 165.0, delta=1e-12)

    def test_single_active_board_triggers_zero_variance_guard(self) -> None:
        samples = [BoardMoistureSample("SOLO", "ZONE-D", 4, 200, 10.5, 170.0)]
        records = DeckBoardIngestor().ingest(samples).records
        res = align_wetness_batch(records, DEFAULT_RULE_V1)
        self.assertIn("ZONE-D", res.zero_variance_zones)
        self.assertEqual(res.samples[0].wetness_z, 0.0)


if __name__ == "__main__":
    unittest.main()
