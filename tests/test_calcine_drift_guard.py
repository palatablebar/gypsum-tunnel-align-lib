"""Unit tests for calcine_drift_guard module."""

from __future__ import annotations

import math
import unittest

from gypsum_tunnel_align.calcine_drift_guard import (
    CalcineDriftGuard,
    compute_stable_risk_weights,
    evaluate_calcine_drift,
)
from gypsum_tunnel_align.deck_board_ingest import BoardMoistureSample, DeckBoardIngestor
from gypsum_tunnel_align.dryer_ckpt_store import DEFAULT_RULE_V1, DEFAULT_RULE_V2
from gypsum_tunnel_align.tunnel_tier_reduce import reduce_records_to_tiers


class TestCalcineDriftGuard(unittest.TestCase):
    """Verify overflow/underflow-safe risk normalization, empty guard, and outlier isolation."""

    def test_extreme_positive_scores_never_overflow(self) -> None:
        weights = compute_stable_risk_weights(
            {"ZONE-A": 100_000.0, "ZONE-B": 99_996.0, "ZONE-C": 99_992.0},
            active_flags={"ZONE-A": True, "ZONE-B": True, "ZONE-C": True},
            temp_scale=4.0,
        )
        self.assertTrue(all(math.isfinite(w) for w in weights.values()))
        self.assertAlmostEqual(sum(weights.values()), 1.0, delta=1e-12)
        self.assertGreater(weights["ZONE-A"], weights["ZONE-B"])
        self.assertGreater(weights["ZONE-B"], weights["ZONE-C"])

    def test_extreme_negative_scores_never_underflow_to_nan(self) -> None:
        weights = compute_stable_risk_weights(
            {"ZONE-A": -100_000.0, "ZONE-B": -100_000.0, "ZONE-C": -100_004.0},
            active_flags={"ZONE-A": True, "ZONE-B": True, "ZONE-C": True},
            temp_scale=2.0,
        )
        self.assertTrue(all(math.isfinite(w) for w in weights.values()))
        self.assertAlmostEqual(sum(weights.values()), 1.0, delta=1e-12)
        self.assertAlmostEqual(weights["ZONE-A"], weights["ZONE-B"], delta=1e-12)

    def test_inactive_zones_receive_exact_zero_weight(self) -> None:
        weights = compute_stable_risk_weights(
            {"ZONE-A": 5.0, "ZONE-B": 1.0, "ZONE-PAD": 50_000.0},
            active_flags={"ZONE-A": True, "ZONE-B": True, "ZONE-PAD": False},
            temp_scale=4.0,
        )
        self.assertEqual(weights["ZONE-PAD"], 0.0)
        self.assertAlmostEqual(weights["ZONE-A"] + weights["ZONE-B"], 1.0, delta=1e-12)

    def test_scorched_outlier_zone_is_isolated_while_healthy_zones_pass(self) -> None:
        samples = [
            BoardMoistureSample("A1", "ZONE-A", 1, 100, 14.0, 152.0),
            BoardMoistureSample("B1", "ZONE-B", 1, 101, 12.8, 160.0),
            BoardMoistureSample("D1", "ZONE-D", 4, 102, 7.0, 188.0),
        ]
        snap = reduce_records_to_tiers(DeckBoardIngestor().ingest(samples).records, DEFAULT_RULE_V1)
        report = evaluate_calcine_drift(snap, DEFAULT_RULE_V1)
        self.assertEqual(report.isolated_zones, ("ZONE-D",))
        self.assertEqual(report.healthy_zones, ("ZONE-A", "ZONE-B"))
        self.assertAlmostEqual(report.total_weight_sum, 1.0, delta=1e-12)

    def test_rule_version_threshold_changes_isolation_outcome(self) -> None:
        samples = [
            BoardMoistureSample("C1", "ZONE-C", 2, 100, 11.2, 171.0),
        ]
        records = DeckBoardIngestor().ingest(samples).records
        rep_v1 = evaluate_calcine_drift(
            reduce_records_to_tiers(records, DEFAULT_RULE_V1), DEFAULT_RULE_V1
        )
        rep_v2 = evaluate_calcine_drift(
            reduce_records_to_tiers(records, DEFAULT_RULE_V2), DEFAULT_RULE_V2
        )
        # v1 max_exhaust_temp_c=175 -> healthy; v2 max_exhaust_temp_c=168 -> isolated
        self.assertEqual(rep_v1.isolated_zones, ())
        self.assertEqual(rep_v2.isolated_zones, ("ZONE-C",))

    def test_empty_snapshot_returns_safe_zero_report(self) -> None:
        empty_snap = reduce_records_to_tiers([], DEFAULT_RULE_V1)
        report = CalcineDriftGuard().evaluate(empty_snap, DEFAULT_RULE_V1)
        self.assertEqual(report.assessments, ())
        self.assertEqual(report.total_weight_sum, 0.0)
        self.assertEqual(report.max_risk_score, 0.0)


if __name__ == "__main__":
    unittest.main()
