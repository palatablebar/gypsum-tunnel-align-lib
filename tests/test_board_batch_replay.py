"""Unit tests for board_batch_replay parity, fault-replay, and benchmark module."""

from __future__ import annotations

import unittest

from gypsum_tunnel_align.board_batch_replay import (
    BoardBatchReplayVerifier,
    run_fault_replay,
    run_scaling_benchmark,
    verify_five_mode_parity,
)
from gypsum_tunnel_align.deck_board_ingest import make_synthetic_deck_samples
from gypsum_tunnel_align.dryer_ckpt_store import DEFAULT_RULE_V1, DEFAULT_RULE_V2


class TestBoardBatchReplay(unittest.TestCase):
    """Verify five-mode equivalence, fault-replay suite, and O(N) streaming memory."""

    def test_five_mode_parity_passes_with_zero_delta_on_v1(self) -> None:
        samples = make_synthetic_deck_samples(count=32, seed=701, include_faults=True)
        rep = verify_five_mode_parity(
            samples,
            rule=DEFAULT_RULE_V1,
            micro_batch_size=5,
            seed=701,
            watermark_ts=1_700_000_000 + 32 * 5,
        )
        self.assertTrue(rep.passed)
        self.assertTrue(rep.all_digests_equal)
        self.assertEqual(rep.max_tier_abs_delta, 0.0)
        self.assertEqual(rep.max_valve_abs_delta, 0.0)
        self.assertEqual(rep.padded_isolation_delta, 0.0)

    def test_five_mode_parity_holds_under_high_offset_and_v2_rule(self) -> None:
        samples = make_synthetic_deck_samples(
            count=28, seed=702, include_faults=True, wetness_offset=1_000_000.0
        )
        rep = verify_five_mode_parity(
            samples,
            rule=DEFAULT_RULE_V2,
            micro_batch_size=3,
            seed=702,
            watermark_ts=1_700_000_000 + 28 * 5,
        )
        self.assertTrue(rep.passed)
        self.assertLessEqual(rep.max_tier_abs_delta, 1e-12)
        self.assertLessEqual(rep.max_valve_abs_delta, 1e-12)

    def test_fault_replay_suite_passes_all_seven_fault_checks(self) -> None:
        report = run_fault_replay(seed=9909)
        self.assertTrue(report.all_passed)
        self.assertTrue(report.parity.passed)
        self.assertEqual(len(report.checks), 7)
        for chk in report.checks:
            self.assertTrue(chk.passed, msg=f"Check failed: {chk.check_name}: {chk.detail}")

    def test_scaling_benchmark_measures_linear_bounded_memory(self) -> None:
        small = run_scaling_benchmark(total_items=120, batch_count=4, seed=801)
        larger = run_scaling_benchmark(total_items=360, batch_count=6, seed=801)
        self.assertEqual(small.total_items, 120)
        self.assertEqual(larger.total_items, 360)
        self.assertGreater(small.items_per_sec, 0.0)
        self.assertGreater(larger.items_per_sec, 0.0)
        self.assertGreater(larger.peak_memory_kib, 0.0)
        # Streaming reducer should stay bounded well below quadratic blowup.
        self.assertLess(larger.peak_memory_kib, max(2048.0, small.peak_memory_kib * 4.0))

    def test_benchmark_is_deterministic_in_digest_across_runs(self) -> None:
        verifier = BoardBatchReplayVerifier()
        r1 = verifier.benchmark(total_items=160, batch_count=4, seed=909)
        r2 = verifier.benchmark(total_items=160, batch_count=4, seed=909)
        self.assertEqual(r1.digest, r2.digest)
        self.assertEqual(r1.tier_count, r2.tier_count)

    def test_five_mode_parity_report_serializes_cleanly(self) -> None:
        samples = make_synthetic_deck_samples(count=16, seed=910, include_faults=False)
        rep_dict = verify_five_mode_parity(samples, micro_batch_size=4, seed=910).to_dict()
        self.assertEqual(len(rep_dict["mode_digests"]), 5)
        self.assertTrue(rep_dict["passed"])


if __name__ == "__main__":
    unittest.main()
