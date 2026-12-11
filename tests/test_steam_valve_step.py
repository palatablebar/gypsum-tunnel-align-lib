"""Unit tests for steam_valve_step module."""

from __future__ import annotations

import unittest

from gypsum_tunnel_align.deck_board_ingest import (
    BoardMoistureSample,
    DeckBoardIngestor,
    make_synthetic_deck_samples,
)
from gypsum_tunnel_align.dryer_ckpt_store import DEFAULT_RULE_V1, DEFAULT_RULE_V2
from gypsum_tunnel_align.steam_valve_step import (
    SteamValveController,
    ValveRuleMismatchError,
    ValveStepConfig,
    compute_valve_update_from_snapshot,
)
from gypsum_tunnel_align.tunnel_tier_reduce import reduce_records_to_tiers


class TestSteamValveStep(unittest.TestCase):
    """Verify micro-batch gradient parity, L2 norm clipping, decay, and rule isolation."""

    def test_micro_batch_accumulation_matches_full_batch_step_exactly(self) -> None:
        samples = make_synthetic_deck_samples(count=30, seed=505, include_faults=True)
        records = list(DeckBoardIngestor().ingest(samples).records)

        full_snap = reduce_records_to_tiers(records, DEFAULT_RULE_V1)
        full_res = compute_valve_update_from_snapshot(full_snap, DEFAULT_RULE_V1)

        micro_ctl = SteamValveController(DEFAULT_RULE_V1)
        for idx in range(0, len(records), 4):
            chunk_snap = reduce_records_to_tiers(records[idx : idx + 4], DEFAULT_RULE_V1)
            micro_ctl.accumulate_snapshot(chunk_snap)
        micro_res = micro_ctl.apply_step()

        self.assertEqual(full_res.was_clipped, micro_res.was_clipped)
        self.assertAlmostEqual(full_res.global_grad_norm, micro_res.global_grad_norm, delta=1e-12)
        self.assertEqual(len(full_res.updates), len(micro_res.updates))
        for fu, mu in zip(full_res.updates, micro_res.updates):
            self.assertEqual(fu.zone_id, mu.zone_id)
            self.assertAlmostEqual(fu.raw_mean_gradient, mu.raw_mean_gradient, delta=1e-12)
            self.assertAlmostEqual(fu.new_opening_pct, mu.new_opening_pct, delta=1e-12)

    def test_l2_norm_clipping_bounds_large_moisture_spike(self) -> None:
        samples = [
            BoardMoistureSample("SP1", "ZONE-A", 1, 100, 45.0, 150.0),
            BoardMoistureSample("SP2", "ZONE-B", 1, 101, 42.0, 152.0),
        ]
        snap = reduce_records_to_tiers(DeckBoardIngestor().ingest(samples).records, DEFAULT_RULE_V1)
        res = compute_valve_update_from_snapshot(snap, DEFAULT_RULE_V1)
        self.assertTrue(res.was_clipped)
        clipped_norm = sum(u.clipped_gradient**2 for u in res.updates) ** 0.5
        self.assertAlmostEqual(clipped_norm, DEFAULT_RULE_V1.max_grad_norm, delta=1e-9)

    def test_decay_schedule_reduces_effective_lr_monotonically(self) -> None:
        samples = [BoardMoistureSample("D1", "ZONE-A", 1, 100, 14.0, 165.0)]
        snap = reduce_records_to_tiers(DeckBoardIngestor().ingest(samples).records, DEFAULT_RULE_V1)
        ctl = SteamValveController(DEFAULT_RULE_V1, ValveStepConfig(decay_rate=0.25))
        ctl.accumulate_snapshot(snap)
        step0 = ctl.apply_step()
        ctl.accumulate_snapshot(snap)
        step1 = ctl.apply_step()
        self.assertGreater(step0.effective_lr, step1.effective_lr)
        self.assertEqual(step0.step_index, 0)
        self.assertEqual(step1.step_index, 1)

    def test_rule_switch_isolates_and_discards_stale_pending_gradients(self) -> None:
        samples = [BoardMoistureSample("G1", "ZONE-A", 1, 100, 28.0, 150.0)]
        records = DeckBoardIngestor().ingest(samples).records
        snap_v1 = reduce_records_to_tiers(records, DEFAULT_RULE_V1)
        snap_v2 = reduce_records_to_tiers(records, DEFAULT_RULE_V2)

        ctl = SteamValveController(DEFAULT_RULE_V1)
        ctl.accumulate_snapshot(snap_v1)
        self.assertEqual(ctl.current_state().micro_batches_folded, 1)

        state_after_switch = ctl.switch_rule(DEFAULT_RULE_V2)
        self.assertEqual(state_after_switch.rule_version, DEFAULT_RULE_V2.rule_version)
        self.assertEqual(state_after_switch.micro_batches_folded, 0)
        self.assertEqual(state_after_switch.zone_counts, {})

        ctl.accumulate_snapshot(snap_v2)
        step_v2 = ctl.apply_step()
        self.assertEqual(step_v2.rule_version, DEFAULT_RULE_V2.rule_version)
        self.assertEqual(step_v2.updates[0].active_count, 1)

    def test_rejects_snapshot_from_mismatched_rule_version(self) -> None:
        samples = [BoardMoistureSample("G1", "ZONE-A", 1, 100, 13.0, 155.0)]
        snap_v2 = reduce_records_to_tiers(DeckBoardIngestor().ingest(samples).records, DEFAULT_RULE_V2)
        ctl = SteamValveController(DEFAULT_RULE_V1)
        with self.assertRaises(ValveRuleMismatchError):
            ctl.accumulate_snapshot(snap_v2)

    def test_empty_step_is_safe_and_preserves_step_index(self) -> None:
        ctl = SteamValveController(DEFAULT_RULE_V1)
        res = ctl.apply_step()
        self.assertEqual(res.updates, ())
        self.assertEqual(res.global_grad_norm, 0.0)
        self.assertEqual(ctl.current_state().step_index, 0)


if __name__ == "__main__":
    unittest.main()
