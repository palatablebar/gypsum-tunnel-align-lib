"""Unit tests for dryer_ckpt_store SQLite WAL repository."""

from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from gypsum_tunnel_align.deck_board_ingest import BoardMoistureSample, DeckBoardIngestor
from gypsum_tunnel_align.dryer_ckpt_store import (
    DEFAULT_RULE_V1,
    DEFAULT_RULE_V2,
    DryerCheckpointStore,
    OptimisticLockError,
    RuleVersionNotFoundError,
)
from gypsum_tunnel_align.tunnel_tier_reduce import (
    accumulator_to_delta,
    reduce_records_to_tiers,
)


class TestDryerCkptStore(unittest.TestCase):
    """Verify SQLite WAL transactions, idempotency, retraction, optimistic locks, and rollback."""

    def _make_deltas(self, samples: list[BoardMoistureSample], rule) -> tuple[list, str]:
        ing = DeckBoardIngestor().ingest(samples)
        snap = reduce_records_to_tiers(ing.records, rule)
        deltas = [accumulator_to_delta(acc) for acc in snap.accumulators.values()]
        return (deltas, snap.digest)

    def test_wal_file_store_bootstraps_and_persists_checkpoints(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_file = str(Path(tmpdir) / "dryer.db")
            store = DryerCheckpointStore(db_file)
            try:
                rule = store.get_active_rule()
                self.assertEqual(rule.rule_version, DEFAULT_RULE_V1.rule_version)
                deltas, digest = self._make_deltas(
                    [BoardMoistureSample("W1", "ZONE-A", 1, 100, 13.0, 155.0)], rule
                )
                out = store.commit_tier_deltas("b-wal-1", rule.rule_version, deltas, digest)
                self.assertFalse(out.idempotent_replay)
                self.assertEqual(out.record_count, 1)
            finally:
                store.close()

            reopened = DryerCheckpointStore(db_file)
            try:
                rows = reopened.load_tier_checkpoints(DEFAULT_RULE_V1.rule_version)
                self.assertEqual(len(rows), 1)
                self.assertEqual(rows[0].active_count, 1)
            finally:
                reopened.close()

    def test_idempotent_batch_commit_prevents_double_counting(self) -> None:
        store = DryerCheckpointStore(":memory:")
        try:
            rule = store.get_active_rule()
            deltas, digest = self._make_deltas(
                [
                    BoardMoistureSample("I1", "ZONE-A", 1, 100, 12.2, 150.0),
                    BoardMoistureSample("I2", "ZONE-A", 1, 101, 12.8, 154.0),
                ],
                rule,
            )
            c1 = store.commit_tier_deltas("batch-idem", rule.rule_version, deltas, digest)
            c2 = store.commit_tier_deltas("batch-idem", rule.rule_version, deltas, digest)
            self.assertFalse(c1.idempotent_replay)
            self.assertTrue(c2.idempotent_replay)
            self.assertEqual(c1.checkpoint_digest, c2.checkpoint_digest)
            rows = store.load_tier_checkpoints(rule.rule_version)
            self.assertEqual(rows[0].active_count, 2)
        finally:
            store.close()

    def test_retract_commit_restores_exact_prior_checkpoint_digest(self) -> None:
        store = DryerCheckpointStore(":memory:")
        try:
            rule = store.get_active_rule()
            d_a, dig_a = self._make_deltas(
                [BoardMoistureSample("R1", "ZONE-B", 2, 100, 14.0, 158.0)], rule
            )
            d_b, dig_b = self._make_deltas(
                [BoardMoistureSample("R2", "ZONE-B", 2, 105, 16.5, 164.0)], rule
            )
            ca = store.commit_tier_deltas("batch-base", rule.rule_version, d_a, dig_a)
            store.commit_tier_deltas("batch-late", rule.rule_version, d_b, dig_b)
            ret = store.retract_commit("batch-late", rule.rule_version)
            self.assertFalse(ret.already_retracted)
            self.assertEqual(ret.checkpoint_digest, ca.checkpoint_digest)
            ret_again = store.retract_commit("batch-late", rule.rule_version)
            self.assertTrue(ret_again.already_retracted)
            self.assertEqual(ret_again.checkpoint_digest, ca.checkpoint_digest)
        finally:
            store.close()

    def test_optimistic_lock_rejects_stale_epoch_on_commit_and_switch(self) -> None:
        store = DryerCheckpointStore(":memory:")
        try:
            v1 = store.get_active_rule()
            stale_epoch = v1.lock_epoch
            v2 = store.switch_active_rule(DEFAULT_RULE_V2.rule_version, expected_lock_epoch=stale_epoch)
            self.assertGreater(v2.lock_epoch, stale_epoch)
            with self.assertRaises(OptimisticLockError):
                store.switch_active_rule(DEFAULT_RULE_V1.rule_version, expected_lock_epoch=stale_epoch)
            d_v2, dig_v2 = self._make_deltas(
                [BoardMoistureSample("L1", "ZONE-A", 1, 100, 11.0, 155.0)], v2
            )
            with self.assertRaises(OptimisticLockError):
                store.commit_tier_deltas(
                    "batch-stale", v2.rule_version, d_v2, dig_v2, expected_lock_epoch=stale_epoch
                )
        finally:
            store.close()

    def test_version_rollback_keeps_checkpoints_strictly_isolated(self) -> None:
        store = DryerCheckpointStore(":memory:")
        try:
            v1 = store.get_active_rule()
            d_v1, dig_v1 = self._make_deltas(
                [BoardMoistureSample("V1-A", "ZONE-A", 1, 100, 12.5, 155.0)], v1
            )
            c_v1 = store.commit_tier_deltas("b-v1", v1.rule_version, d_v1, dig_v1)

            v2 = store.switch_active_rule(DEFAULT_RULE_V2.rule_version, expected_lock_epoch=v1.lock_epoch)
            d_v2, dig_v2 = self._make_deltas(
                [
                    BoardMoistureSample("V2-A", "ZONE-A", 1, 101, 20.0, 175.0),
                    BoardMoistureSample("V2-B", "ZONE-D", 4, 102, 19.0, 180.0),
                ],
                v2,
            )
            store.commit_tier_deltas("b-v2", v2.rule_version, d_v2, dig_v2)

            v1_restored = store.switch_active_rule(
                DEFAULT_RULE_V1.rule_version, expected_lock_epoch=v2.lock_epoch
            )
            self.assertEqual(store.version_digest(v1_restored.rule_version), c_v1.checkpoint_digest)
            v1_rows = store.load_tier_checkpoints(v1_restored.rule_version)
            self.assertEqual(len(v1_rows), 1)
            self.assertEqual(v1_rows[0].active_count, 1)
        finally:
            store.close()

    def test_unknown_rule_version_raises_not_found(self) -> None:
        store = DryerCheckpointStore(":memory:")
        try:
            with self.assertRaises(RuleVersionNotFoundError):
                store.switch_active_rule("v99-nonexistent")
        finally:
            store.close()


if __name__ == "__main__":
    unittest.main()
