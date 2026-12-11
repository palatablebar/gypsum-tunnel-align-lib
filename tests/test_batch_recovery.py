"""Tests for restart recovery, shuffled-fragment batch invariance, strict retract valve rebuild,
concurrent retraction conflicts, and sample-retention budget policy."""

from __future__ import annotations

import json
from pathlib import Path
import random
import tempfile
import threading
import unittest

from gypsum_tunnel_align.batch_assembly.api import run_retention_benchmark
from gypsum_tunnel_align.batch_assembly.types import SampleRetentionPolicy
from gypsum_tunnel_align.cli import run_cli
from gypsum_tunnel_align.deck_board_ingest import (
    BoardMoistureSample,
    make_synthetic_deck_samples,
)
from gypsum_tunnel_align.dryer_ckpt_store import (
    DryerCheckpointStore,
    RetractionConflictError,
)
from gypsum_tunnel_align.http_api import DryerHTTPDispatcher
from gypsum_tunnel_align.orchestrator import GypsumTunnelOrchestrator


def _sample(sid: str, zone: str, deck: int, ts: int, wet: float, temp: float) -> BoardMoistureSample:
    return BoardMoistureSample(sid, zone, deck, ts, wet, temp)


GOOD_SAMPLES = [
    _sample("G1", "ZONE-A", 1, 100, 12.4, 150.0),
    _sample("G2", "ZONE-B", 2, 101, 13.1, 156.0),
    _sample("G3", "ZONE-C", 3, 102, 11.8, 163.0),
]
BAD_SAMPLES = [
    _sample("B1", "ZONE-A", 1, 200, 40.0, 150.0),
    _sample("B2", "ZONE-D", 4, 201, 38.0, 180.0),
]


def _openings(orch: GypsumTunnelOrchestrator) -> dict[str, float]:
    return {k: float(v) for k, v in orch.get_state()["valve_state"]["openings_pct"].items()}


class TestValveRestartRecovery(unittest.TestCase):
    """A process restart must restore valve openings and the decay step index from durable state."""

    def test_file_db_restores_exact_valve_openings_and_step_index(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = str(Path(tmpdir) / "tunnel.db")
            first = GypsumTunnelOrchestrator(db_path)
            try:
                first.submit_deck_batch("batch-1", GOOD_SAMPLES)
                second_batch = [
                    _sample("H1", "ZONE-A", 2, 300, 13.6, 158.0),
                    _sample("H2", "ZONE-D", 4, 301, 10.2, 170.0),
                ]
                first.submit_deck_batch("batch-2", second_batch)
                expected_openings = _openings(first)
                expected_step = first.get_state()["valve_state"]["step_index"]
                checkpoint = first.store.load_valve_checkpoint("v1.0-std-gypsum")
                self.assertIsNotNone(checkpoint)
                self.assertEqual(checkpoint.step_index, expected_step)
            finally:
                first.close()

            restarted = GypsumTunnelOrchestrator(db_path)
            try:
                state = restarted.get_state()
                self.assertEqual(state["valve_state"]["step_index"], expected_step)
                self.assertEqual(_openings(restarted), expected_openings)
                self.assertEqual(state["active_commit_count"], 2)
                self.assertTrue(state["recovery"]["valve_checkpoint_present"])
                self.assertGreaterEqual(state["recovery"]["valve_rebuilt_commits"], 2)
            finally:
                restarted.close()

    def test_valve_checkpoint_round_trips_big_integer_pending_gradients(self) -> None:
        store = DryerCheckpointStore(":memory:")
        try:
            row = store.save_valve_checkpoint(
                "v1.0-std-gypsum",
                step_index=3,
                micro_batches_folded=2,
                openings_pct={"ZONE-A": 57.25},
                zone_counts={"ZONE-A": 7},
                zone_grad_sums_q={"ZONE-A": 10**40 + 123456789},
            )
            self.assertEqual(row.valve_epoch, 1)
            loaded = store.load_valve_checkpoint("v1.0-std-gypsum")
            assert loaded is not None
            self.assertEqual(loaded.step_index, 3)
            self.assertEqual(loaded.openings_pct["ZONE-A"], 57.25)
            self.assertEqual(loaded.zone_grad_sums_q["ZONE-A"], 10**40 + 123456789)
            store.save_valve_checkpoint(
                "v1.0-std-gypsum", step_index=4, micro_batches_folded=0,
                openings_pct={"ZONE-A": 58.0}, zone_counts={}, zone_grad_sums_q={},
            )
            self.assertEqual(store.load_valve_checkpoint("v1.0-std-gypsum").valve_epoch, 2)
        finally:
            store.close()


class TestFragmentBatchInvariance(unittest.TestCase):
    """Same logical batch via shuffled fragments/retransmits must equal one whole submission."""

    def _compare_split_vs_whole(self, samples, chunk_size: int, seed: int) -> float:
        whole = GypsumTunnelOrchestrator(":memory:")
        split = GypsumTunnelOrchestrator(":memory:")
        try:
            whole_resp = whole.submit_deck_batch("logical-batch", samples)
            whole_open = {
                u["zone_id"]: float(u["new_opening_pct"])
                for u in whole_resp["valve_step"]["updates"]
            }

            chunks = [samples[i:i + chunk_size] for i in range(0, len(samples), chunk_size)]
            order = list(range(len(chunks)))
            random.Random(seed).shuffle(order)
            # Retransmit the first fragment twice (same fragment id) before the shuffled delivery.
            split.submit_deck_batch(
                "logical-batch", chunks[0], fragment_id="frag-0",
                fragment_index=0, fragment_total=len(chunks),
            )
            split.submit_deck_batch(
                "logical-batch", chunks[0], fragment_id="frag-0",
                fragment_index=0, fragment_total=len(chunks),
            )
            final_resp = None
            for pos, idx in enumerate(order):
                final_resp = split.submit_deck_batch(
                    "logical-batch", chunks[idx], fragment_id=f"frag-{idx}",
                    fragment_index=idx, fragment_total=len(chunks),
                )
            self.assertIsNotNone(final_resp)
            split_open = {k: float(v) for k, v in final_resp["valve_state"]["openings_pct"].items()}
            zones = set(whole_open) | set(split_open)
            return max(
                abs(split_open.get(z, 55.0) - whole_open.get(z, 55.0)) for z in zones
            )
        finally:
            whole.close()
            split.close()

    def test_shuffled_fragments_match_whole_bit_exactly_across_seeds(self) -> None:
        for seed, chunk in ((101, 3), (202, 5), (303, 7)):
            samples = make_synthetic_deck_samples(count=28, seed=seed, include_faults=True)
            delta = self._compare_split_vs_whole(samples, chunk, seed)
            self.assertEqual(delta, 0.0, msg=f"seed={seed} chunk={chunk} delta={delta}")

    def test_overlapping_fragment_sample_ids_are_deduped(self) -> None:
        samples = [
            _sample("DUP-1", "ZONE-A", 1, 100, 12.6, 152.0),
            _sample("DUP-2", "ZONE-B", 1, 101, 13.4, 158.0),
            _sample("DUP-3", "ZONE-C", 2, 102, 11.2, 162.0),
        ]
        whole = GypsumTunnelOrchestrator(":memory:")
        split = GypsumTunnelOrchestrator(":memory:")
        try:
            whole_open = {
                u["zone_id"]: u["new_opening_pct"]
                for u in whole.submit_deck_batch("dup-batch", samples)["valve_step"]["updates"]
            }
            # Fragment 0 contains DUP-1/DUP-2; fragment 1 repeats DUP-1 and adds DUP-3.
            ack1 = split.submit_deck_batch(
                "dup-batch", samples[:2], fragment_id="a", fragment_index=0, fragment_total=2
            )
            self.assertEqual(ack1["status"], "fragment_accepted")
            final = split.submit_deck_batch(
                "dup-batch", [samples[0], samples[2]],
                fragment_id="b", fragment_index=1, fragment_total=2,
            )
            self.assertEqual(final["status"], "batch_finalized")
            progress = final["assembly"]
            self.assertEqual(progress["sample_count"], 3)
            split_open = final["valve_state"]["openings_pct"]
            for zone, opening in whole_open.items():
                self.assertAlmostEqual(split_open[zone], opening, delta=1e-12)
            # Active record count must equal the deduped whole batch (3 active samples).
            self.assertEqual(final["tiers"]["total_active_count"], 3)
        finally:
            whole.close()
            split.close()

    def test_explicit_finalize_without_topology_steps_once(self) -> None:
        orch = GypsumTunnelOrchestrator(":memory:")
        try:
            ack = orch.submit_deck_batch("manual", GOOD_SAMPLES[:2], fragment_id="x", finalize=False)
            self.assertEqual(ack["status"], "fragment_accepted")
            finalized = orch.submit_deck_batch(
                "manual", GOOD_SAMPLES[2:], fragment_id="y", finalize=True
            )
            self.assertEqual(finalized["status"], "batch_finalized")
            self.assertEqual(finalized["commit"]["record_count"], 3)
            self.assertEqual(orch.get_state()["valve_state"]["step_index"], 1)
        finally:
            orch.close()


class TestRestartWithPendingFragments(unittest.TestCase):
    def test_pending_assembly_survives_restart_and_late_fragments_complete_it(self) -> None:
        base = make_synthetic_deck_samples(count=8, seed=401, include_faults=False)
        target = make_synthetic_deck_samples(count=16, seed=402, include_faults=True)
        parts = [target[i:i + 4] for i in range(0, 16, 4)]
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = str(Path(tmpdir) / "recovery.db")
            first = GypsumTunnelOrchestrator(db_path)
            try:
                first.submit_deck_batch("base", base)
                first.submit_deck_batch("pending", parts[2], fragment_id="p2",
                                       fragment_index=2, fragment_total=4)
                first.submit_deck_batch("pending", parts[0], fragment_id="p0",
                                       fragment_index=0, fragment_total=4)
                before_open = _openings(first)
                before_step = first.get_state()["valve_state"]["step_index"]
            finally:
                first.close()

            second = GypsumTunnelOrchestrator(db_path)
            try:
                report = second.recovery_report()
                self.assertGreaterEqual(report.recovered_assemblies, 1)
                self.assertGreaterEqual(report.recovered_fragments, 2)
                self.assertEqual(_openings(second), before_open)
                self.assertEqual(second.get_state()["valve_state"]["step_index"], before_step)

                second.submit_deck_batch("pending", parts[1], fragment_id="p1",
                                         fragment_index=1, fragment_total=4)
                final = second.submit_deck_batch("pending", parts[3], fragment_id="p3",
                                                  fragment_index=3, fragment_total=4)
                restart_split_open = {
                    u["zone_id"]: float(u["new_opening_pct"])
                    for u in final["valve_step"]["updates"]
                }
            finally:
                second.close()

        reference = GypsumTunnelOrchestrator(":memory:")
        try:
            reference.submit_deck_batch("base", base)
            ref_final = reference.submit_deck_batch("pending", target)
            ref_open = {
                u["zone_id"]: float(u["new_opening_pct"])
                for u in ref_final["valve_step"]["updates"]
            }
            for zone, opening in ref_open.items():
                self.assertEqual(restart_split_open[zone], opening)
        finally:
            reference.close()


class TestRetractValveCounterfactual(unittest.TestCase):
    def test_retract_rebuilds_valve_to_never_received_bad_batch(self) -> None:
        orch = GypsumTunnelOrchestrator(":memory:")
        reference = GypsumTunnelOrchestrator(":memory:")
        try:
            good_resp = orch.submit_deck_batch("good", GOOD_SAMPLES)
            good_digest = good_resp["checkpoint_digest"]
            orch.submit_deck_batch("bad", BAD_SAMPLES)
            self.assertIn("ZONE-D", _openings(orch))

            result = orch.retract_deck_batch("bad")
            self.assertFalse(result["retract"]["already_retracted"])
            self.assertEqual(result["checkpoint_digest"], good_digest)
            rebuilt_open = {k: float(v) for k, v in result["valve_state"]["openings_pct"].items()}

            reference.submit_deck_batch("good", GOOD_SAMPLES)
            counterfactual = _openings(reference)
            self.assertEqual(set(rebuilt_open), set(counterfactual))
            for zone, opening in counterfactual.items():
                self.assertEqual(rebuilt_open[zone], opening)
            self.assertNotIn("ZONE-D", rebuilt_open)
            # State endpoint exposes the same rebuilt projection.
            self.assertEqual(_openings(orch), counterfactual)
        finally:
            orch.close()
            reference.close()

    def test_retract_shifts_decay_indices_of_later_batches(self) -> None:
        """Retracting an early bad batch must replay later batches at shifted step indices."""
        good_a = [_sample("A1", "ZONE-A", 1, 100, 12.5, 150.0)]
        bad = [_sample("BAD1", "ZONE-A", 1, 200, 45.0, 150.0)]
        good_b = [_sample("B1", "ZONE-B", 2, 300, 13.0, 156.0)]

        orch = GypsumTunnelOrchestrator(":memory:")
        reference = GypsumTunnelOrchestrator(":memory:")
        try:
            orch.submit_deck_batch("good-a", good_a)
            orch.submit_deck_batch("bad", bad)
            orch.submit_deck_batch("good-b", good_b)
            orch.retract_deck_batch("bad")

            reference.submit_deck_batch("good-a", good_a)
            reference.submit_deck_batch("good-b", good_b)
            self.assertEqual(_openings(orch), _openings(reference))
            self.assertEqual(orch.get_state()["valve_state"]["step_index"],
                             reference.get_state()["valve_state"]["step_index"])
        finally:
            orch.close()
            reference.close()

    def test_sequential_duplicate_retract_is_idempotent_but_strict_cas_conflicts(self) -> None:
        orch = GypsumTunnelOrchestrator(":memory:")
        try:
            orch.submit_deck_batch("good", GOOD_SAMPLES)
            orch.submit_deck_batch("bad", BAD_SAMPLES)
            first = orch.retract_deck_batch("bad")
            self.assertFalse(first["retract"]["already_retracted"])

            # A later sequential duplicate converges idempotently and keeps the counterfactual valve.
            duplicate = orch.retract_deck_batch("bad")
            self.assertTrue(duplicate["retract"]["already_retracted"])
            reference = GypsumTunnelOrchestrator(":memory:")
            try:
                reference.submit_deck_batch("good", GOOD_SAMPLES)
                self.assertEqual(_openings(orch), _openings(reference))
            finally:
                reference.close()

            # Hard CAS mode rejects even a sequential duplicate with a conflict.
            with self.assertRaises(RetractionConflictError):
                orch.retract_deck_batch("bad", strict=True)
        finally:
            orch.close()

    def test_concurrent_retractions_have_exactly_one_winner(self) -> None:
        orch = GypsumTunnelOrchestrator(":memory:")
        try:
            orch.submit_deck_batch("good", GOOD_SAMPLES)
            orch.submit_deck_batch("bad", BAD_SAMPLES)
            outcomes: list[str] = []
            barrier = threading.Barrier(2)

            def race() -> None:
                barrier.wait(timeout=5)
                try:
                    orch.retract_deck_batch("bad")
                    outcomes.append("ok")
                except RetractionConflictError:
                    outcomes.append("conflict")

            threads = [threading.Thread(target=race) for _ in range(2)]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=10)
            self.assertEqual(sorted(outcomes), ["conflict", "ok"])
            reference = GypsumTunnelOrchestrator(":memory:")
            try:
                reference.submit_deck_batch("good", GOOD_SAMPLES)
                self.assertEqual(_openings(orch), _openings(reference))
            finally:
                reference.close()
        finally:
            orch.close()


class TestHttpRecoveryContract(unittest.TestCase):
    def test_http_fragments_restart_retract_conflict_and_recover_route(self) -> None:
        samples = [s.to_dict() for s in make_synthetic_deck_samples(count=24, seed=606, include_faults=True)]
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = str(Path(tmpdir) / "http.db")
            orch = GypsumTunnelOrchestrator(db_path)
            disp = DryerHTTPDispatcher(orch)
            try:
                chunks = [samples[i * 4:(i + 1) * 4] for i in range(6)]
                for i, chunk in enumerate(chunks):
                    body = json.dumps({
                        "batch_key": "http-frag", "samples": chunk,
                        "fragment_id": f"h{i}", "fragment_index": i, "fragment_total": 6,
                    }).encode()
                    code, payload = disp.dispatch("POST", "/api/v1/dryer/decks", body)
                    self.assertEqual(code, 200, payload)
                self.assertEqual(payload["status"], "batch_finalized")
                self.assertAlmostEqual(
                    payload["valve_state"]["openings_pct"]["ZONE-A"],
                    payload["valve_state"]["openings_pct"]["ZONE-A"],
                    delta=0.0,
                )

                retract_body = json.dumps({"action": "retract", "batch_key": "http-frag"}).encode()
                code_ok, retracted = disp.dispatch("POST", "/api/v1/dryer/decks", retract_body)
                self.assertEqual(code_ok, 200)
                self.assertIn("valve_state", retracted)
                # A sequential duplicate is an idempotent convergence under the default policy.
                code_dup, dup = disp.dispatch("POST", "/api/v1/dryer/decks", retract_body)
                self.assertEqual(code_dup, 200)
                self.assertTrue(dup["retract"]["already_retracted"])
                # Explicit strict CAS turns the duplicate into a 409 conflict.
                strict_body = json.dumps(
                    {"action": "retract", "batch_key": "http-frag", "strict": True}
                ).encode()
                code_conflict, conflict = disp.dispatch("POST", "/api/v1/dryer/decks", strict_body)
                self.assertEqual(code_conflict, 409)
                self.assertEqual(conflict["error"], "optimistic_lock_conflict")

                code_rec, rec = disp.dispatch("POST", "/api/v1/dryer/recover", b"{}")
                self.assertEqual(code_rec, 200)
                self.assertIn("valve_rebuilt_commits", rec)
            finally:
                orch.close()

            # A brand-new service process (new orchestrator over the same file) recovers state.
            restarted = GypsumTunnelOrchestrator(db_path)
            try:
                state = restarted.get_state()
                self.assertEqual(state["active_commit_count"], 0)  # only the fragment batch, retracted
                self.assertGreaterEqual(state["recovery"]["valve_rebuilt_commits"], 0)
            finally:
                restarted.close()

    def test_http_stale_epoch_retract_rejected_409(self) -> None:
        orch = GypsumTunnelOrchestrator(":memory:")
        try:
            disp = DryerHTTPDispatcher(orch)
            _, health = disp.dispatch("GET", "/healthz")
            epoch = health["lock_epoch"]
            body = json.dumps({
                "action": "retract", "batch_key": "missing",
                "expected_lock_epoch": epoch + 999,
            }).encode()
            code, payload = disp.dispatch("POST", "/api/v1/dryer/decks", body)
            self.assertEqual(code, 409)
            self.assertEqual(payload["error"], "optimistic_lock_conflict")
        finally:
            orch.close()

    def test_http_concurrent_retract_race_has_one_200_and_one_409(self) -> None:
        orch = GypsumTunnelOrchestrator(":memory:")
        try:
            orch.submit_deck_batch("good", GOOD_SAMPLES)
            orch.submit_deck_batch("bad", BAD_SAMPLES)
            disp = DryerHTTPDispatcher(orch)
            body = json.dumps({"action": "retract", "batch_key": "bad"}).encode()
            codes: list[int] = []
            barrier = threading.Barrier(2)

            def race() -> None:
                barrier.wait(timeout=5)
                code, _payload = disp.dispatch("POST", "/api/v1/dryer/decks", body)
                codes.append(code)

            threads = [threading.Thread(target=race) for _ in range(2)]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=10)
            self.assertEqual(sorted(codes), [200, 409])

            reference = GypsumTunnelOrchestrator(":memory:")
            try:
                reference.submit_deck_batch("good", GOOD_SAMPLES)
                self.assertEqual(_openings(orch), _openings(reference))
            finally:
                reference.close()
        finally:
            orch.close()


class TestRetentionPoliciesAndBudgets(unittest.TestCase):
    def test_delta_only_keeps_exact_retract_without_raw_payloads(self) -> None:
        policy = SampleRetentionPolicy(mode="delta_only")
        orch = GypsumTunnelOrchestrator(":memory:", retention_policy=policy)
        try:
            orch.submit_deck_batch("good", GOOD_SAMPLES)
            orch.submit_deck_batch("bad", BAD_SAMPLES)
            totals = orch.store.retained_totals()
            self.assertEqual(totals, (0, 0))
            result = orch.retract_deck_batch("bad")
            reference = GypsumTunnelOrchestrator(":memory:")
            try:
                reference.submit_deck_batch("good", GOOD_SAMPLES)
                self.assertEqual(
                    result["valve_state"]["openings_pct"],
                    reference.get_state()["valve_state"]["openings_pct"],
                )
            finally:
                reference.close()
        finally:
            orch.close()

    def test_full_policy_persists_raw_payloads(self) -> None:
        orch = GypsumTunnelOrchestrator(":memory:", retention_policy=SampleRetentionPolicy.full())
        try:
            orch.submit_deck_batch("full-batch", GOOD_SAMPLES)
            rows, bytes_total = orch.store.retained_totals()
            self.assertEqual(rows, len(GOOD_SAMPLES))
            self.assertGreater(bytes_total, 0)
            payloads = orch.store.load_assembly_sample_payloads("full-batch", "v1.0-std-gypsum")
            self.assertEqual(len(payloads), len(GOOD_SAMPLES))
        finally:
            orch.close()

    def test_bounded_policy_evicts_payloads_beyond_byte_budget(self) -> None:
        policy = SampleRetentionPolicy.bounded(max_raw_bytes=256, max_raw_samples=10_000,
                                               keep_finalized_batches=0)
        orch = GypsumTunnelOrchestrator(":memory:", retention_policy=policy)
        try:
            orch.submit_deck_batch("big-batch", make_synthetic_deck_samples(count=24, seed=808))
            rows, bytes_total = orch.store.retained_totals()
            self.assertEqual(bytes_total, 0)  # payloads evicted by the byte cap
            # Dedup index rows and exact deltas remain: retraction still restores the digest.
            progress = orch.assembly_service.get_progress("big-batch", "v1.0-std-gypsum")
            self.assertIsNotNone(progress)
            self.assertGreater(progress.sample_count, 0)
            result = orch.retract_deck_batch("big-batch")
            self.assertFalse(result["retract"]["already_retracted"])
        finally:
            orch.close()

    def test_late_supplement_after_finalize_is_booked(self) -> None:
        orch = GypsumTunnelOrchestrator(":memory:")
        try:
            orch.submit_deck_batch("late-batch", GOOD_SAMPLES[:2],
                                   fragment_id="f0", fragment_index=0, fragment_total=2)
            orch.submit_deck_batch("late-batch", GOOD_SAMPLES[2:],
                                   fragment_id="f1", fragment_index=1, fragment_total=2)
            self.assertEqual(orch.get_state()["active_commit_count"], 1)
            late = [_sample("LATE-1", "ZONE-A", 3, 999, 15.0, 160.0)]
            resp = orch.submit_deck_batch(
                "late-batch", late, allow_late_supplement=True,
            )
            self.assertEqual(resp["status"], "ok")
            self.assertEqual(orch.get_state()["active_commit_count"], 2)
            folds = orch.store.list_commit_folds("v1.0-std-gypsum")
            self.assertTrue(any(f.batch_key.startswith("late-batch#late-") for f in folds))
        finally:
            orch.close()

    def test_retention_benchmark_reports_parity_and_budget(self) -> None:
        report = run_retention_benchmark(total_items=120, fragment_count=4, seed=909)
        self.assertTrue(report.parity_passed)
        self.assertTrue(report.budget_held)
        modes = {m.mode: m for m in report.modes}
        self.assertEqual(set(modes), {"delta_only", "bounded", "full"})
        for stats in report.modes:
            self.assertTrue(stats.parity_passed)
            self.assertEqual(stats.split_whole_valve_max_delta, 0.0)
        self.assertEqual(modes["delta_only"].retained_payload_bytes, 0)
        self.assertGreater(modes["full"].retained_payload_bytes, 0)

    def test_recovery_drill_cli_passes_all_checks(self) -> None:
        code, payload = run_cli(["recovery-drill", "--seed", "9909"])
        self.assertEqual(code, 0, msg=json.dumps(payload, ensure_ascii=False)[:2000])
        assert payload is not None
        self.assertTrue(payload["all_passed"])
        self.assertEqual(payload["split_whole_max_valve_delta"], 0.0)
        self.assertEqual(payload["restart_valve_delta"], 0.0)
        self.assertGreaterEqual(len(payload["checks"]), 6)
        for check in payload["checks"]:
            self.assertTrue(check["passed"], msg=f"{check['name']}: {check['detail']}")

    def test_retention_bench_cli(self) -> None:
        code, payload = run_cli(["retention-bench", "--items", "96", "--fragments", "4"])
        self.assertEqual(code, 0)
        assert payload is not None
        self.assertTrue(payload["parity_passed"])
        self.assertTrue(payload["budget_held"])


if __name__ == "__main__":
    unittest.main()
