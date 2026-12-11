"""Integration tests for CLI subcommands and HTTP API endpoints."""

from __future__ import annotations

import json
import threading
import unittest
from urllib.request import urlopen

from gypsum_tunnel_align.cli import run_cli
from gypsum_tunnel_align.deck_board_ingest import make_synthetic_deck_samples
from gypsum_tunnel_align.dryer_ckpt_store import DEFAULT_RULE_V1, DEFAULT_RULE_V2
from gypsum_tunnel_align.http_api import DryerHTTPDispatcher, make_http_server
from gypsum_tunnel_align.orchestrator import GypsumTunnelOrchestrator


class TestCliAndHttpApi(unittest.TestCase):
    """Verify CLI demo/bench/fault-replay and HTTP routes, state, reconcile, rollback, and 404."""

    def test_cli_demo_returns_structured_diagnostic_summary(self) -> None:
        code, payload = run_cli(["demo", "--seed", "9909"])
        self.assertEqual(code, 0)
        assert payload is not None
        self.assertEqual(payload["status"], "ok")
        self.assertEqual(payload["active_rule_version"], DEFAULT_RULE_V1.rule_version)
        self.assertEqual(payload["batch_parity_max_delta"], 0.0)
        self.assertTrue(payload["five_mode_parity_passed"])
        self.assertGreaterEqual(payload["quarantined_count"], 1)
        self.assertIn("ZONE-D", payload["isolated_zones"])

    def test_cli_bench_and_fault_replay_and_fuzz_alias(self) -> None:
        code_b, bench_payload = run_cli(["bench", "--items", "120", "--batches", "4"])
        self.assertEqual(code_b, 0)
        assert bench_payload is not None
        self.assertEqual(bench_payload["total_items"], 120)
        self.assertGreater(bench_payload["items_per_sec"], 0.0)

        code_f, fault_payload = run_cli(["fault-replay", "--seed", "9909"])
        self.assertEqual(code_f, 0)
        assert fault_payload is not None
        self.assertTrue(fault_payload["all_passed"])

        code_z, fuzz_payload = run_cli(["fuzz", "--seed", "9909"])
        self.assertEqual(code_z, 0)
        assert fuzz_payload is not None
        self.assertTrue(fuzz_payload["all_passed"])

    def test_http_healthz_routes_and_404(self) -> None:
        orch = GypsumTunnelOrchestrator(":memory:")
        try:
            disp = DryerHTTPDispatcher(orch)
            c_h, p_h = disp.dispatch("GET", "/healthz")
            self.assertEqual(c_h, 200)
            self.assertEqual(p_h["status"], "ok")

            c_r, p_r = disp.dispatch("GET", "/routes")
            self.assertEqual(c_r, 200)
            paths = {r["path"] for r in p_r["routes"]}
            self.assertIn("/api/v1/dryer/decks", paths)
            self.assertIn("/api/v1/dryer/state", paths)
            self.assertIn("/api/v1/dryer/reconcile", paths)
            self.assertIn("/api/v1/dryer/rollback", paths)

            c_404, p_404 = disp.dispatch("GET", "/api/v1/dryer/unknown-route")
            self.assertEqual(c_404, 404)
            self.assertEqual(p_404["error"], "not_found")
        finally:
            orch.close()

    def test_http_submit_state_reconcile_and_retract_lifecycle(self) -> None:
        orch = GypsumTunnelOrchestrator(":memory:")
        try:
            disp = DryerHTTPDispatcher(orch)
            samples = [s.to_dict() for s in make_synthetic_deck_samples(count=16, seed=42)]
            body_a = json.dumps(
                {
                    "batch_key": "http-b1",
                    "watermark_ts": 1_700_000_080,
                    "samples": samples[:8],
                }
            ).encode("utf-8")
            c1, p1 = disp.dispatch("POST", "/api/v1/dryer/decks", body_a)
            self.assertEqual(c1, 200)
            digest_after_a = p1["checkpoint_digest"]

            body_b = json.dumps(
                {
                    "batch_key": "http-b2",
                    "watermark_ts": 1_700_000_080,
                    "samples": samples[8:],
                }
            ).encode("utf-8")
            c2, _ = disp.dispatch("POST", "/api/v1/dryer/decks", body_b)
            self.assertEqual(c2, 200)

            c_st, p_st = disp.dispatch("GET", "/api/v1/dryer/state")
            self.assertEqual(c_st, 200)
            self.assertEqual(p_st["active_commit_count"], 2)

            c_rec, p_rec = disp.dispatch("GET", "/api/v1/dryer/reconcile")
            self.assertEqual(c_rec, 200)
            self.assertTrue(p_rec["counts_reconciled"])
            self.assertTrue(p_rec["parity_probe"]["passed"])

            retract_body = json.dumps({"action": "retract", "batch_key": "http-b2"}).encode("utf-8")
            c_ret, p_ret = disp.dispatch("POST", "/api/v1/dryer/decks", retract_body)
            self.assertEqual(c_ret, 200)
            self.assertEqual(p_ret["checkpoint_digest"], digest_after_a)
        finally:
            orch.close()

    def test_http_rollback_and_optimistic_lock_conflict(self) -> None:
        orch = GypsumTunnelOrchestrator(":memory:")
        try:
            disp = DryerHTTPDispatcher(orch)
            _, health = disp.dispatch("GET", "/healthz")
            initial_epoch = health["lock_epoch"]

            rb_ok = json.dumps(
                {
                    "target_version": DEFAULT_RULE_V2.rule_version,
                    "expected_lock_epoch": initial_epoch,
                }
            ).encode("utf-8")
            c_ok, p_ok = disp.dispatch("POST", "/api/v1/dryer/rollback", rb_ok)
            self.assertEqual(c_ok, 200)
            self.assertEqual(p_ok["active_rule"]["rule_version"], DEFAULT_RULE_V2.rule_version)

            rb_stale = json.dumps(
                {
                    "target_version": DEFAULT_RULE_V1.rule_version,
                    "expected_lock_epoch": initial_epoch,
                }
            ).encode("utf-8")
            c_conflict, p_conflict = disp.dispatch("POST", "/api/v1/dryer/rollback", rb_stale)
            self.assertEqual(c_conflict, 409)
            self.assertEqual(p_conflict["error"], "optimistic_lock_conflict")
        finally:
            orch.close()

    def test_http_invalid_payload_returns_400(self) -> None:
        orch = GypsumTunnelOrchestrator(":memory:")
        try:
            disp = DryerHTTPDispatcher(orch)
            code, payload = disp.dispatch("POST", "/api/v1/dryer/decks", b"{not-json")
            self.assertEqual(code, 400)
            self.assertEqual(payload["error"], "bad_request")
        finally:
            orch.close()

    def test_ephemeral_localhost_http_server_smoke(self) -> None:
        orch = GypsumTunnelOrchestrator(":memory:")
        server = make_http_server("127.0.0.1", 0, orch)
        port = server.server_address[1]
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        thread.start()
        try:
            with urlopen(f"http://127.0.0.1:{port}/healthz", timeout=2.0) as resp:
                self.assertEqual(resp.status, 200)
                body = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(body["status"], "ok")
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2.0)
            orch.close()


if __name__ == "__main__":
    unittest.main()
