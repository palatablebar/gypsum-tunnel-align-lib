"""Command-line interface for gypsum_tunnel_align demo, benchmark, fault-replay, and server."""

from __future__ import annotations

import argparse
import json
import sys
from typing import Sequence

from gypsum_tunnel_align.batch_assembly.api import run_recovery_drill, run_retention_benchmark
from gypsum_tunnel_align.board_batch_replay.api import (
    run_fault_replay,
    run_scaling_benchmark,
)
from gypsum_tunnel_align.http_api import make_http_server
from gypsum_tunnel_align.orchestrator import GypsumTunnelOrchestrator


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="gypsum_tunnel_align",
        description="Multi-deck fiber-gypsum steam drying tunnel batch-invariant aggregator",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    demo_p = sub.add_parser("demo", help="Run end-to-end synthetic tunnel demo")
    demo_p.add_argument("--seed", type=int, default=9909, help="Deterministic RNG seed")
    demo_p.add_argument("--db", type=str, default=":memory:", help="SQLite checkpoint path")

    bench_p = sub.add_parser("bench", help="Run streaming O(N) throughput and memory benchmark")
    bench_p.add_argument("--items", type=int, default=800, help="Total board samples to stream")
    bench_p.add_argument("--batches", type=int, default=8, help="Number of streaming batches")
    bench_p.add_argument("--seed", type=int, default=9909, help="Deterministic RNG seed")

    fault_p = sub.add_parser(
        "fault-replay",
        aliases=["fuzz"],
        help="Verify five-mode batch parity, watermark gating, locking, retraction, and rollback",
    )
    fault_p.add_argument("--seed", type=int, default=9909, help="Deterministic RNG seed")

    drill_p = sub.add_parser(
        "recovery-drill",
        aliases=["recovery"],
        help="Exercise restart recovery, shuffled-fragment valve parity, late fragments, and concurrent retract conflict",
    )
    drill_p.add_argument("--seed", type=int, default=9909, help="Deterministic RNG seed")

    retention_p = sub.add_parser(
        "retention-bench",
        help="Benchmark delta_only/bounded/full sample retention against latency, memory, and valve parity budgets",
    )
    retention_p.add_argument("--items", type=int, default=1200, help="Total board samples")
    retention_p.add_argument("--fragments", type=int, default=8, help="Fragment count per logical batch")
    retention_p.add_argument("--seed", type=int, default=9909, help="Deterministic RNG seed")

    serve_p = sub.add_parser("serve", help="Start pure-stdlib HTTP alignment API server")
    serve_p.add_argument("--host", type=str, default="0.0.0.0", help="Bind host")
    serve_p.add_argument("--port", type=int, default=8000, help="Bind port")
    serve_p.add_argument("--db", type=str, default=":memory:", help="SQLite WAL path")

    return parser


def run_cli(argv: Sequence[str] | None = None) -> tuple[int, dict[str, object] | None]:
    """Parse arguments and execute the requested subcommand, returning (exit_code, payload)."""
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)

    if args.command == "demo":
        orch = GypsumTunnelOrchestrator(db_path=args.db)
        try:
            payload = orch.run_demo(seed=args.seed)
            return (0, payload)
        finally:
            orch.close()

    if args.command == "bench":
        res = run_scaling_benchmark(
            total_items=args.items,
            batch_count=args.batches,
            seed=args.seed,
        )
        return (0, res.to_dict())

    if args.command in ("fault-replay", "fuzz"):
        rep = run_fault_replay(seed=args.seed)
        return (0 if rep.all_passed else 1, rep.to_dict())

    if args.command in ("recovery-drill", "recovery"):
        drill = run_recovery_drill(seed=args.seed)
        return (0 if drill.all_passed else 1, drill.to_dict())

    if args.command == "retention-bench":
        report = run_retention_benchmark(
            total_items=args.items, fragment_count=args.fragments, seed=args.seed
        )
        return (0, report.to_dict())

    if args.command == "serve":
        orch = GypsumTunnelOrchestrator(db_path=args.db)
        server = make_http_server(args.host, args.port, orch)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            server.server_close()
            orch.close()
        return (0, None)

    return (2, {"error": f"Unknown command: {args.command}"})


def main(argv: Sequence[str] | None = None) -> int:
    code, payload = run_cli(argv)
    if payload is not None:
        print(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True))
    return code


if __name__ == "__main__":
    sys.exit(main())
