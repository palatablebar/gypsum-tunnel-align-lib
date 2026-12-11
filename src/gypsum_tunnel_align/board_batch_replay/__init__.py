"""Five-mode batch parity verifier, fault-replay harness, and O(N) memory benchmark."""

from gypsum_tunnel_align.board_batch_replay.api import (
    BoardBatchReplayVerifier,
    run_fault_replay,
    run_scaling_benchmark,
    verify_five_mode_parity,
)
from gypsum_tunnel_align.board_batch_replay.types import (
    BenchmarkResult,
    FaultCheckOutcome,
    FaultReplayReport,
    FiveModeParityReport,
)

__all__ = [
    "BenchmarkResult",
    "BoardBatchReplayVerifier",
    "FaultCheckOutcome",
    "FaultReplayReport",
    "FiveModeParityReport",
    "run_fault_replay",
    "run_scaling_benchmark",
    "verify_five_mode_parity",
]
