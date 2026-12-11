"""Fixed-point integer-scaled multi-deck tunnel tier aggregation and retraction."""

from gypsum_tunnel_align.tunnel_tier_reduce.api import (
    MICRO_SCALE,
    TunnelTierReducer,
    accumulator_from_checkpoint,
    accumulator_from_delta,
    accumulator_to_delta,
    merge_tier_maps,
    reduce_records_to_tiers,
    retract_tier_maps,
    snapshot_from_deltas,
)
from gypsum_tunnel_align.tunnel_tier_reduce.types import (
    TierAccumulator,
    TierMismatchError,
    TierReductionSnapshot,
    TierSummary,
)

__all__ = [
    "MICRO_SCALE",
    "TierAccumulator",
    "TierMismatchError",
    "TierReductionSnapshot",
    "TierSummary",
    "TunnelTierReducer",
    "accumulator_from_checkpoint",
    "accumulator_from_delta",
    "accumulator_to_delta",
    "merge_tier_maps",
    "reduce_records_to_tiers",
    "retract_tier_maps",
    "snapshot_from_deltas",
]
