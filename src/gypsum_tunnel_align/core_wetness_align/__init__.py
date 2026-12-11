"""High-baseline dry-basis moisture and exhaust temperature centering and scaling."""

from gypsum_tunnel_align.core_wetness_align.api import (
    CoreWetnessAligner,
    align_wetness_batch,
    compute_shifted_moments,
)
from gypsum_tunnel_align.core_wetness_align.types import (
    AlignedBoardSample,
    AlignMetrics,
    WetnessAlignResult,
    ZoneScaleProfile,
)

__all__ = [
    "AlignMetrics",
    "AlignedBoardSample",
    "CoreWetnessAligner",
    "WetnessAlignResult",
    "ZoneScaleProfile",
    "align_wetness_batch",
    "compute_shifted_moments",
]
