"""Multi-deck fiber-gypsum board moisture ingestion, masking, and watermark gating."""

from gypsum_tunnel_align.deck_board_ingest.api import (
    DeckBoardIngestor,
    make_synthetic_deck_samples,
    normalize_board_batch,
    sample_from_dict,
)
from gypsum_tunnel_align.deck_board_ingest.types import (
    BoardMoistureSample,
    IngestPolicy,
    IngestReport,
    IngestValidationError,
    MaskedBoardRecord,
    MaskReason,
)

__all__ = [
    "BoardMoistureSample",
    "DeckBoardIngestor",
    "IngestPolicy",
    "IngestReport",
    "IngestValidationError",
    "MaskReason",
    "MaskedBoardRecord",
    "make_synthetic_deck_samples",
    "normalize_board_batch",
    "sample_from_dict",
]
