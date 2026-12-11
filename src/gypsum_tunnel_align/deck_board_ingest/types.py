"""Public data contracts for multi-deck gypsum board telemetry ingestion."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from enum import Enum
from typing import Any


class MaskReason(str, Enum):
    """Reason code describing whether a deck sample contributes to numeric state."""

    ACTIVE = "active"
    EMPTY_SLOT = "empty_slot"
    BROKEN_BOARD = "broken_board"
    MISSING_SENTINEL = "missing_sentinel"
    NON_FINITE = "non_finite"
    INACTIVE_FLAG = "inactive_flag"


class IngestValidationError(ValueError):
    """Raised when a board telemetry payload violates structural invariants."""


@dataclass(frozen=True, slots=True)
class BoardMoistureSample:
    """Raw moisture and exhaust-air sample emitted by a drying tunnel deck."""

    sample_id: str
    zone_id: str
    deck_level: int
    event_ts: int
    dry_basis_wetness: float | None
    exhaust_temp_c: float | None
    steam_pressure_kpa: float = 420.0
    slot_active: bool = True
    board_broken: bool = False
    slot_mask: int = 1
    shard_id: str = "shard-0"
    batch_key: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class IngestPolicy:
    """Causal watermark and sentinel masking policy for deck batch ingestion."""

    watermark_ts: int | None = None
    missing_sentinels: tuple[float, ...] = (-999.0, -9999.0)
    min_deck_level: int = 1
    max_deck_level: int = 12
    deduplicate: bool = True
    reject_future_events: bool = True


@dataclass(frozen=True, slots=True)
class MaskedBoardRecord:
    """Canonicalized, mask-tagged record ready for downstream alignment."""

    sample_id: str
    zone_id: str
    deck_level: int
    event_ts: int
    dry_basis_wetness: float
    exhaust_temp_c: float
    steam_pressure_kpa: float
    weight: float
    is_active: bool
    mask_reason: MaskReason
    shard_id: str

    def tier_key(self) -> tuple[str, int]:
        return (self.zone_id, self.deck_level)

    def to_dict(self) -> dict[str, Any]:
        out = asdict(self)
        out["mask_reason"] = self.mask_reason.value
        return out


@dataclass(frozen=True, slots=True)
class IngestReport:
    """Deterministic output of ingesting a raw board moisture batch."""

    records: tuple[MaskedBoardRecord, ...]
    active_count: int
    masked_count: int
    quarantined_future_ids: tuple[str, ...]
    duplicate_ids: tuple[str, ...]
    watermark_ts: int | None
    digest: str

    def active_records(self) -> tuple[MaskedBoardRecord, ...]:
        return tuple(rec for rec in self.records if rec.is_active)

    def to_dict(self) -> dict[str, Any]:
        return {
            "total_records": len(self.records),
            "active_count": self.active_count,
            "masked_count": self.masked_count,
            "quarantined_future_count": len(self.quarantined_future_ids),
            "quarantined_future_ids": list(self.quarantined_future_ids),
            "duplicate_count": len(self.duplicate_ids),
            "watermark_ts": self.watermark_ts,
            "digest": self.digest,
        }
