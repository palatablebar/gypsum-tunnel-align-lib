"""Ingestion service for causal watermark gating, masking, and canonical ordering."""

from __future__ import annotations

import hashlib
import json
import math
import random
from typing import Any, Iterable

from gypsum_tunnel_align.deck_board_ingest.types import (
    BoardMoistureSample,
    IngestPolicy,
    IngestReport,
    IngestValidationError,
    MaskedBoardRecord,
    MaskReason,
)

_DEFAULT_ZONES: tuple[str, ...] = ("ZONE-A", "ZONE-B", "ZONE-C", "ZONE-D")


def _is_sentinel(value: float, sentinels: tuple[float, ...]) -> bool:
    return any(math.isclose(value, m, rel_tol=0.0, abs_tol=1e-9) for m in sentinels)


def _canonical_sort_key(s: BoardMoistureSample) -> tuple[str, int, int, str, str]:
    return (s.zone_id, s.deck_level, s.event_ts, s.sample_id, s.shard_id)


def sample_from_dict(payload: dict[str, Any]) -> BoardMoistureSample:
    """Parse a JSON-compatible dictionary into a typed BoardMoistureSample."""
    if not isinstance(payload, dict):
        raise IngestValidationError("Board sample payload must be a JSON object")
    for field_name in ("sample_id", "zone_id", "deck_level", "event_ts"):
        if field_name not in payload:
            raise IngestValidationError(f"Missing required field: {field_name}")
    w_raw, t_raw = payload.get("dry_basis_wetness"), payload.get("exhaust_temp_c")
    return BoardMoistureSample(
        sample_id=str(payload["sample_id"]).strip(),
        zone_id=str(payload["zone_id"]).strip(),
        deck_level=int(payload["deck_level"]),
        event_ts=int(payload["event_ts"]),
        dry_basis_wetness=None if w_raw is None else float(w_raw),
        exhaust_temp_c=None if t_raw is None else float(t_raw),
        steam_pressure_kpa=float(payload.get("steam_pressure_kpa", 420.0)),
        slot_active=bool(payload.get("slot_active", True)),
        board_broken=bool(payload.get("board_broken", False)),
        slot_mask=int(payload.get("slot_mask", 1)),
        shard_id=str(payload.get("shard_id", "shard-0")).strip() or "shard-0",
        batch_key=str(payload.get("batch_key", "")).strip(),
    )


class DeckBoardIngestor:
    """Validates, fences, masks, and canonically orders gypsum board batches."""

    def __init__(self, default_policy: IngestPolicy | None = None) -> None:
        self._default_policy = default_policy or IngestPolicy()

    def _validate_structure(self, sample: BoardMoistureSample, policy: IngestPolicy) -> None:
        if not sample.sample_id.strip():
            raise IngestValidationError("sample_id must be a non-empty string")
        if not sample.zone_id.strip():
            raise IngestValidationError("zone_id must be a non-empty string")
        if not (policy.min_deck_level <= sample.deck_level <= policy.max_deck_level):
            raise IngestValidationError(
                f"deck_level {sample.deck_level} out of bounds [{policy.min_deck_level}, {policy.max_deck_level}]"
            )
        if sample.event_ts < 0:
            raise IngestValidationError(f"event_ts must be non-negative: {sample.event_ts}")

    def _classify_mask(
        self, sample: BoardMoistureSample, policy: IngestPolicy
    ) -> tuple[bool, MaskReason, float, float, float]:
        if sample.slot_mask == 0:
            return (False, MaskReason.EMPTY_SLOT, 0.0, 0.0, 0.0)
        if not sample.slot_active:
            return (False, MaskReason.INACTIVE_FLAG, 0.0, 0.0, 0.0)
        if sample.board_broken:
            return (False, MaskReason.BROKEN_BOARD, 0.0, 0.0, 0.0)
        if sample.dry_basis_wetness is None or sample.exhaust_temp_c is None:
            return (False, MaskReason.MISSING_SENTINEL, 0.0, 0.0, 0.0)
        wet, temp, pres = float(sample.dry_basis_wetness), float(sample.exhaust_temp_c), float(sample.steam_pressure_kpa)
        if not (math.isfinite(wet) and math.isfinite(temp) and math.isfinite(pres)):
            return (False, MaskReason.NON_FINITE, 0.0, 0.0, 0.0)
        if _is_sentinel(wet, policy.missing_sentinels) or _is_sentinel(temp, policy.missing_sentinels):
            return (False, MaskReason.MISSING_SENTINEL, 0.0, 0.0, 0.0)
        return (True, MaskReason.ACTIVE, wet, temp, pres)

    def _compute_digest(
        self, records: tuple[MaskedBoardRecord, ...], quarantined_ids: tuple[str, ...], watermark_ts: int | None
    ) -> str:
        payload = {
            "watermark_ts": watermark_ts,
            "quarantined": list(quarantined_ids),
            "records": [
                (r.sample_id, r.zone_id, r.deck_level, r.event_ts, r.is_active, r.mask_reason.value,
                 round(r.dry_basis_wetness, 9), round(r.exhaust_temp_c, 9))
                for r in records
            ],
        }
        return hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()[:16]

    def ingest(self, samples: Iterable[BoardMoistureSample], policy: IngestPolicy | None = None) -> IngestReport:
        active_policy = policy or self._default_policy
        raw_list = list(samples)
        for sample in raw_list:
            self._validate_structure(sample, active_policy)

        seen_ids: set[str] = set()
        duplicate_ids: list[str] = []
        quarantined_ids: list[str] = []
        records: list[MaskedBoardRecord] = []
        active_count = 0
        masked_count = 0

        for sample in sorted(raw_list, key=_canonical_sort_key):
            if (
                active_policy.watermark_ts is not None
                and active_policy.reject_future_events
                and sample.event_ts > active_policy.watermark_ts
            ):
                quarantined_ids.append(sample.sample_id)
                continue
            if active_policy.deduplicate and sample.sample_id in seen_ids:
                duplicate_ids.append(sample.sample_id)
                continue
            seen_ids.add(sample.sample_id)

            is_active, reason, wet, temp, pres = self._classify_mask(sample, active_policy)
            active_count += 1 if is_active else 0
            masked_count += 0 if is_active else 1
            records.append(
                MaskedBoardRecord(
                    sample.sample_id, sample.zone_id, sample.deck_level, sample.event_ts,
                    wet, temp, pres, 1.0 if is_active else 0.0, is_active, reason, sample.shard_id,
                )
            )

        rec_tuple = tuple(records)
        q_tuple, d_tuple = tuple(sorted(quarantined_ids)), tuple(sorted(duplicate_ids))
        digest = self._compute_digest(rec_tuple, q_tuple, active_policy.watermark_ts)
        return IngestReport(rec_tuple, active_count, masked_count, q_tuple, d_tuple, active_policy.watermark_ts, digest)


def normalize_board_batch(samples: Iterable[BoardMoistureSample], policy: IngestPolicy | None = None) -> IngestReport:
    """Functional shortcut to ingest and canonically mask a batch of board samples."""
    return DeckBoardIngestor(policy).ingest(samples)


def make_synthetic_deck_samples(
    count: int = 48, seed: int = 9909, include_faults: bool = True,
    base_ts: int = 1_700_000_000, wetness_offset: float = 0.0,
) -> list[BoardMoistureSample]:
    """Generate deterministic multi-deck steam drying tunnel moisture samples."""
    rng = random.Random(seed)
    zone_temp = {"ZONE-A": 148.0, "ZONE-B": 156.0, "ZONE-C": 164.0, "ZONE-D": 172.0}
    zone_wet = {"ZONE-A": 18.4, "ZONE-B": 14.2, "ZONE-C": 11.6, "ZONE-D": 9.8}
    samples: list[BoardMoistureSample] = []

    for idx in range(count):
        zone = _DEFAULT_ZONES[idx % len(_DEFAULT_ZONES)]
        deck = (idx // len(_DEFAULT_ZONES)) % 4 + 1
        event_ts = base_ts + idx * 5
        wetness = round(wetness_offset + zone_wet[zone] + rng.uniform(-0.85, 0.85), 6)
        temp_c = round(zone_temp[zone] + rng.uniform(-3.5, 3.5), 6)
        pressure = round(410.0 + rng.uniform(-12.0, 18.0), 3)
        board_broken, slot_mask = False, 1
        if include_faults and count >= 12:
            if idx == count - 4:
                slot_mask, wetness = 0, 9999.0
            elif idx == count - 3:
                board_broken, wetness = True, -500.0
            elif idx == count - 2:
                wetness = -999.0
            elif idx == count - 1:
                event_ts = base_ts + count * 5 + 3600
        samples.append(
            BoardMoistureSample(
                f"BRD-{seed}-{idx:05d}", zone, deck, event_ts, wetness, temp_c,
                pressure, True, board_broken, slot_mask, f"shard-{idx % 3}", f"batch-{seed}",
            )
        )
    return samples
