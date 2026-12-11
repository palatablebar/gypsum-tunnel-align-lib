"""Durable out-of-order batch reassembly, boot recovery, and retention-budget services.

The assembly service is the single owner of *logical batch* progress across fragment
deliveries and process restarts. It never touches the live steam controller: the
orchestrator folds the finalized canonical snapshot exactly once, so a batch delivered
as shuffled fragments, retransmitted pieces, or one whole request produces the same
integer ledger delta and the same valve step.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
import json
import math
from pathlib import Path
import random
import tempfile
import threading
import time
import tracemalloc
from typing import Any, Sequence

from gypsum_tunnel_align.batch_assembly.types import (
    AssemblyProgress,
    BatchAssemblyError,
    BatchStateConflictError,
    FragmentAck,
    RecoveryCheck,
    RecoveryDrillReport,
    RecoveryStats,
    RetentionBenchmarkReport,
    RetentionModeStats,
    SampleRetentionPolicy,
    RETENTION_BOUNDED,
    RETENTION_DELTA_ONLY,
    RETENTION_FULL,
)
from gypsum_tunnel_align.deck_board_ingest.api import DeckBoardIngestor, make_synthetic_deck_samples
from gypsum_tunnel_align.deck_board_ingest.types import BoardMoistureSample, IngestPolicy
from gypsum_tunnel_align.dryer_ckpt_store.api import DryerCheckpointStore, _utc_now
from gypsum_tunnel_align.dryer_ckpt_store.types import (
    AssemblyRow,
    CommitOutcome,
    DryerRuleVersion,
    TierDeltaPayload,
)
from gypsum_tunnel_align.tunnel_tier_reduce.api import (
    accumulator_from_delta,
    accumulator_to_delta,
    merge_two_accumulators,
    reduce_records_to_tiers,
    snapshot_from_deltas,
)
from gypsum_tunnel_align.tunnel_tier_reduce.types import TierReductionSnapshot


@dataclass(frozen=True, slots=True)
class FinalizedAssembly:
    """Outcome of finalizing a staged logical batch: ledger commit plus canonical snapshot."""

    commit: CommitOutcome
    snapshot: TierReductionSnapshot
    progress: AssemblyProgress
    already_finalized: bool


def _merge_delta_lists(
    rule_version: str, old: Sequence[TierDeltaPayload], new: Sequence[TierDeltaPayload]
) -> list[TierDeltaPayload]:
    """Order-independent exact merge of two delta lists into canonical sorted deltas."""
    merged: dict[tuple[str, int], Any] = {}
    for delta in (*old, *new):
        acc = accumulator_from_delta(rule_version, delta)
        key = acc.tier_key()
        merged[key] = merge_two_accumulators(merged[key], acc) if key in merged else acc
    return [
        accumulator_to_delta(acc)
        for _, acc in sorted(merged.items())
        if acc.active_count > 0
    ]


def _balanced_parts(items: Sequence[Any], part_count: int) -> list[Sequence[Any]]:
    """Split into ``part_count`` non-empty contiguous parts with deterministic boundaries."""
    n = len(items)
    part_count = max(1, min(part_count, n))
    bounds = [round(i * n / part_count) for i in range(part_count + 1)]
    return [items[bounds[i]:bounds[i + 1]] for i in range(part_count) if bounds[i + 1] > bounds[i]]


class BatchAssemblyService:
    """Stages fragments durably, deduplicates samples, merges canonical deltas, and recovers."""

    def __init__(
        self,
        store: DryerCheckpointStore,
        policy: SampleRetentionPolicy | None = None,
        ingestor: DeckBoardIngestor | None = None,
    ) -> None:
        self._store = store
        self._policy = policy or SampleRetentionPolicy()
        self._ingestor = ingestor or DeckBoardIngestor()
        self._cache: dict[tuple[str, str], AssemblyProgress] = {}
        self.last_eviction_notes: dict[str, int] = {"evicted_assemblies": 0, "purged_payload_rows": 0}

    @property
    def policy(self) -> SampleRetentionPolicy:
        return self._policy

    # ------------------------------------------------------------------
    # Progress reads / recovery
    # ------------------------------------------------------------------

    def _progress_from_row(self, row: AssemblyRow) -> AssemblyProgress:
        fragments = self._store.list_fragments(row.batch_key, row.rule_version)
        indexes = tuple(sorted({int(f.fragment_index) for f in fragments}))
        fragment_ids = tuple(f.fragment_id for f in fragments)
        deltas = tuple(
            TierDeltaPayload.from_serializable(x) for x in json.loads(row.merged_deltas_json or "[]")
        )
        return AssemblyProgress(
            batch_key=row.batch_key, rule_version=row.rule_version, status=row.status,
            fragment_total=row.fragment_total, fragment_count=len(fragments),
            received_indexes=indexes, fragment_ids=fragment_ids, sample_count=row.sample_count,
            active_count=row.active_count, watermark_ts=row.watermark_ts,
            assembly_digest=row.assembly_digest, retention_mode=row.retention_mode,
            raw_bytes=row.raw_bytes, created_at=row.created_at, updated_at=row.updated_at,
            finalized_at=row.finalized_at, merged_deltas=deltas,
        )

    def get_progress(self, batch_key: str, rule_version: str) -> AssemblyProgress | None:
        row = self._store.get_assembly(batch_key, rule_version)
        if row is None:
            return None
        progress = self._progress_from_row(row)
        self._cache[(batch_key, rule_version)] = progress
        return progress

    def get_row(self, batch_key: str, rule_version: str) -> AssemblyRow | None:
        return self._store.get_assembly(batch_key, rule_version)

    def list_progress(self, rule_version: str | None = None) -> list[AssemblyProgress]:
        rows = self._store.list_assemblies()
        if rule_version is not None:
            rows = tuple(r for r in rows if r.rule_version == rule_version)
        return [self._progress_from_row(r) for r in rows]

    def recover(self) -> RecoveryStats:
        """Reload all durable assemblies so pending fragment progress survives a restart."""
        stats = RecoveryStats(valve_checkpoint_present=False)
        pending: list[dict[str, Any]] = []
        recovered_assemblies = recovered_fragments = recovered_samples = 0
        for row in self._store.list_assemblies():
            progress = self._progress_from_row(row)
            self._cache[(row.batch_key, row.rule_version)] = progress
            if row.status == "assembling":
                recovered_assemblies += 1
                recovered_fragments += row.fragment_count
                recovered_samples += self._store.count_assembly_samples(row.batch_key, row.rule_version)
                pending.append(progress.to_dict())
        return replace(
            stats,
            recovered_assemblies=recovered_assemblies,
            recovered_fragments=recovered_fragments,
            recovered_sample_index_rows=recovered_samples,
            pending_batches=tuple(pending),
        )

    # ------------------------------------------------------------------
    # Fragment staging
    # ------------------------------------------------------------------

    def stage_fragment(
        self,
        *,
        batch_key: str,
        rule: DryerRuleVersion,
        samples: Sequence[BoardMoistureSample],
        fragment_id: str | None = None,
        fragment_index: int | None = None,
        fragment_total: int | None = None,
        watermark_ts: int | None = None,
        finalize: bool | None = None,
        policy: SampleRetentionPolicy | None = None,
    ) -> FragmentAck:
        """Validate, dedup, mask/reduce, persist, and merge one fragment of a logical batch."""
        if not samples:
            raise BatchAssemblyError("Fragment samples must be a non-empty list")
        pol = policy or self._policy
        rv = rule.rule_version
        now = _utc_now()

        idx = None if fragment_index is None else int(fragment_index)
        total = None if fragment_total is None else int(fragment_total)
        if idx is not None and idx < 0:
            raise BatchAssemblyError(f"fragment_index must be >= 0, got {idx}")
        if total is not None and total <= 0:
            raise BatchAssemblyError(f"fragment_total must be positive, got {total}")
        fid = (
            str(fragment_id).strip()
            if fragment_id and str(fragment_id).strip()
            else (f"part-{idx}" if idx is not None else f"frag-{len(samples)}-{samples[0].sample_id}")
        )
        stored_index = -1 if idx is None else idx

        existing_row = self._store.get_assembly(batch_key, rv)
        existing_progress = self._progress_from_row(existing_row) if existing_row is not None else None
        known_fragment_ids = set(existing_progress.fragment_ids) if existing_progress else set()

        if existing_row is not None and existing_row.status == "finalized":
            if fid in known_fragment_ids:
                # Retransmission of a fragment whose batch already finalized: idempotent ack.
                return FragmentAck(
                    batch_key=batch_key, rule_version=rv, fragment_id=fid, fragment_index=idx,
                    inserted=False, retransmitted=True, should_finalize=False, finalized_already=True,
                    progress=existing_progress, fragment_ingest={"retransmitted": True},
                )
            raise BatchStateConflictError(
                f"Batch {batch_key}@{rv} is already finalized; late samples require an explicit "
                "allow_late_supplement path"
            )
        if existing_row is not None and existing_row.status == "retracted":
            raise BatchStateConflictError(f"Batch {batch_key}@{rv} was retracted; fragments are rejected")

        if existing_row is not None and existing_row.fragment_total and total is not None:
            if int(existing_row.fragment_total) != total:
                raise BatchAssemblyError(
                    f"fragment_total conflict for {batch_key}: declared {total} but assembly already "
                    f"uses {existing_row.fragment_total}"
                )
        effective_total = total if total is not None else (existing_row.fragment_total if existing_row else 0)
        if idx is not None and effective_total and idx >= effective_total:
            raise BatchAssemblyError(
                f"fragment_index {idx} out of range [0, {effective_total - 1}] for batch {batch_key}"
            )

        # Cross-fragment sample_id dedup (retransmitted/overlapping pieces must never double count).
        known_sample_ids = self._store.existing_assembly_sample_ids(batch_key, rv) if existing_row else set()
        new_samples = [s for s in samples if s.sample_id not in known_sample_ids]
        cross_duplicates = len(samples) - len(new_samples)

        report = self._ingestor.ingest(new_samples, policy=IngestPolicy(watermark_ts=watermark_ts))
        snap = reduce_records_to_tiers(report.records, rule)
        frag_deltas = [accumulator_to_delta(acc) for _, acc in sorted(snap.accumulators.items())]
        frag_delta_json = json.dumps(
            [d.to_serializable() for d in frag_deltas], separators=(",", ":")
        )

        is_new_fragment = fid not in known_fragment_ids
        if is_new_fragment:
            old_deltas = existing_progress.merged_deltas if existing_progress else ()
            merged_deltas = _merge_delta_lists(rv, old_deltas, frag_deltas)
        elif existing_progress is not None:
            merged_deltas = existing_progress.merged_deltas
        else:
            merged_deltas = frag_deltas
        merged_snap = snapshot_from_deltas(rv, merged_deltas)

        # Durable raw-sample retention (payload may be omitted under delta_only / budget eviction).
        active_ids = {r.sample_id for r in report.records if r.is_active}
        retain_payload = pol.retains_payloads()
        sample_rows: list[tuple[Any, ...]] = []
        provisional_bytes = 0
        for sample in new_samples:
            payload = (
                json.dumps(sample.to_dict(), ensure_ascii=False, separators=(",", ":"))
                if retain_payload
                else None
            )
            payload_bytes = len(payload.encode("utf-8")) if payload is not None else 0
            provisional_bytes += payload_bytes
            sample_rows.append((
                batch_key, rv, sample.sample_id, fid, sample.zone_id, sample.deck_level, sample.event_ts,
                payload, payload_bytes, 1 if payload is not None else 0,
                1 if sample.sample_id in active_ids else 0, now,
            ))

        created_at = existing_row.created_at if existing_row is not None else now
        watermark_value = watermark_ts if watermark_ts is not None else (
            existing_row.watermark_ts if existing_row is not None else None
        )
        merged_json = json.dumps(
            [d.to_serializable() for d in merged_deltas], separators=(",", ":")
        )
        # Create/update the parent assembly row first so fragment/sample FKs resolve.
        parent = AssemblyRow(
            batch_key=batch_key, rule_version=rv, status="assembling",
            fragment_total=effective_total,
            fragment_count=existing_row.fragment_count if existing_row is not None else 0,
            sample_count=existing_row.sample_count if existing_row is not None else 0,
            active_count=merged_snap.total_active_count,
            watermark_ts=watermark_value,
            merged_deltas_json=merged_json, assembly_digest=merged_snap.digest,
            retention_mode=pol.mode,
            raw_bytes=(existing_row.raw_bytes if existing_row is not None else 0) + provisional_bytes,
            created_at=created_at, updated_at=now,
            finalized_at=existing_row.finalized_at if existing_row is not None else None,
        )
        self._store.save_assembly(parent)

        inserted = self._store.add_fragment(
            fragment_id=fid, batch_key=batch_key, rule_version=rv, fragment_index=stored_index,
            sample_count=len(report.records), active_count=report.active_count, delta_json=frag_delta_json,
        )
        self._store.add_assembly_samples(sample_rows)

        sample_count = self._store.count_assembly_samples(batch_key, rv)
        raw_bytes = self._store.assembly_payload_bytes(batch_key, rv)
        assembly = replace(
            parent,
            fragment_count=len(self._store.list_fragments(batch_key, rv)),
            sample_count=sample_count,
            raw_bytes=raw_bytes,
            updated_at=now,
        )
        self._store.save_assembly(assembly)
        progress = self._progress_from_row(self._store.get_assembly(batch_key, rv))  # type: ignore[arg-type]
        self._cache[(batch_key, rv)] = progress

        eviction = self.enforce_budget(pol)
        self.last_eviction_notes = eviction

        should_finalize = bool(finalize) or (effective_total > 0 and progress.complete)
        ingest_dict = report.to_dict()
        ingest_dict["cross_fragment_duplicate_count"] = cross_duplicates
        ingest_dict["fragment_id"] = fid
        return FragmentAck(
            batch_key=batch_key, rule_version=rv, fragment_id=fid, fragment_index=idx,
            inserted=inserted, retransmitted=not is_new_fragment, should_finalize=should_finalize,
            finalized_already=False, progress=progress, fragment_ingest=ingest_dict,
        )

    def record_whole_batch_retention(
        self,
        *,
        batch_key: str,
        rule: DryerRuleVersion,
        samples: Sequence[BoardMoistureSample],
        deltas: Sequence[TierDeltaPayload],
        digest: str,
        policy: SampleRetentionPolicy | None = None,
    ) -> AssemblyProgress:
        """Record a standard whole-batch submission in the retention/audit ledger."""
        pol = policy or self._policy
        rv = rule.rule_version
        now = _utc_now()
        existing = self._store.get_assembly(batch_key, rv)
        if existing is not None and existing.status == "finalized":
            return self._progress_from_row(existing)
        retain_payload = pol.retains_payloads()
        rows: list[tuple[Any, ...]] = []
        for sample in samples:
            payload = (
                json.dumps(sample.to_dict(), ensure_ascii=False, separators=(",", ":"))
                if retain_payload
                else None
            )
            payload_bytes = len(payload.encode("utf-8")) if payload is not None else 0
            rows.append((
                batch_key, rv, sample.sample_id, f"whole-{batch_key}", sample.zone_id,
                sample.deck_level, sample.event_ts, payload, payload_bytes,
                1 if payload is not None else 0, 0, now,
            ))
        # The parent assembly row must exist before child sample rows (FK enforcement).
        placeholder = AssemblyRow(
            batch_key=batch_key, rule_version=rv, status="finalized", fragment_total=0,
            fragment_count=0, sample_count=len(samples),
            active_count=sum(d.active_count for d in deltas), watermark_ts=None,
            merged_deltas_json=json.dumps([d.to_serializable() for d in deltas], separators=(",", ":")),
            assembly_digest=digest, retention_mode=pol.mode, raw_bytes=0,
            created_at=now, updated_at=now, finalized_at=now,
        )
        self._store.save_assembly(placeholder)
        self._store.add_assembly_samples(rows)
        raw_bytes = self._store.assembly_payload_bytes(batch_key, rv)
        row = replace(
            placeholder,
            sample_count=self._store.count_assembly_samples(batch_key, rv),
            raw_bytes=raw_bytes,
        )
        self._store.save_assembly(row)
        self.enforce_budget(pol)
        progress = self._progress_from_row(self._store.get_assembly(batch_key, rv))  # type: ignore[arg-type]
        self._cache[(batch_key, rv)] = progress
        return progress

    # ------------------------------------------------------------------
    # Finalization / retraction
    # ------------------------------------------------------------------

    def finalize_assembly(
        self,
        *,
        batch_key: str,
        rule: DryerRuleVersion,
        expected_lock_epoch: int | None = None,
        apply_valve_step: bool = True,
    ) -> FinalizedAssembly:
        """Commit the canonical merged delta as ONE ledger batch and mark the assembly final."""
        row = self._store.get_assembly(batch_key, rule.rule_version)
        if row is None:
            raise BatchAssemblyError(f"No staged assembly for batch_key={batch_key}")
        progress = self._progress_from_row(row)
        snapshot = snapshot_from_deltas(rule.rule_version, progress.merged_deltas)
        commit = self._store.commit_tier_deltas(
            batch_key, rule.rule_version, list(progress.merged_deltas),
            progress.assembly_digest or snapshot.digest, expected_lock_epoch,
            apply_valve_step=apply_valve_step,
        )
        now = _utc_now()
        finalized_row = replace(
            row,
            status="finalized", updated_at=now, finalized_at=row.finalized_at or now,
            assembly_digest=progress.assembly_digest or snapshot.digest,
        )
        self._store.save_assembly(finalized_row)
        progress = self._progress_from_row(self._store.get_assembly(batch_key, rule.rule_version))  # type: ignore[arg-type]
        self._cache[(batch_key, rule.rule_version)] = progress
        self.enforce_budget(self._policy)
        return FinalizedAssembly(
            commit=commit, snapshot=snapshot, progress=progress,
            already_finalized=commit.idempotent_replay or row.status == "finalized",
        )

    def mark_retracted(self, batch_key: str, rule_version: str) -> None:
        """Mark the assembly behind a retracted ledger commit as withdrawn."""
        row = self._store.get_assembly(batch_key, rule_version)
        if row is None or row.status == "retracted":
            return
        self._store.save_assembly(replace(row, status="retracted", updated_at=_utc_now()))
        self._cache.pop((batch_key, rule_version), None)

    def next_late_key(self, batch_key: str, rule_version: str) -> str:
        """Allocate a deterministic supplementary ledger key for samples arriving after finalize."""
        prefix = f"{batch_key}#late-"
        used = [
            f.batch_key for f in self._store.list_commit_folds(rule_version)
            if f.batch_key.startswith(prefix)
        ]
        return f"{prefix}{len(used) + 1:03d}"

    # ------------------------------------------------------------------
    # Retention budget enforcement
    # ------------------------------------------------------------------

    def enforce_budget(self, policy: SampleRetentionPolicy) -> dict[str, int]:
        """Evict raw payloads (never integer deltas / sample-id index) to honor budgets."""
        notes = {"evicted_assemblies": 0, "purged_payload_rows": 0}
        if policy.mode != RETENTION_BOUNDED:
            self.last_eviction_notes = notes
            return notes

        finalized = self._store.list_finalized_assemblies_for_eviction()
        keep = max(0, int(policy.keep_finalized_batches))
        for old_row in finalized[: max(0, len(finalized) - keep)]:
            notes["purged_payload_rows"] += self._store.purge_assembly_payloads(
                old_row.batch_key, old_row.rule_version
            )
            notes["evicted_assemblies"] += 1

        for _ in range(10_000):
            row_count, byte_count = self._store.retained_totals()
            if row_count <= policy.max_raw_samples and byte_count <= policy.max_raw_bytes:
                break
            candidates = [
                r for r in self._store.list_finalized_assemblies_for_eviction() if r.raw_bytes > 0
            ]
            if not candidates:
                break
            purged = self._store.purge_assembly_payloads(candidates[0].batch_key, candidates[0].rule_version)
            notes["purged_payload_rows"] += purged
            notes["evicted_assemblies"] += 1
            if purged == 0:
                break
        self.last_eviction_notes = notes
        return notes


# ---------------------------------------------------------------------------
# Retention benchmark
# ---------------------------------------------------------------------------


def _percentile_ms(values: Sequence[float], q: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, int(math.ceil(q * len(ordered))) - 1))
    return ordered[idx]


def run_retention_benchmark(
    total_items: int = 1200,
    fragment_count: int = 8,
    seed: int = 9909,
) -> RetentionBenchmarkReport:
    """Compare delta_only / bounded / full retention on split-fragment control submissions.

    Every mode is checked against a whole-batch reference for identical valve openings,
    and the bounded mode is checked against its byte/sample budgets.
    """
    # Lazy import to keep the module DAG acyclic at import time.
    from gypsum_tunnel_align.orchestrator import GypsumTunnelOrchestrator

    items = max(32, int(total_items))
    part_count = max(1, int(fragment_count))
    budget_policy = SampleRetentionPolicy.bounded(
        max_raw_samples=200_000, max_raw_bytes=64 * 1024 * 1024, keep_finalized_batches=64
    )
    mode_policies = {
        RETENTION_DELTA_ONLY: SampleRetentionPolicy(
            mode=RETENTION_DELTA_ONLY, latency_budget_ms=budget_policy.latency_budget_ms
        ),
        RETENTION_BOUNDED: SampleRetentionPolicy.bounded(
            max_raw_samples=200_000, max_raw_bytes=16 * 1024, keep_finalized_batches=0
        ),
        RETENTION_FULL: SampleRetentionPolicy(
            mode=RETENTION_FULL, max_raw_samples=10**9, max_raw_bytes=10**12,
            latency_budget_ms=budget_policy.latency_budget_ms,
        ),
    }

    stats: list[RetentionModeStats] = []
    parity_passed = True
    budget_held = True
    recommendation = (
        "控汽主路径默认 delta_only：只落整数定点 delta 与摘要，撤批/重启靠账本精确重建阀位，"
        "零样本落盘开销；审计或撤批补算需要原始读数时切 bounded（按字节/条数与最近批次窗口落盘，"
        "超预算淘汰 payload、保留 sample_id 索引与 delta）；仅在调试/ forensic 时段临时使用 full，"
        "配合 WAL 批量写入并监控 P95 与磁盘增长。"
    )

    for mode, policy in mode_policies.items():
        samples = make_synthetic_deck_samples(items, seed=seed, include_faults=True)
        parts = _balanced_parts(samples, part_count)
        with tempfile.TemporaryDirectory(prefix="ret-bench-") as tmpdir:
            db_path = str(Path(tmpdir) / "retention.db")
            tracemalloc.start()
            t_start = time.perf_counter()
            orchestrator = GypsumTunnelOrchestrator(db_path, retention_policy=policy)
            latencies: list[float] = []
            try:
                for i, part in enumerate(parts):
                    t0 = time.perf_counter()
                    orchestrator.submit_deck_batch(
                        "retention-batch", part,
                        fragment_id=f"bench-frag-{i:03d}", fragment_index=i,
                        fragment_total=len(parts),
                    )
                    latencies.append((time.perf_counter() - t0) * 1000.0)
                final_open = dict(
                    orchestrator.get_state()["valve_state"]["openings_pct"]
                )
                retained_rows, retained_bytes = orchestrator.store.retained_totals()
            finally:
                orchestrator.close()
            total_ms = (time.perf_counter() - t_start) * 1000.0
            _, peak_bytes = tracemalloc.get_traced_memory()
            tracemalloc.stop()

            db_files = [Path(db_path)] + [Path(db_path + suffix) for suffix in ("-wal", "-shm")]
            db_bytes = sum(p.stat().st_size for p in db_files if p.exists())
            wal_bytes = sum(
                p.stat().st_size for p in (Path(db_path + "-wal"), Path(db_path + "-shm")) if p.exists()
            )

        reference = GypsumTunnelOrchestrator(":memory:")
        try:
            ref_result = reference.submit_deck_batch("retention-batch", samples)
            ref_open = {u["zone_id"]: float(u["new_opening_pct"]) for u in ref_result["valve_step"]["updates"]}
        finally:
            reference.close()

        all_zones = set(ref_open) | set(final_open)
        valve_delta = max(
            abs(float(final_open.get(z, 55.0)) - float(ref_open.get(z, 55.0))) for z in all_zones
        )
        parity_ok = valve_delta <= 1e-12
        parity_passed = parity_passed and parity_ok

        caps_ok = True
        if mode == RETENTION_BOUNDED:
            caps_ok = retained_rows <= policy.max_raw_samples and retained_bytes <= policy.max_raw_bytes
        if mode == RETENTION_DELTA_ONLY:
            caps_ok = retained_rows == 0 and retained_bytes == 0
        budget_held = budget_held and caps_ok
        p95 = _percentile_ms(latencies, 0.95)
        latency_ok = p95 <= policy.latency_budget_ms

        stats.append(
            RetentionModeStats(
                mode=mode, items=items, fragments=len(parts), total_ms=round(total_ms, 3),
                p95_fragment_ms=round(p95, 4), db_bytes=db_bytes, wal_bytes=wal_bytes,
                peak_memory_kib=round(peak_bytes / 1024.0, 2),
                retained_payload_rows=retained_rows, retained_payload_bytes=retained_bytes,
                split_whole_valve_max_delta=valve_delta, parity_passed=parity_ok,
                memory_caps_held=caps_ok, latency_within_budget=latency_ok,
            )
        )

    return RetentionBenchmarkReport(
        seed=seed, items=items, fragments=part_count,
        policy_budget=budget_policy.to_dict(), modes=tuple(stats),
        parity_passed=parity_passed, budget_held=budget_held, recommendation=recommendation,
    )


# ---------------------------------------------------------------------------
# End-to-end recovery drill (narrative acceptance scenario)
# ---------------------------------------------------------------------------


def _openings(orchestrator: Any) -> dict[str, float]:
    return {k: float(v) for k, v in orchestrator.get_state()["valve_state"]["openings_pct"].items()}


def _openings_delta(a: dict[str, float], b: dict[str, float]) -> float:
    zones = set(a) | set(b)
    return max((abs(float(a.get(z, 55.0)) - float(b.get(z, 55.0))) for z in zones), default=0.0)


def run_recovery_drill(seed: int = 9909) -> RecoveryDrillReport:
    """Exercise split parity, restart recovery, late fragments, strict concurrent retract, retention."""
    from gypsum_tunnel_align.dryer_ckpt_store.types import RetractionConflictError
    from gypsum_tunnel_align.orchestrator import GypsumTunnelOrchestrator

    checks: list[RecoveryCheck] = []

    # 1) Shuffled out-of-order fragments (+ retransmitted fragment) vs one whole batch.
    samples = make_synthetic_deck_samples(count=30, seed=seed, include_faults=True)
    whole_orch = GypsumTunnelOrchestrator(":memory:")
    try:
        whole_resp = whole_orch.submit_deck_batch("drill-split", samples)
        whole_open = {
            u["zone_id"]: float(u["new_opening_pct"]) for u in whole_resp["valve_step"]["updates"]
        }
    finally:
        whole_orch.close()

    split_orch = GypsumTunnelOrchestrator(":memory:")
    split_delta = math.inf
    try:
        parts = _balanced_parts(samples, 5)
        order = list(range(len(parts)))
        random.Random(seed).shuffle(order)
        # Retransmit fragment 0 before the ordered delivery to exercise fragment idempotency.
        split_orch.submit_deck_batch(
            "drill-split", parts[0], fragment_id="frag-0", fragment_index=0, fragment_total=len(parts)
        )
        split_orch.submit_deck_batch(
            "drill-split", parts[0], fragment_id="frag-0", fragment_index=0, fragment_total=len(parts)
        )
        for pos, idx in enumerate(order):
            resp = split_orch.submit_deck_batch(
                "drill-split", parts[idx], fragment_id=f"frag-{idx}", fragment_index=idx,
                fragment_total=len(parts),
            )
        split_open = _openings(split_orch)
        split_delta = _openings_delta(split_open, whole_open)
        checks.append(
            RecoveryCheck(
                "split_out_of_order_matches_whole_valve", split_delta == 0.0,
                f"max_abs_delta={split_delta:.3e}; zones={sorted(split_open)}", split_delta,
            )
        )
    finally:
        split_orch.close()

    # 2) Restart with a file DB: restore valve + pending assembly; late fragments complete it.
    restart_delta = math.inf
    with tempfile.TemporaryDirectory(prefix="recovery-drill-") as tmpdir:
        db_path = str(Path(tmpdir) / "tunnel.db")
        base_samples = make_synthetic_deck_samples(count=8, seed=seed + 1, include_faults=False)
        target_samples = make_synthetic_deck_samples(count=16, seed=seed + 2, include_faults=True)
        target_parts = _balanced_parts(target_samples, 4)

        orch_a = GypsumTunnelOrchestrator(db_path)
        try:
            base_resp = orch_a.submit_deck_batch("drill-base", base_samples)
            base_digest = base_resp["checkpoint_digest"]
            orch_a.submit_deck_batch(
                "drill-pending", target_parts[2], fragment_id="p2", fragment_index=2, fragment_total=4
            )
            orch_a.submit_deck_batch(
                "drill-pending", target_parts[0], fragment_id="p0", fragment_index=0, fragment_total=4
            )
            openings_before = _openings(orch_a)
            step_before = orch_a.get_state()["valve_state"]["step_index"]
            pending_before = orch_a.assembly_service.get_progress("drill-pending", "v1.0-std-gypsum")
            pending_count_before = pending_before.fragment_count if pending_before else -1
        finally:
            orch_a.close()

        orch_b = GypsumTunnelOrchestrator(db_path)
        try:
            recovered = orch_b.recovery_report()
            openings_after_boot = _openings(orch_b)
            step_after_boot = orch_b.get_state()["valve_state"]["step_index"]
            restart_delta = _openings_delta(openings_after_boot, openings_before)
            checks.append(
                RecoveryCheck(
                    "restart_restores_valve_openings_and_step",
                    restart_delta == 0.0 and step_after_boot == step_before == 1,
                    f"delta={restart_delta:.3e}; step {step_before}->{step_after_boot}; "
                    f"epoch={recovered.valve_epoch}",
                    restart_delta,
                )
            )
            checks.append(
                RecoveryCheck(
                    "restart_recovers_pending_fragment_progress",
                    recovered.recovered_assemblies >= 1 and recovered.recovered_fragments >= 2
                    and pending_count_before == 2,
                    f"assemblies={recovered.recovered_assemblies}, fragments={recovered.recovered_fragments}, "
                    f"pending_before_close={pending_count_before}",
                )
            )

            # Late fragments (arriving after restart) finish the assembly out of index order.
            orch_b.submit_deck_batch(
                "drill-pending", target_parts[1], fragment_id="p1", fragment_index=1, fragment_total=4
            )
            final_resp = orch_b.submit_deck_batch(
                "drill-pending", target_parts[3], fragment_id="p3", fragment_index=3, fragment_total=4
            )
            final_open_b = {
                u["zone_id"]: float(u["new_opening_pct"]) for u in final_resp["valve_step"]["updates"]
            }
        finally:
            orch_b.close()

        ref_orch = GypsumTunnelOrchestrator(":memory:")
        try:
            ref_orch.submit_deck_batch("drill-base", base_samples)
            ref_target = ref_orch.submit_deck_batch("drill-pending", target_samples)
            ref_final_open = {
                u["zone_id"]: float(u["new_opening_pct"]) for u in ref_target["valve_step"]["updates"]
            }
        finally:
            ref_orch.close()
        late_delta = _openings_delta(final_open_b, ref_final_open)
        checks.append(
            RecoveryCheck(
                "late_fragments_booked_after_restart_match_whole",
                late_delta == 0.0,
                f"max_abs_delta={late_delta:.3e}", late_delta,
            )
        )

        # 3) Strict concurrent retraction: exactly one wins; valve equals never-received-bad world.
        good = [
            BoardMoistureSample("D-G1", "ZONE-A", 1, 100, 12.4, 150.0),
            BoardMoistureSample("D-G2", "ZONE-B", 2, 101, 13.1, 156.0),
            BoardMoistureSample("D-G3", "ZONE-C", 3, 102, 11.8, 163.0),
        ]
        bad = [
            BoardMoistureSample("D-B1", "ZONE-A", 1, 200, 40.0, 150.0),
            BoardMoistureSample("D-B2", "ZONE-D", 4, 201, 38.0, 180.0),
        ]
        ret_db = str(Path(tmpdir) / "retract.db")
        orch_c = GypsumTunnelOrchestrator(ret_db)
        try:
            good_resp = orch_c.submit_deck_batch("good-batch", good)
            good_digest = good_resp["checkpoint_digest"]
            bad_parts = _balanced_parts(bad, 2)
            for i, part in enumerate(bad_parts):
                orch_c.submit_deck_batch(
                    "bad-batch", part, fragment_id=f"bad-f{i}", fragment_index=i,
                    fragment_total=len(bad_parts),
                )
            bad_open = _openings(orch_c)

            outcomes: list[str] = []
            barrier = threading.Barrier(2)

            def _race_retract() -> None:
                barrier.wait(timeout=5.0)
                try:
                    orch_c.retract_deck_batch("bad-batch")
                    outcomes.append("ok")
                except RetractionConflictError:
                    outcomes.append("conflict")
                except Exception as exc:  # pragma: no cover - diagnostic
                    outcomes.append(f"error:{type(exc).__name__}")

            threads = [threading.Thread(target=_race_retract) for _ in range(2)]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=10.0)
            race_ok = sorted(outcomes) == ["conflict", "ok"]
            checks.append(
                RecoveryCheck(
                    "concurrent_retract_conflict_rejected",
                    race_ok, f"outcomes={outcomes}",
                )
            )

            post_open = _openings(orch_c)
            post_digest = orch_c.store.version_digest("v1.0-std-gypsum")
            ref_good = GypsumTunnelOrchestrator(":memory:")
            try:
                ref_good.submit_deck_batch("good-batch", good)
                counterfactual_open = _openings(ref_good)
            finally:
                ref_good.close()
            retract_delta = _openings_delta(post_open, counterfactual_open)
            keys_match = set(post_open) == set(counterfactual_open) == {"ZONE-A", "ZONE-B", "ZONE-C"}
            checks.append(
                RecoveryCheck(
                    "retracted_valve_matches_never_received_bad",
                    retract_delta == 0.0 and keys_match and post_digest == good_digest,
                    f"delta={retract_delta:.3e}; keys={sorted(post_open)}; "
                    f"digest_restored={post_digest == good_digest}; bad_open_had_D="
                    f"{'ZONE-D' in bad_open}",
                    retract_delta,
                )
            )
        finally:
            orch_c.close()

    # 4) Retention trade-off benchmark (small for drill speed).
    retention_report = run_retention_benchmark(total_items=180, fragment_count=6, seed=seed)
    checks.append(
        RecoveryCheck(
            "retention_modes_keep_parity_and_budgets",
            retention_report.parity_passed and retention_report.budget_held,
            f"parity={retention_report.parity_passed}; budget_held={retention_report.budget_held}; "
            + "; ".join(
                f"{m.mode}:p95={m.p95_fragment_ms}ms,db={m.db_bytes}B,payload={m.retained_payload_bytes}B"
                for m in retention_report.modes
            ),
        )
    )

    all_passed = all(c.passed for c in checks)
    return RecoveryDrillReport(
        seed=seed, all_passed=all_passed, checks=tuple(checks),
        split_whole_max_valve_delta=split_delta if math.isfinite(split_delta) else math.inf,
        restart_valve_delta=restart_delta if math.isfinite(restart_delta) else math.inf,
        retention_benchmark=retention_report.to_dict(),
    )
