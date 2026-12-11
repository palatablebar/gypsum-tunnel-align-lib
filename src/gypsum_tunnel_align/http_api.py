"""Pure-stdlib ThreadingHTTPServer and testable router for the dryer alignment API."""

from __future__ import annotations

from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from typing import Any
from urllib.parse import parse_qs, urlparse

from gypsum_tunnel_align.deck_board_ingest.api import sample_from_dict
from gypsum_tunnel_align.deck_board_ingest.types import IngestValidationError
from gypsum_tunnel_align.dryer_ckpt_store.types import (
    OptimisticLockError,
    RuleVersionNotFoundError,
)
from gypsum_tunnel_align.orchestrator import GypsumTunnelOrchestrator

API_ROUTES: tuple[dict[str, str], ...] = (
    {"method": "GET", "path": "/healthz", "summary": "Liveness and active rule check"},
    {"method": "GET", "path": "/routes", "summary": "List available HTTP endpoints"},
    {
        "method": "POST",
        "path": "/api/v1/dryer/decks",
        "summary": "Submit a batch, out-of-order fragments (fragment_id/index/total), or retract a batch",
    },
    {
        "method": "GET",
        "path": "/api/v1/dryer/state",
        "summary": "Query active rule, tier checkpoints, valve state, and calcination drift",
    },
    {
        "method": "GET",
        "path": "/api/v1/dryer/reconcile",
        "summary": "Reconcile commit ledger counts against tier checkpoints and five-mode parity",
    },
    {
        "method": "POST",
        "path": "/api/v1/dryer/rollback",
        "summary": "Switch or roll back active dryer rule version with optimistic locking",
    },
    {
        "method": "POST",
        "path": "/api/v1/dryer/recover",
        "summary": "Re-run recovery: rebuild valve projection from the ledger and reload pending fragments",
    },
)


class DryerHTTPDispatcher:
    """In-process HTTP request dispatcher decoupled from socket transport for fast testing."""

    def __init__(self, orchestrator: GypsumTunnelOrchestrator) -> None:
        self._orchestrator = orchestrator

    def dispatch(
        self, method: str, raw_path: str, body: bytes | None = None
    ) -> tuple[int, dict[str, Any]]:
        parsed = urlparse(raw_path)
        path = parsed.path.rstrip("/") or "/"
        query = parse_qs(parsed.query)
        upper_method = method.upper()

        try:
            if upper_method == "GET" and path == "/healthz":
                rule = self._orchestrator.store.get_active_rule()
                return (
                    HTTPStatus.OK,
                    {
                        "status": "ok",
                        "service": "gypsum_tunnel_align",
                        "active_rule_version": rule.rule_version,
                        "lock_epoch": rule.lock_epoch,
                    },
                )
            if upper_method == "GET" and path == "/routes":
                return (HTTPStatus.OK, {"routes": list(API_ROUTES)})
            if upper_method == "GET" and path == "/api/v1/dryer/state":
                rule_version = query.get("rule_version", [None])[0]
                return (HTTPStatus.OK, self._orchestrator.get_state(rule_version=rule_version))
            if upper_method == "GET" and path == "/api/v1/dryer/reconcile":
                rule_version = query.get("rule_version", [None])[0]
                return (HTTPStatus.OK, self._orchestrator.reconcile(rule_version=rule_version))
            if upper_method == "POST" and path == "/api/v1/dryer/decks":
                return self._handle_post_decks(body)
            if upper_method == "POST" and path == "/api/v1/dryer/rollback":
                return self._handle_post_rollback(body)
            if upper_method == "POST" and path == "/api/v1/dryer/recover":
                return (HTTPStatus.OK, self._orchestrator.recover())
            return (
                HTTPStatus.NOT_FOUND,
                {"error": "not_found", "method": upper_method, "path": path},
            )
        except (IngestValidationError, ValueError, KeyError) as exc:
            return (HTTPStatus.BAD_REQUEST, {"error": "bad_request", "detail": str(exc)})
        except OptimisticLockError as exc:
            return (HTTPStatus.CONFLICT, {"error": "optimistic_lock_conflict", "detail": str(exc)})
        except RuleVersionNotFoundError as exc:
            return (HTTPStatus.NOT_FOUND, {"error": "rule_not_found", "detail": str(exc)})

    def _parse_json_body(self, body: bytes | None) -> dict[str, Any]:
        if not body:
            raise ValueError("Request body must be a non-empty JSON object")
        try:
            data = json.loads(body.decode("utf-8"))
        except json.JSONDecodeError as exc:
            raise ValueError(f"Invalid JSON payload: {exc}") from exc
        if not isinstance(data, dict):
            raise ValueError("Request JSON payload must be an object")
        return data

    @staticmethod
    def _pick_field(payload: dict[str, Any], *names: str) -> Any:
        for name in names:
            if name in payload and payload[name] is not None:
                return payload[name]
        return None

    def _handle_post_decks(self, body: bytes | None) -> tuple[int, dict[str, Any]]:
        payload = self._parse_json_body(body)
        batch_key = str(payload.get("batch_key", "")).strip()
        if not batch_key:
            raise ValueError("batch_key is required")

        action = str(payload.get("action", "commit")).strip().lower()
        if action == "retract":
            rule_version = payload.get("rule_version")
            epoch_raw = self._pick_field(payload, "expected_lock_epoch", "expected_epoch")
            expected_epoch = None if epoch_raw is None else int(epoch_raw)
            strict_raw = payload.get("strict", False)
            strict = bool(strict_raw) if not isinstance(strict_raw, str) else strict_raw.strip().lower() not in ("0", "false", "no")
            res = self._orchestrator.retract_deck_batch(
                batch_key=batch_key,
                rule_version=None if rule_version is None else str(rule_version),
                expected_lock_epoch=expected_epoch,
                strict=strict,
            )
            return (HTTPStatus.OK, res)

        raw_samples = payload.get("samples")
        if not isinstance(raw_samples, list) or not raw_samples:
            raise ValueError("samples must be a non-empty JSON array")
        samples = [sample_from_dict(item) for item in raw_samples]
        watermark_raw = payload.get("watermark_ts")
        watermark_ts = None if watermark_raw is None else int(watermark_raw)
        epoch_raw = payload.get("expected_lock_epoch")
        expected_epoch = None if epoch_raw is None else int(epoch_raw)
        apply_step = bool(payload.get("apply_valve_step", True))

        # Fragment topology accepts the canonical names plus common aliases and a nested
        # {"fragment": {"id", "index", "total", "finalize"}} object.
        nested = payload.get("fragment")
        nested = nested if isinstance(nested, dict) else {}
        fragment_id = self._pick_field(
            payload, "fragment_id", "part_id", "chunk_id", "fragmentId",
        ) or nested.get("id") or nested.get("fragment_id")
        index_raw = self._pick_field(
            payload, "fragment_index", "part_index", "chunk_index", "fragmentIndex", "index",
        )
        if index_raw is None:
            index_raw = nested.get("index") or nested.get("fragment_index")
        total_raw = self._pick_field(
            payload, "fragment_total", "part_total", "chunk_total", "fragmentTotal",
            "total_parts", "parts_total",
        )
        if total_raw is None:
            total_raw = nested.get("total") or nested.get("fragment_total")
        finalize_raw = self._pick_field(
            payload, "finalize", "is_final", "final", "last",
        )
        if finalize_raw is None:
            finalize_raw = nested.get("finalize")
        fragment_index = None if index_raw is None else int(index_raw)
        fragment_total = None if total_raw is None else int(total_raw)
        finalize = None if finalize_raw is None else bool(finalize_raw)
        allow_late = bool(self._pick_field(payload, "allow_late_supplement", "late", "allow_late"))
        retention_mode = self._pick_field(payload, "retention_mode", "retention")

        # Optional shared logical group: distinct per-part batch_keys may share one group key.
        group_key = self._pick_field(payload, "group_key", "logical_batch_key", "batch_group", "group_id")
        logical_key = str(group_key).strip() if group_key else batch_key
        if group_key and not fragment_id:
            fragment_id = batch_key

        res = self._orchestrator.submit_deck_batch(
            batch_key=logical_key,
            samples=samples,
            watermark_ts=watermark_ts,
            expected_lock_epoch=expected_epoch,
            apply_valve_step=apply_step,
            fragment_id=None if fragment_id is None else str(fragment_id),
            fragment_index=fragment_index,
            fragment_total=fragment_total,
            finalize=finalize,
            allow_late_supplement=allow_late,
            retention_mode=None if retention_mode is None else str(retention_mode),
        )
        return (HTTPStatus.OK, res)

    def _handle_post_rollback(self, body: bytes | None) -> tuple[int, dict[str, Any]]:
        payload = self._parse_json_body(body)
        target_version = str(payload.get("target_version", "")).strip()
        if not target_version:
            raise ValueError("target_version is required")
        epoch_raw = payload.get("expected_lock_epoch")
        expected_epoch = None if epoch_raw is None else int(epoch_raw)
        res = self._orchestrator.rollback_rule_version(
            target_version=target_version,
            expected_lock_epoch=expected_epoch,
        )
        return (HTTPStatus.OK, res)


def make_http_server(
    host: str, port: int, orchestrator: GypsumTunnelOrchestrator
) -> ThreadingHTTPServer:
    """Create a ThreadingHTTPServer bound to the given host/port and orchestrator."""
    dispatcher = DryerHTTPDispatcher(orchestrator)

    class _DryerRequestHandler(BaseHTTPRequestHandler):
        def _send_json(self, status_code: int, payload: dict[str, Any]) -> None:
            encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
            self.send_response(int(status_code))
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def do_GET(self) -> None:
            code, payload = dispatcher.dispatch("GET", self.path, None)
            self._send_json(code, payload)

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(length) if length > 0 else b""
            code, payload = dispatcher.dispatch("POST", self.path, body)
            self._send_json(code, payload)

        def log_message(self, format: str, *args: Any) -> None:
            return

    return ThreadingHTTPServer((host, port), _DryerRequestHandler)
