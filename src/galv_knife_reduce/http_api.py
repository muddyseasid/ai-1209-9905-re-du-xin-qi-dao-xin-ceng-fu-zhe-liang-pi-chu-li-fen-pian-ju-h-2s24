"""Pure standard-library HTTP API router and ThreadingHTTPServer wrapper."""

from __future__ import annotations

import json
import time
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlparse

from .coating_param_step.dto import StalePolicyVersionError
from .coordinator import GalvanizingCoordinator
from .galv_policy_store.dto import (
    GalvPolicyVersion,
    OptimisticVersionConflictError,
    PolicyNotFoundError,
)
from .strip_coil_intake.dto import CoilGaugeFrame, IntakeValidationError


class GalvHTTPApplication:
    """Testable pure-stdlib JSON request dispatcher for galvanizing reduction endpoints."""

    ROUTES: tuple[dict[str, str], ...] = (
        {"method": "GET", "path": "/healthz", "summary": "Liveness and active policy check"},
        {"method": "GET", "path": "/routes", "summary": "List registered API endpoints"},
        {"method": "POST", "path": "/api/v1/galvanizing/coils", "summary": "Submit strip coil gauge batch (receipt carries adjustment decision basis)"},
        {"method": "GET", "path": "/api/v1/galvanizing/policy", "summary": "Query active air-knife policy and offsets"},
        {"method": "GET", "path": "/api/v1/galvanizing/audit", "summary": "Inspect effective committed shards, WAL audit rows and adjustment receipts"},
        {"method": "GET", "path": "/api/v1/galvanizing/adjustments", "summary": "Query split-cohort adjustment decisions and receipt basis"},
        {"method": "POST", "path": "/api/v1/galvanizing/adjust/settle", "summary": "Force canonical whole-cohort air-knife settlement/reconciliation"},
        {"method": "POST", "path": "/api/v1/galvanizing/rollback", "summary": "Roll back or publish air-knife policy version"},
        {"method": "POST", "path": "/api/v1/galvanizing/retract", "summary": "Retract a committed late coil shard and rebuild valid-only offset"},
    )

    _SUBMIT_EXTRA_FIELDS = (
        "group_id",
        "expected_batch_count",
        "is_final",
        "timing_policy",
        "cohort_id",
        "batch_group_id",
        "whole_batch_id",
        "report_group_id",
        "coil_group_id",
        "group",
        "expected_batches",
        "total_batches",
        "expected_shards",
        "batch_total",
        "total_batch_count",
        "expected_batch_total",
        "final",
        "last_batch",
        "is_last_batch",
        "batch_complete",
        "complete",
    )

    def __init__(self, coordinator: GalvanizingCoordinator) -> None:
        self._coordinator = coordinator

    @staticmethod
    def _parse_json_body(body_bytes: bytes) -> dict[str, Any]:
        if not body_bytes:
            return {}
        try:
            decoded = json.loads(body_bytes.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise IntakeValidationError(f"invalid JSON payload: {exc}") from exc
        if not isinstance(decoded, dict):
            raise IntakeValidationError("JSON body must be an object")
        return decoded

    def dispatch(
        self,
        method: str,
        raw_path: str,
        body_bytes: bytes = b"",
    ) -> tuple[int, dict[str, Any]]:
        """Dispatch an HTTP request to domain handlers and return (status_code, json_dict)."""
        parsed = urlparse(raw_path)
        path = parsed.path.rstrip("/") or "/"
        query = parse_qs(parsed.query)
        upper_method = method.upper()

        try:
            if upper_method == "GET" and path == "/healthz":
                status = self._coordinator.get_policy_status()
                return (
                    HTTPStatus.OK,
                    {
                        "status": "ok",
                        "service": "galv_knife_reduce",
                        "active_policy_version": status["active_policy"]["version"],
                    },
                )

            if upper_method == "GET" and path == "/routes":
                return (HTTPStatus.OK, {"routes": list(self.ROUTES)})

            if upper_method == "GET" and path == "/api/v1/galvanizing/policy":
                return (HTTPStatus.OK, self._coordinator.get_policy_status())

            if upper_method == "GET" and path == "/api/v1/galvanizing/audit":
                raw_limit = query.get("limit", ["50"])[0]
                try:
                    limit = max(1, min(500, int(raw_limit)))
                except ValueError as exc:
                    raise IntakeValidationError("limit must be an integer") from exc
                report = self._coordinator.get_audit_report(limit=limit)
                policy_filter = query.get("policy_version", [None])[0]
                if policy_filter is not None:
                    try:
                        pv = int(policy_filter)
                    except ValueError as exc:
                        raise IntakeValidationError("policy_version must be an integer") from exc
                    report["audit_rows"] = [
                        row for row in report["audit_rows"] if row["policy_version"] == pv
                    ]
                    report["effective_audit_rows"] = [
                        row for row in report["effective_audit_rows"] if row["policy_version"] == pv
                    ]
                if query.get("scope", ["all"])[0].lower() == "effective":
                    report["audit_rows"] = list(report["effective_audit_rows"])
                return (HTTPStatus.OK, report)

            if upper_method == "GET" and path == "/api/v1/galvanizing/adjustments":
                group_id = query.get("group_id", [None])[0]
                raw_limit = query.get("limit", ["50"])[0]
                try:
                    limit = max(1, min(500, int(raw_limit)))
                except ValueError as exc:
                    raise IntakeValidationError("limit must be an integer") from exc
                return (
                    HTTPStatus.OK,
                    self._coordinator.get_adjustment_report(group_id=group_id, limit=limit),
                )

            if upper_method == "POST" and path in (
                "/api/v1/galvanizing/adjust/settle",
                "/api/v1/galvanizing/reconcile",
                "/api/v1/galvanizing/coils/settle",
            ):
                payload = self._parse_json_body(body_bytes)
                group_id = payload.get("group_id") or payload.get("cohort_id")
                batch_id = payload.get("batch_id")
                reason = str(payload.get("reason", "http-manual-settle"))
                timing_policy = payload.get("timing_policy")
                return (
                    HTTPStatus.OK,
                    self._coordinator.settle_cohort(
                        group_id=str(group_id) if group_id else None,
                        batch_id=str(batch_id) if batch_id else None,
                        reason=reason,
                        timing_policy=timing_policy,
                    ),
                )

            if upper_method == "POST" and path == "/api/v1/galvanizing/coils":
                payload = self._parse_json_body(body_bytes)
                batch_id = str(payload.get("batch_id", "")).strip()
                if not batch_id:
                    raise IntakeValidationError("batch_id is required")
                if "watermark_ms" not in payload:
                    raise IntakeValidationError("watermark_ms is required")
                watermark_ms = int(payload["watermark_ms"])
                raw_frames = payload.get("frames")
                if not isinstance(raw_frames, list):
                    raise IntakeValidationError("frames must be a JSON array")
                frames = [CoilGaugeFrame.from_dict(item) for item in raw_frames]
                shard_id = str(payload.get("shard_id", "shard-0"))
                exp_ver = payload.get("expected_version")
                expected_version = int(exp_ver) if exp_ver is not None else None
                submit_kwargs: dict[str, Any] = {
                    key: payload[key] for key in self._SUBMIT_EXTRA_FIELDS if key in payload
                }
                result = self._coordinator.submit_coil_batch(
                    batch_id=batch_id,
                    frames=frames,
                    watermark_ms=watermark_ms,
                    shard_id=shard_id,
                    expected_version=expected_version,
                    **submit_kwargs,
                )
                return (HTTPStatus.OK, result)

            if upper_method == "POST" and path == "/api/v1/galvanizing/rollback":
                payload = self._parse_json_body(body_bytes)
                action = str(payload.get("action", "rollback")).strip().lower()
                if action == "publish":
                    active = self._coordinator.store.get_active_policy()
                    expected = int(payload.get("expected_version", active.version))
                    new_ver = int(payload.get("version", active.version + 1))
                    new_policy = GalvPolicyVersion(
                        version=new_ver,
                        policy_name=str(payload.get("policy_name", f"gi-policy-v{new_ver}")),
                        target_gsm=float(payload.get("target_gsm", active.target_gsm)),
                        baseline_offset_gsm=float(
                            payload.get("baseline_offset_gsm", active.baseline_offset_gsm)
                        ),
                        pressure_nominal_kpa=float(
                            payload.get("pressure_nominal_kpa", active.pressure_nominal_kpa)
                        ),
                        gap_nominal_mm=float(payload.get("gap_nominal_mm", active.gap_nominal_mm)),
                        dross_z_threshold=float(
                            payload.get("dross_z_threshold", active.dross_z_threshold)
                        ),
                        step_lr=float(payload.get("step_lr", active.step_lr)),
                        grad_clip=float(payload.get("grad_clip", active.grad_clip)),
                        decay_factor=float(payload.get("decay_factor", active.decay_factor)),
                        created_ts_ms=int(time.time() * 1000),
                    )
                    return (
                        HTTPStatus.OK,
                        self._coordinator.publish_policy(new_policy, expected_version=expected),
                    )

                if "target_version" not in payload:
                    raise IntakeValidationError("target_version is required for rollback")
                target_version = int(payload["target_version"])
                exp_ver = payload.get("expected_version")
                expected_version = int(exp_ver) if exp_ver is not None else None
                reason = str(payload.get("reason", "http-rollback"))
                res = self._coordinator.rollback_policy(
                    target_version=target_version,
                    expected_version=expected_version,
                    reason=reason,
                )
                return (HTTPStatus.OK, res)

            if upper_method == "POST" and path == "/api/v1/galvanizing/retract":
                payload = self._parse_json_body(body_bytes)
                batch_id = str(payload.get("batch_id", "")).strip()
                if not batch_id:
                    raise IntakeValidationError("batch_id is required")
                reason = str(payload.get("reason", "http-retract"))
                return (HTTPStatus.OK, self._coordinator.retract_batch(batch_id, reason=reason))

            return (
                HTTPStatus.NOT_FOUND,
                {"error": "not_found", "message": f"route {upper_method} {path} not found"},
            )
        except (IntakeValidationError, ValueError) as exc:
            return (HTTPStatus.BAD_REQUEST, {"error": "bad_request", "message": str(exc)})
        except (OptimisticVersionConflictError, StalePolicyVersionError) as exc:
            return (HTTPStatus.CONFLICT, {"error": "version_conflict", "message": str(exc)})
        except (PolicyNotFoundError, KeyError) as exc:
            return (HTTPStatus.NOT_FOUND, {"error": "resource_not_found", "message": str(exc)})


def create_http_server(
    app: GalvHTTPApplication,
    host: str = "127.0.0.1",
    port: int = 8000,
) -> ThreadingHTTPServer:
    """Create a stdlib ThreadingHTTPServer bound to a GalvHTTPApplication instance."""

    class _Handler(BaseHTTPRequestHandler):
        def _handle(self, method: str) -> None:
            content_len = int(self.headers.get("Content-Length", "0") or "0")
            body = self.rfile.read(content_len) if content_len > 0 else b""
            status_code, response_dict = app.dispatch(method, self.path, body)
            raw = json.dumps(response_dict, ensure_ascii=False).encode("utf-8")
            self.send_response(int(status_code))
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:
            self._handle("GET")

        def do_POST(self) -> None:
            self._handle("POST")

        def log_message(self, format: str, *args: Any) -> None:
            return

    return ThreadingHTTPServer((host, port), _Handler)
