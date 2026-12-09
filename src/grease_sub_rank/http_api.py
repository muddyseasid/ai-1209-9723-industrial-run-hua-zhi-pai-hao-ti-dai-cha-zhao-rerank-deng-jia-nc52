"""Standard-library HTTP API server and pure request dispatcher for grease_sub_rank."""

from __future__ import annotations

import json
import os
from dataclasses import asdict
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, Optional, Tuple
from urllib.parse import urlparse

from grease_sub_rank.grease_fuzz_bench.service import process_batch_pipeline
from grease_sub_rank.grease_rule_wal.contracts import RuleNotFoundError, VersionConflictError
from grease_sub_rank.grease_rule_wal.service import RuleLedgerStore
from grease_sub_rank.inspection_release.contracts import CoverageNotReadyError, ReleaseError, ReleaseNotFoundError
from grease_sub_rank.inspection_release.service import (
    InspectionReleaseCoordinator,
    release_outcome_to_payload,
    release_plan_to_payload,
    trial_report_to_payload,
)
from grease_sub_rank.lube_audit_check.service import AuditJournal, build_audit_overview
from grease_sub_rank.lube_query_batch.contracts import BatchValidationError

ROUTE_TABLE: Tuple[Dict[str, str], ...] = (
    {"method": "GET", "path": "/healthz", "summary": "Service health and active rule status"},
    {"method": "GET", "path": "/routes", "summary": "List registered HTTP endpoints"},
    {"method": "GET", "path": "/api/v1/grease/state", "summary": "Inspect active rule version, checkpoints, and frozen batches"},
    {"method": "POST", "path": "/api/v1/grease/batches", "summary": "Ingest, parity-verify, score, gate, and commit a grease substitute batch"},
    {"method": "POST", "path": "/api/v1/grease/policies/rollback", "summary": "Roll back active thickener/scaling rule version and freeze stale batches"},
    {"method": "GET", "path": "/api/v1/grease/audit", "summary": "Fetch reconciliation summary and audit journal"},
    {"method": "GET", "path": "/api/v1/grease/in-use-grades", "summary": "List grades currently in service whose inspection coverage gates release"},
    {"method": "GET", "path": "/api/v1/grease/releases", "summary": "List inspection-coverage-gated rule releases"},
    {"method": "POST", "path": "/api/v1/grease/releases", "summary": "Open a staged rule release plan with in-use grade coverage policy"},
    {"method": "GET", "path": "/api/v1/grease/releases/{release_id}", "summary": "Inspect one release plan and coverage report"},
    {"method": "POST", "path": "/api/v1/grease/releases/{release_id}/inspections", "summary": "Record a formal inspection batch (formal ledger only)"},
    {"method": "POST", "path": "/api/v1/grease/releases/{release_id}/evaluate", "summary": "Recompute coverage and auto-release when the policy is met"},
    {"method": "POST", "path": "/api/v1/grease/releases/{release_id}/release", "summary": "Activate the staged rule and regenerate board/alerts"},
    {"method": "POST", "path": "/api/v1/grease/releases/{release_id}/trial", "summary": "Run a read-only new-rule trial with batch-invariance and budget report"},
    {"method": "POST", "path": "/api/v1/grease/releases/{release_id}/board", "summary": "Materialize the replacement board and mix alerts under the release rule"},
    {"method": "GET", "path": "/api/v1/grease/releases/{release_id}/board", "summary": "Fetch the latest materialized replacement board"},
    {"method": "GET", "path": "/api/v1/grease/alerts", "summary": "List persisted mixing-ban alerts (optional release_id query)"},
    {"method": "POST", "path": "/api/v1/grease/inspections", "summary": "Flat alias: record a formal inspection batch"},
    {"method": "POST", "path": "/api/v1/grease/trials", "summary": "Flat alias: run a read-only new-rule trial"},
    {"method": "POST", "path": "/api/v1/grease/board", "summary": "Flat alias: materialize replacement board and alerts"},
    {"method": "GET", "path": "/api/v1/grease/board", "summary": "Flat alias: fetch the latest replacement board"},
    {"method": "POST", "path": "/api/v1/grease/release", "summary": "Flat alias: activate an inspection-gated release"},
    {"method": "POST", "path": "/api/v1/grease/policies/release", "summary": "Policy-style alias for release activation"},
)


class GreaseServiceContext:
    """Stateful application container bridging HTTP dispatch, WAL store, and audit journal."""

    def __init__(self, db_path: str = ":memory:") -> None:
        self.store = RuleLedgerStore(db_path=db_path)
        self.journal = AuditJournal(db_path=db_path)
        self.releases = InspectionReleaseCoordinator(self.store, journal=self.journal)

    def handle_request(
        self,
        method: str,
        raw_path: str,
        body: bytes = b"",
    ) -> Tuple[int, Dict[str, Any]]:
        """Dispatch an HTTP method and path directly to domain handlers."""
        path = urlparse(raw_path).path
        verb = method.upper()

        if verb == "GET" and path == "/healthz":
            rule = self.store.get_active_rule()
            return HTTPStatus.OK, {
                "status": "ok",
                "service": "grease_sub_rank",
                "active_rule_version": rule.version_id,
                "active_rule_tag": rule.rule_tag,
                "db_path": self.store.db_path,
            }

        if verb == "GET" and path == "/routes":
            return HTTPStatus.OK, {"routes": list(ROUTE_TABLE)}

        if verb == "GET" and path == "/api/v1/grease/state":
            return HTTPStatus.OK, self._build_state_payload()

        if verb == "GET" and path == "/api/v1/grease/audit":
            overview = build_audit_overview(self.store, self.journal)
            payload = asdict(overview)
            payload["frozen_batch_ids"] = list(overview.frozen_batch_ids)
            payload["recent_reports"] = [
                {
                    **asdict(rep),
                    "rejection_reasons": list(rep.rejection_reasons),
                }
                for rep in overview.recent_reports
            ]
            return HTTPStatus.OK, payload

        if verb == "POST" and path == "/api/v1/grease/batches":
            return self._handle_post_batch(body)

        if verb == "POST" and path == "/api/v1/grease/policies/rollback":
            return self._handle_post_rollback(body)

        if verb == "GET" and path == "/api/v1/grease/in-use-grades":
            grades = self.releases.list_in_use_grades()
            return HTTPStatus.OK, {"grades": [asdict(g) for g in grades]}

        if verb == "GET" and path == "/api/v1/grease/alerts":
            return self._handle_get_alerts(raw_path)

        # Alternative flat endpoint aliases for the release workflow.
        if verb == "POST" and path == "/api/v1/grease/inspections":
            return self._handle_flat_inspection(body)
        if verb == "POST" and path == "/api/v1/grease/trials":
            return self._handle_flat_trial(body)
        if verb == "POST" and path == "/api/v1/grease/board":
            return self._handle_flat_board(body)
        if verb == "GET" and path == "/api/v1/grease/board":
            return self._handle_flat_board_get(raw_path)
        if verb == "POST" and path in ("/api/v1/grease/release", "/api/v1/grease/policies/release"):
            return self._handle_flat_release(body)

        if verb == "GET" and path == "/api/v1/grease/releases":
            plans = self.releases.list_releases()
            return HTTPStatus.OK, {"releases": [release_plan_to_payload(p) for p in plans]}

        if verb == "POST" and path == "/api/v1/grease/releases":
            return self._handle_post_release(body)

        release_prefix = "/api/v1/grease/releases/"
        if path.startswith(release_prefix):
            return self._handle_release_subpath(verb, path, raw_path, body)

        return HTTPStatus.NOT_FOUND, {
            "error": "not_found",
            "method": verb,
            "path": path,
        }

    def _build_state_payload(self) -> Dict[str, Any]:
        active = self.store.get_active_rule()
        ckpt = self.store.load_latest_checkpoint(active.version_id)
        commits = self.store.list_commits(limit=20)
        plans = self.releases.list_releases()
        latest_plan = plans[-1] if plans else None
        return {
            "active_rule": {
                "version_id": active.version_id,
                "rule_tag": active.rule_tag,
                "decay_rate": active.decay_rate,
                "clip_norm": active.clip_norm,
                "parity_tol": active.parity_tol,
                "thickener_ban_matrix": {k: list(v) for k, v in active.thickener_ban_matrix.items()},
                "created_at": active.created_at,
            },
            "release_gate": (
                {
                    "release_id": latest_plan.release_id,
                    "target_version_id": latest_plan.rule_version_id,
                    "status": latest_plan.status,
                    "coverage_ratio": latest_plan.coverage.coverage_ratio,
                    "covered_grade_ids": list(latest_plan.coverage.covered_grade_ids),
                    "missing_grade_ids": list(latest_plan.coverage.missing_grade_ids),
                    "auto_release": latest_plan.auto_release,
                }
                if latest_plan is not None
                else None
            ),
            "in_use_grade_count": len(self.releases.list_in_use_grades()),
            "fenced_open_batches": self.store.list_fenced_open_batches(),
            "latest_checkpoint": (
                {
                    "snapshot_id": ckpt.snapshot_id,
                    "version_id": ckpt.version_id,
                    "step_index": ckpt.step_index,
                    "weights": list(ckpt.weights),
                    "accum_loss": ckpt.accum_loss,
                    "checksum": ckpt.checksum,
                }
                if ckpt is not None
                else None
            ),
            "frozen_batches": self.store.list_frozen_batches(),
            "recent_commits": [
                {
                    "commit_key": c.commit_key,
                    "batch_id": c.batch_id,
                    "version_id": c.version_id,
                    "status": c.status,
                    "item_count": c.item_count,
                    "checkpoint_hash": c.checkpoint_hash,
                }
                for c in commits
            ],
        }

    @staticmethod
    def _parse_json_body(body: bytes) -> Dict[str, Any]:
        if not body:
            raise BatchValidationError("Empty request body")
        try:
            parsed = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise BatchValidationError(f"Invalid JSON payload: {exc}") from exc
        if not isinstance(parsed, dict):
            raise BatchValidationError("JSON body must be an object")
        return parsed

    def _handle_post_batch(self, body: bytes) -> Tuple[int, Dict[str, Any]]:
        try:
            payload = self._parse_json_body(body)
            batch_id = str(payload.get("batch_id") or "").strip()
            commit_key = str(payload.get("commit_key") or f"ck-{batch_id}").strip()
            items = payload.get("items")
            if not batch_id or not isinstance(items, list) or not items:
                raise BatchValidationError("batch_id and non-empty items list are required")
            cutoff_ts = int(payload.get("cutoff_ts", 1760000000))
            micro_batch_size = int(payload.get("micro_batch_size", 7))
            expected_version_raw = payload.get("expected_version", payload.get("rule_version"))
            expected_version = int(expected_version_raw) if expected_version_raw is not None else None
            result = process_batch_pipeline(
                store=self.store,
                journal=self.journal,
                raw_items=items,
                batch_id=batch_id,
                commit_key=commit_key,
                cutoff_ts=cutoff_ts,
                micro_batch_size=micro_batch_size,
                expected_version=expected_version,
            )
            return HTTPStatus.OK, result
        except BatchValidationError as exc:
            return HTTPStatus.BAD_REQUEST, {"error": "validation_error", "detail": str(exc)}
        except VersionConflictError as exc:
            return HTTPStatus.CONFLICT, {"error": "version_conflict", "detail": str(exc)}

    def _handle_post_rollback(self, body: bytes) -> Tuple[int, Dict[str, Any]]:
        try:
            payload = self._parse_json_body(body)
            if "target_version" not in payload:
                raise BatchValidationError("target_version is required")
            target_version = int(payload["target_version"])
            reason = str(payload.get("reason") or "api_rollback").strip()
            outcome = self.store.rollback_to_version(target_version, reason=reason)
            frozen_audit = self.journal.freeze_for_rollback(outcome)
            return HTTPStatus.OK, {
                "previous_version": outcome.previous_version,
                "active_version": outcome.active_version,
                "invalidated_checkpoints": outcome.invalidated_checkpoints,
                "frozen_batches": list(outcome.frozen_batches),
                "frozen_audit_entries": frozen_audit,
                "reason": outcome.reason,
            }
        except BatchValidationError as exc:
            return HTTPStatus.BAD_REQUEST, {"error": "validation_error", "detail": str(exc)}
        except (TypeError, ValueError) as exc:
            return HTTPStatus.BAD_REQUEST, {"error": "invalid_target_version", "detail": str(exc)}
        except RuleNotFoundError as exc:
            return HTTPStatus.NOT_FOUND, {"error": "rule_not_found", "detail": str(exc)}
        except VersionConflictError as exc:
            return HTTPStatus.CONFLICT, {"error": "version_conflict", "detail": str(exc)}

    # -- Inspection-gated release endpoints ------------------------------------

    @staticmethod
    def _error_status(exc: Exception) -> Tuple[int, Dict[str, Any]]:
        if isinstance(exc, ReleaseNotFoundError):
            return HTTPStatus.NOT_FOUND, {"error": "release_not_found", "detail": str(exc)}
        if isinstance(exc, CoverageNotReadyError):
            return HTTPStatus.CONFLICT, {"error": "coverage_not_ready", "detail": str(exc)}
        if isinstance(exc, RuleNotFoundError):
            return HTTPStatus.NOT_FOUND, {"error": "rule_not_found", "detail": str(exc)}
        if isinstance(exc, VersionConflictError):
            return HTTPStatus.CONFLICT, {"error": "version_conflict", "detail": str(exc)}
        if isinstance(exc, BatchValidationError) or isinstance(exc, ValueError):
            return HTTPStatus.BAD_REQUEST, {"error": "validation_error", "detail": str(exc)}
        if isinstance(exc, ReleaseError):
            return HTTPStatus.CONFLICT, {"error": "release_error", "detail": str(exc)}
        return HTTPStatus.INTERNAL_SERVER_ERROR, {"error": "internal_error", "detail": str(exc)}

    def _handle_get_alerts(self, raw_path: str) -> Tuple[int, Dict[str, Any]]:
        try:
            query = urlparse(raw_path).query
            release_id: Optional[str] = None
            if query:
                for pair in query.split("&"):
                    if pair.startswith("release_id="):
                        release_id = pair.split("=", 1)[1] or None
            alerts = self.releases.list_alerts(release_id)
            return HTTPStatus.OK, {"alerts": [asdict(a) for a in alerts], "count": len(alerts)}
        except Exception as exc:  # noqa: BLE001 - uniform JSON error envelope
            return self._error_status(exc)

    def _handle_post_release(self, body: bytes) -> Tuple[int, Dict[str, Any]]:
        try:
            payload = self._parse_json_body(body)
            grades = payload.get("in_use_grades") or payload.get("grades") or []
            plan = self.releases.open_release(
                release_id=payload.get("release_id"),
                rule_version_id=payload.get("rule_version_id"),
                rule_tag=payload.get("rule_tag"),
                new_rule=payload.get("new_rule") or payload.get("rule"),
                in_use_grades=grades,
                min_coverage_ratio=float(payload.get("min_coverage_ratio", 1.0)),
                min_batches_per_grade=int(payload.get("min_batches_per_grade", 1)),
                count_statuses=payload.get("count_statuses"),
                auto_release=bool(payload.get("auto_release", True)),
                reason=str(payload.get("reason") or "api_open_release"),
            )
            return HTTPStatus.OK, {"release": release_plan_to_payload(plan)}
        except Exception as exc:  # noqa: BLE001 - uniform JSON error envelope
            return self._error_status(exc)

    def _resolve_release_id(self, payload: Dict[str, Any]) -> str:
        rid = payload.get("release_id")
        if rid:
            return str(rid)
        version = payload.get("rule_version_id") or payload.get("target_version")
        plans = self.releases.list_releases()
        if version is not None:
            for plan in reversed(plans):
                if plan.rule_version_id == int(version):
                    return plan.release_id
        if not plans:
            raise ReleaseError("No release plan exists; open one via POST /api/v1/grease/releases")
        return plans[-1].release_id

    def _handle_flat_inspection(self, body: bytes) -> Tuple[int, Dict[str, Any]]:
        try:
            payload = self._parse_json_body(body)
            release_id = self._resolve_release_id(payload)
            record = self.releases.submit_formal_inspection(
                grade_id=str(payload.get("grade_id") or ""),
                inspection_batch_id=payload.get("inspection_batch_id") or payload.get("batch_id"),
                release_id=release_id,
                rule_version_id=payload.get("rule_version_id"),
                status=str(payload.get("status") or "ACCEPTED"),
                sample_count=int(payload.get("sample_count", 1)),
                inspector=str(payload.get("inspector") or ""),
                result=payload.get("result"),
                grade=payload.get("grade"),
            )
            plan = self.releases.get_release(release_id)
            return HTTPStatus.OK, {"inspection_batch": asdict(record), "release": release_plan_to_payload(plan)}
        except Exception as exc:  # noqa: BLE001
            return self._error_status(exc)

    def _handle_flat_trial(self, body: bytes) -> Tuple[int, Dict[str, Any]]:
        try:
            payload = self._parse_json_body(body)
            items = payload.get("items")
            if not isinstance(items, list) or not items:
                raise BatchValidationError("trial requires a non-empty items list")
            release_id = payload.get("release_id") or self._resolve_release_id(payload)
            parsed_items = self._parse_optional_items(items)
            report = self.releases.run_trial(
                items=parsed_items,
                release_id=str(release_id),
                cutoff_ts=int(payload.get("cutoff_ts", 1760000000)),
                micro_batch_size=int(payload.get("micro_batch_size", 50)),
                seed=int(payload.get("seed", 42)),
                top_k=int(payload.get("top_k", 5)),
                budget=bool(payload.get("budget", False)),
                measure_memory=bool(payload.get("measure_memory", False)),
            )
            return HTTPStatus.OK, {"trial": trial_report_to_payload(report)}
        except Exception as exc:  # noqa: BLE001
            return self._error_status(exc)

    def _handle_flat_board(self, body: bytes) -> Tuple[int, Dict[str, Any]]:
        try:
            payload = self._parse_json_body(body)
            items = payload.get("items")
            if not isinstance(items, list) or not items:
                raise BatchValidationError("board requires a non-empty items list")
            release_id = self._resolve_release_id(payload)
            parsed_items = self._parse_optional_items(items)
            board = self.releases.build_board(
                str(release_id), parsed_items,
                cutoff_ts=int(payload.get("cutoff_ts", 1760000000)),
                micro_batch_size=int(payload.get("micro_batch_size", 50)),
                seed=int(payload.get("seed", 42)),
                top_k=int(payload.get("top_k", 5)),
            )
            from grease_sub_rank.inspection_release.service import board_to_payload

            return HTTPStatus.OK, {"release_id": str(release_id), "board": board_to_payload(board)}
        except Exception as exc:  # noqa: BLE001
            return self._error_status(exc)

    def _handle_flat_board_get(self, raw_path: str) -> Tuple[int, Dict[str, Any]]:
        try:
            query = urlparse(raw_path).query
            release_id = None
            for pair in query.split("&") if query else []:
                if pair.startswith("release_id="):
                    release_id = pair.split("=", 1)[1]
            if not release_id:
                plans = self.releases.list_releases()
                if not plans:
                    return HTTPStatus.OK, {"board": None}
                release_id = plans[-1].release_id
            board = self.releases.get_board(release_id)
            if board is None:
                row = self.store.get_release_plan(release_id)
                stored = json.loads(row.board_json) if row is not None and row.board_json else {}
                return HTTPStatus.OK, {"release_id": release_id, "board": stored or None}
            from grease_sub_rank.inspection_release.service import board_to_payload

            return HTTPStatus.OK, {"release_id": release_id, "board": board_to_payload(board)}
        except Exception as exc:  # noqa: BLE001
            return self._error_status(exc)

    def _handle_flat_release(self, body: bytes) -> Tuple[int, Dict[str, Any]]:
        try:
            payload = self._parse_json_body(body) if body else {}
            release_id = self._resolve_release_id(payload)
            items = self._parse_optional_items(payload.get("items"))
            outcome = self.releases.release(
                str(release_id),
                items=items,
                cutoff_ts=int(payload.get("cutoff_ts", 1760000000)),
                micro_batch_size=int(payload.get("micro_batch_size", 50)),
                seed=int(payload.get("seed", 42)),
                top_k=int(payload.get("top_k", 5)),
                force=bool(payload.get("force", False)),
                reason=payload.get("reason"),
            )
            return HTTPStatus.OK, {"outcome": release_outcome_to_payload(outcome)}
        except Exception as exc:  # noqa: BLE001
            return self._error_status(exc)

    def _handle_release_subpath(
        self, verb: str, path: str, raw_path: str, body: bytes,
    ) -> Tuple[int, Dict[str, Any]]:
        try:
            suffix = path[len("/api/v1/grease/releases/"):]
            parts = [p for p in suffix.split("/") if p]
            if not parts:
                plans = self.releases.list_releases()
                return HTTPStatus.OK, {"releases": [release_plan_to_payload(p) for p in plans]}
            release_id = parts[0]
            action = parts[1] if len(parts) > 1 else ""

            if verb == "GET" and not action:
                plan = self.releases.get_release(release_id)
                return HTTPStatus.OK, {"release": release_plan_to_payload(plan)}

            if verb == "GET" and action == "board":
                board = self.releases.get_board(release_id)
                if board is None:
                    row = self.store.get_release_plan(release_id)
                    stored = json.loads(row.board_json) if row is not None and row.board_json else {}
                    return HTTPStatus.OK, {"release_id": release_id, "board": stored or None}
                from grease_sub_rank.inspection_release.service import board_to_payload

                return HTTPStatus.OK, {"release_id": release_id, "board": board_to_payload(board)}

            payload = self._parse_json_body(body) if body else {}

            if verb == "POST" and action == "inspections":
                record = self.releases.submit_formal_inspection(
                    grade_id=str(payload.get("grade_id") or ""),
                    inspection_batch_id=payload.get("inspection_batch_id"),
                    release_id=release_id,
                    rule_version_id=payload.get("rule_version_id"),
                    status=str(payload.get("status") or "ACCEPTED"),
                    sample_count=int(payload.get("sample_count", 1)),
                    inspector=str(payload.get("inspector") or ""),
                    result=payload.get("result"),
                    grade=payload.get("grade"),
                )
                plan = self.releases.get_release(release_id)
                return HTTPStatus.OK, {
                    "inspection_batch": asdict(record),
                    "release": release_plan_to_payload(plan),
                }

            if verb == "POST" and action == "evaluate":
                plan = self.releases.evaluate_release(release_id)
                return HTTPStatus.OK, {"release": release_plan_to_payload(plan)}

            if verb == "POST" and action == "release":
                items = payload.get("items")
                parsed_items = self._parse_optional_items(items)
                outcome = self.releases.release(
                    release_id,
                    items=parsed_items,
                    cutoff_ts=int(payload.get("cutoff_ts", 1760000000)),
                    micro_batch_size=int(payload.get("micro_batch_size", 50)),
                    seed=int(payload.get("seed", 42)),
                    top_k=int(payload.get("top_k", 5)),
                    force=bool(payload.get("force", False)),
                    reason=payload.get("reason"),
                )
                return HTTPStatus.OK, {"outcome": release_outcome_to_payload(outcome)}

            if verb == "POST" and action == "trial":
                items = payload.get("items")
                if not isinstance(items, list) or not items:
                    raise BatchValidationError("trial requires a non-empty items list")
                parsed_items = self._parse_optional_items(items)
                want_budget = bool(payload.get("budget", True))
                report = self.releases.run_trial(
                    items=parsed_items,
                    release_id=release_id,
                    cutoff_ts=int(payload.get("cutoff_ts", 1760000000)),
                    micro_batch_size=int(payload.get("micro_batch_size", 50)),
                    seed=int(payload.get("seed", 42)),
                    top_k=int(payload.get("top_k", 5)),
                    budget=want_budget,
                    measure_memory=bool(payload.get("measure_memory", False)),
                )
                return HTTPStatus.OK, {"trial": trial_report_to_payload(report)}

            if verb == "POST" and action == "board":
                items = payload.get("items")
                if not isinstance(items, list) or not items:
                    raise BatchValidationError("board requires a non-empty items list")
                parsed_items = self._parse_optional_items(items)
                board = self.releases.build_board(
                    release_id,
                    parsed_items,
                    cutoff_ts=int(payload.get("cutoff_ts", 1760000000)),
                    micro_batch_size=int(payload.get("micro_batch_size", 50)),
                    seed=int(payload.get("seed", 42)),
                    top_k=int(payload.get("top_k", 5)),
                )
                from grease_sub_rank.inspection_release.service import board_to_payload

                return HTTPStatus.OK, {"release_id": release_id, "board": board_to_payload(board)}

            return HTTPStatus.NOT_FOUND, {"error": "not_found", "method": verb, "path": path}
        except Exception as exc:  # noqa: BLE001 - uniform JSON error envelope
            return self._error_status(exc)

    @staticmethod
    def _parse_optional_items(items: Any) -> list:
        """Parse raw candidate mappings into GreaseQueryCandidate instances."""
        from grease_sub_rank.lube_query_batch.service import parse_candidate_dict

        if items is None:
            return None
        if not isinstance(items, list):
            raise BatchValidationError("items must be a list")
        return [parse_candidate_dict(item) if isinstance(item, dict) else item for item in items]

    def close(self) -> None:
        """Close storage connections."""
        self.journal.close()
        self.store.close()


def create_http_server(
    host: str = "0.0.0.0",
    port: int = 8000,
    db_path: Optional[str] = None,
    quiet: bool = False,
) -> Tuple[ThreadingHTTPServer, GreaseServiceContext]:
    """Instantiate a ThreadingHTTPServer bound to the configured GreaseServiceContext."""
    resolved_db = db_path if db_path is not None else os.environ.get("GREASE_DB_PATH", ":memory:")
    ctx = GreaseServiceContext(db_path=resolved_db)

    class _Handler(BaseHTTPRequestHandler):
        def _write_json(self, status: int, payload: Dict[str, Any]) -> None:
            raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:
            status, payload = ctx.handle_request("GET", self.path)
            self._write_json(status, payload)

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0") or "0")
            body = self.rfile.read(length) if length > 0 else b""
            status, payload = ctx.handle_request("POST", self.path, body)
            self._write_json(status, payload)

        def log_message(self, fmt: str, *args: Any) -> None:
            if not quiet:
                super().log_message(fmt, *args)

    server = ThreadingHTTPServer((host, port), _Handler)
    return server, ctx
