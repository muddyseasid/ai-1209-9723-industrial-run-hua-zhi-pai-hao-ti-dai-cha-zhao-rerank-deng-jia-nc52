"""SQLite WAL implementation for grease rule versioning, checkpoints, and rollback."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, List, Mapping, Optional, Sequence, Tuple

from grease_sub_rank.grease_rule_wal.contracts import (
    DEFAULT_FEATURE_OFFSETS,
    DEFAULT_FEATURE_SCALES,
    DEFAULT_THICKENER_BANS,
    FENCED_OPEN_BATCH_STATUSES,
    OPEN_BATCH_OPEN,
    OPEN_BATCH_SETTLED,
    OPEN_BATCH_STALE_RELEASE,
    OPEN_BATCH_STALE_ROLLBACK,
    RELEASE_PENDING,
    ActivateVersionOutcome,
    CheckpointSnapshot,
    CommitReceipt,
    FormalInspectionBatchRecord,
    InUseGradeRecord,
    OpenBatchRecord,
    ReleaseAlertRecord,
    ReleasePlanRecord,
    RollbackOutcome,
    RuleNotFoundError,
    RuleSnapshot,
    StaleRuleBatchError,
    VersionConflictError,
)


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _checkpoint_digest(version_id: int, step_index: int, weights: Sequence[float], accum_loss: float) -> str:
    payload = {"v": version_id, "s": step_index, "w": [round(float(w), 12) for w in weights], "l": round(float(accum_loss), 12)}
    return hashlib.sha256(json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")).hexdigest()[:16]


class RuleLedgerStore:
    """Thread-safe SQLite WAL ledger for rule versions, checkpoints, and batch commits."""

    def __init__(self, db_path: str | Path = ":memory:") -> None:
        self.db_path = str(db_path)
        self._lock = threading.RLock()
        if self.db_path != ":memory:":
            Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(self.db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        with self._conn:
            if self.db_path != ":memory:":
                self._conn.execute("PRAGMA journal_mode=WAL;")
                self._conn.execute("PRAGMA synchronous=NORMAL;")
            self._conn.execute("PRAGMA foreign_keys=ON;")
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS rule_versions (
                    version_id INTEGER PRIMARY KEY AUTOINCREMENT, rule_tag TEXT NOT NULL,
                    feature_offsets_json TEXT NOT NULL, feature_scales_json TEXT NOT NULL,
                    thickener_ban_json TEXT NOT NULL, decay_rate REAL NOT NULL,
                    clip_norm REAL NOT NULL, parity_tol REAL NOT NULL,
                    is_active INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS checkpoint_snapshots (
                    snapshot_id INTEGER PRIMARY KEY AUTOINCREMENT, version_id INTEGER NOT NULL,
                    step_index INTEGER NOT NULL, weights_json TEXT NOT NULL, momentum_json TEXT NOT NULL,
                    accum_loss REAL NOT NULL, checksum TEXT NOT NULL, is_valid INTEGER NOT NULL DEFAULT 1,
                    created_at TEXT NOT NULL, FOREIGN KEY (version_id) REFERENCES rule_versions(version_id));
                CREATE TABLE IF NOT EXISTS batch_commits (
                    commit_key TEXT PRIMARY KEY, batch_id TEXT NOT NULL, version_id INTEGER NOT NULL,
                    status TEXT NOT NULL, item_count INTEGER NOT NULL, weight_sum REAL NOT NULL,
                    checkpoint_hash TEXT NOT NULL, created_at TEXT NOT NULL,
                    FOREIGN KEY (version_id) REFERENCES rule_versions(version_id));
                CREATE TABLE IF NOT EXISTS retracted_batches (
                    batch_id TEXT PRIMARY KEY, reason TEXT NOT NULL, retracted_at TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS policy_events (
                    event_id INTEGER PRIMARY KEY AUTOINCREMENT, event_type TEXT NOT NULL,
                    from_version INTEGER, to_version INTEGER, detail TEXT NOT NULL, created_at TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS in_use_grades (
                    grade_id TEXT PRIMARY KEY, grade_name TEXT NOT NULL DEFAULT '',
                    nlgi_shard TEXT NOT NULL DEFAULT 'NLGI-2', target_thickener TEXT NOT NULL DEFAULT 'lithium_complex',
                    critical INTEGER NOT NULL DEFAULT 0, registered_at TEXT NOT NULL, metadata_json TEXT NOT NULL DEFAULT '{}');
                CREATE TABLE IF NOT EXISTS inspection_batches (
                    inspection_batch_id TEXT PRIMARY KEY, grade_id TEXT NOT NULL, release_id TEXT NOT NULL DEFAULT '',
                    rule_version_id INTEGER NOT NULL, batch_status TEXT NOT NULL DEFAULT 'RECEIVED',
                    sample_count INTEGER NOT NULL DEFAULT 0, inspector TEXT NOT NULL DEFAULT '',
                    result_json TEXT NOT NULL DEFAULT '{}', submitted_at TEXT NOT NULL, received_at TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS release_plans (
                    release_id TEXT PRIMARY KEY, rule_version_id INTEGER NOT NULL,
                    policy_json TEXT NOT NULL, required_grades_json TEXT NOT NULL,
                    covered_grades_json TEXT NOT NULL DEFAULT '[]', coverage_ratio REAL NOT NULL DEFAULT 0.0,
                    status TEXT NOT NULL DEFAULT 'PENDING', auto_release INTEGER NOT NULL DEFAULT 1,
                    reason TEXT NOT NULL DEFAULT '', board_json TEXT NOT NULL DEFAULT '{}',
                    created_at TEXT NOT NULL, updated_at TEXT NOT NULL, released_at TEXT);
                CREATE TABLE IF NOT EXISTS release_alerts (
                    alert_id TEXT PRIMARY KEY, release_id TEXT NOT NULL, rule_version_id INTEGER NOT NULL,
                    severity TEXT NOT NULL, alert_code TEXT NOT NULL, query_id TEXT NOT NULL DEFAULT '',
                    grade_id TEXT NOT NULL DEFAULT '', target_thickener TEXT NOT NULL DEFAULT '',
                    candidate_thickener TEXT NOT NULL DEFAULT '', candidate_id TEXT NOT NULL DEFAULT '',
                    message TEXT NOT NULL DEFAULT '', is_new_ban INTEGER NOT NULL DEFAULT 0,
                    status TEXT NOT NULL DEFAULT 'OPEN', created_at TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS open_rule_batches (
                    batch_id TEXT PRIMARY KEY, commit_key TEXT NOT NULL DEFAULT '',
                    rule_version_id INTEGER NOT NULL, status TEXT NOT NULL DEFAULT 'OPEN',
                    opened_at TEXT NOT NULL, closed_at TEXT, detail TEXT NOT NULL DEFAULT '');
                """
            )
        if self._conn.execute("SELECT COUNT(*) FROM rule_versions").fetchone()[0] == 0:
            self._insert_rule_row("nlgi-baseline-v1", DEFAULT_FEATURE_OFFSETS, DEFAULT_FEATURE_SCALES, DEFAULT_THICKENER_BANS, 0.96, 5.0, 1e-9, True)

    def _insert_rule_row(
        self, rule_tag: str, offsets: Mapping[str, float], scales: Mapping[str, float],
        bans: Mapping[str, Iterable[str]], decay_rate: float, clip_norm: float, parity_tol: float, activate: bool,
    ) -> int:
        ban_clean = {k: sorted(set(v)) for k, v in bans.items()}
        with self._conn:
            if activate:
                self._conn.execute("UPDATE rule_versions SET is_active = 0")
            cur = self._conn.execute(
                "INSERT INTO rule_versions (rule_tag, feature_offsets_json, feature_scales_json, "
                "thickener_ban_json, decay_rate, clip_norm, parity_tol, is_active, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (rule_tag, json.dumps(dict(offsets), sort_keys=True), json.dumps(dict(scales), sort_keys=True),
                 json.dumps(ban_clean, sort_keys=True), float(decay_rate), float(clip_norm), float(parity_tol), int(activate), _utc_now()),
            )
            return int(cur.lastrowid)

    @staticmethod
    def _row_to_rule(row: sqlite3.Row) -> RuleSnapshot:
        return RuleSnapshot(
            version_id=int(row["version_id"]),
            rule_tag=str(row["rule_tag"]),
            feature_offsets={str(k): float(v) for k, v in json.loads(row["feature_offsets_json"]).items()},
            feature_scales={str(k): float(v) for k, v in json.loads(row["feature_scales_json"]).items()},
            thickener_ban_matrix={str(k): tuple(str(x) for x in v) for k, v in json.loads(row["thickener_ban_json"]).items()},
            decay_rate=float(row["decay_rate"]),
            clip_norm=float(row["clip_norm"]),
            parity_tol=float(row["parity_tol"]),
            is_active=bool(row["is_active"]),
            created_at=str(row["created_at"]),
        )

    def get_active_rule(self) -> RuleSnapshot:
        """Fetch the currently active rule snapshot."""
        with self._lock:
            row = self._conn.execute("SELECT * FROM rule_versions WHERE is_active = 1 ORDER BY version_id DESC LIMIT 1").fetchone()
            if row is None:
                raise RuleNotFoundError("No active grease rule version in ledger")
            return self._row_to_rule(row)

    def get_rule_version(self, version_id: int) -> RuleSnapshot:
        """Fetch a specific rule version snapshot by ID."""
        with self._lock:
            row = self._conn.execute("SELECT * FROM rule_versions WHERE version_id = ?", (int(version_id),)).fetchone()
            if row is None:
                raise RuleNotFoundError(f"Rule version {version_id} not found")
            return self._row_to_rule(row)

    def list_rule_versions(self) -> List[RuleSnapshot]:
        """List all persisted rule versions ordered by version_id ascending."""
        with self._lock:
            return [self._row_to_rule(r) for r in self._conn.execute("SELECT * FROM rule_versions ORDER BY version_id ASC").fetchall()]

    def _build_version_kwargs(
        self,
        cur: RuleSnapshot,
        feature_offsets: Optional[Mapping[str, float]],
        feature_scales: Optional[Mapping[str, float]],
        thickener_ban_matrix: Optional[Mapping[str, Iterable[str]]],
        decay_rate: Optional[float],
        clip_norm: Optional[float],
        parity_tol: Optional[float],
    ) -> Tuple[Mapping[str, float], Mapping[str, float], Mapping[str, Iterable[str]], float, float, float]:
        return (
            feature_offsets or cur.feature_offsets,
            feature_scales or cur.feature_scales,
            thickener_ban_matrix or cur.thickener_ban_matrix,
            decay_rate if decay_rate is not None else cur.decay_rate,
            clip_norm if clip_norm is not None else cur.clip_norm,
            parity_tol if parity_tol is not None else cur.parity_tol,
        )

    def publish_rule_version(
        self, rule_tag: str, expected_version: Optional[int] = None,
        feature_offsets: Optional[Mapping[str, float]] = None, feature_scales: Optional[Mapping[str, float]] = None,
        thickener_ban_matrix: Optional[Mapping[str, Iterable[str]]] = None, decay_rate: Optional[float] = None,
        clip_norm: Optional[float] = None, parity_tol: Optional[float] = None,
    ) -> RuleSnapshot:
        """Publish and activate a new rule version with optional optimistic version check."""
        with self._lock:
            cur = self.get_active_rule()
            if expected_version is not None and cur.version_id != expected_version:
                raise VersionConflictError(f"Expected active rule version {expected_version}, found {cur.version_id}")
            off, scale, bans, decay, clip, tol = self._build_version_kwargs(
                cur, feature_offsets, feature_scales, thickener_ban_matrix, decay_rate, clip_norm, parity_tol
            )
            new_id = self._insert_rule_row(rule_tag, off, scale, bans, decay, clip, tol, True)
            fenced = self._fence_open_batches_locked(new_id, OPEN_BATCH_STALE_RELEASE)
            with self._conn:
                self._conn.execute(
                    "INSERT INTO policy_events (event_type, from_version, to_version, detail, created_at) VALUES (?, ?, ?, ?, ?)",
                    ("PUBLISH", cur.version_id, new_id, f"Published {rule_tag}; fenced={','.join(fenced) or '-'}", _utc_now()),
                )
            return self.get_rule_version(new_id)

    def stage_rule_version(
        self, rule_tag: str, expected_version: Optional[int] = None,
        feature_offsets: Optional[Mapping[str, float]] = None, feature_scales: Optional[Mapping[str, float]] = None,
        thickener_ban_matrix: Optional[Mapping[str, Iterable[str]]] = None, decay_rate: Optional[float] = None,
        clip_norm: Optional[float] = None, parity_tol: Optional[float] = None,
    ) -> RuleSnapshot:
        """Persist a new rule version WITHOUT activating it (pending inspection-gated release).

        The currently active serving rule keeps governing the replacement board until
        :meth:`activate_rule_version` is called once inspection coverage is satisfied.
        """
        with self._lock:
            cur = self.get_active_rule()
            if expected_version is not None and cur.version_id != expected_version:
                raise VersionConflictError(f"Expected active rule version {expected_version}, found {cur.version_id}")
            off, scale, bans, decay, clip, tol = self._build_version_kwargs(
                cur, feature_offsets, feature_scales, thickener_ban_matrix, decay_rate, clip_norm, parity_tol
            )
            new_id = self._insert_rule_row(rule_tag, off, scale, bans, decay, clip, tol, False)
            with self._conn:
                self._conn.execute(
                    "INSERT INTO policy_events (event_type, from_version, to_version, detail, created_at) VALUES (?, ?, ?, ?, ?)",
                    ("STAGE", cur.version_id, new_id, f"Staged pending rule {rule_tag} awaiting inspection release", _utc_now()),
                )
            return self.get_rule_version(new_id)

    def _fence_open_batches_locked(self, active_version_id: int, status: str) -> List[str]:
        """Mark still-open batches bound to other versions as fenced; return their batch ids."""
        now = _utc_now()
        rows = self._conn.execute(
            "SELECT batch_id FROM open_rule_batches WHERE status = ? AND rule_version_id <> ? ORDER BY batch_id ASC",
            (OPEN_BATCH_OPEN, int(active_version_id)),
        ).fetchall()
        ids = [str(r["batch_id"]) for r in rows]
        if ids:
            self._conn.execute(
                "UPDATE open_rule_batches SET status = ?, closed_at = ? WHERE status = ? AND rule_version_id <> ?",
                (status, now, OPEN_BATCH_OPEN, int(active_version_id)),
            )
        return ids

    def activate_rule_version(self, version_id: int, reason: str = "inspection_coverage_release") -> ActivateVersionOutcome:
        """Activate a staged rule version (forward release) and reject unsettled old batches."""
        with self._lock:
            current = self.get_active_rule()
            target = self.get_rule_version(version_id)
            now = _utc_now()
            fenced = self._fence_open_batches_locked(target.version_id, OPEN_BATCH_STALE_RELEASE)
            with self._conn:
                self._conn.execute("UPDATE rule_versions SET is_active = 0")
                self._conn.execute("UPDATE rule_versions SET is_active = 1 WHERE version_id = ?", (target.version_id,))
                self._conn.execute(
                    "INSERT INTO policy_events (event_type, from_version, to_version, detail, created_at) VALUES (?, ?, ?, ?, ?)",
                    ("RELEASE", current.version_id, target.version_id,
                     f"{reason}; fenced_open_batches={','.join(fenced) or '-'}", now),
                )
            return ActivateVersionOutcome(current.version_id, target.version_id, tuple(fenced), "RELEASE", reason)

    # -- In-use grades, formal inspection ledger, and release plans -----------------

    def upsert_in_use_grade(
        self, grade_id: str, grade_name: str = "", nlgi_shard: str = "NLGI-2",
        target_thickener: str = "lithium_complex", critical: bool = False,
        metadata: Optional[Mapping[str, Any]] = None,
    ) -> InUseGradeRecord:
        """Register or update a grade currently in service that gates rule release."""
        gid = str(grade_id).strip()
        if not gid:
            raise ValueError("grade_id is required")
        now = _utc_now()
        meta = dict(metadata or {})
        with self._lock:
            existing = self._conn.execute("SELECT registered_at FROM in_use_grades WHERE grade_id = ?", (gid,)).fetchone()
            registered_at = str(existing["registered_at"]) if existing else now
            with self._conn:
                self._conn.execute(
                    "INSERT INTO in_use_grades (grade_id, grade_name, nlgi_shard, target_thickener, critical, registered_at, metadata_json) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT(grade_id) DO UPDATE SET grade_name=excluded.grade_name, "
                    "nlgi_shard=excluded.nlgi_shard, target_thickener=excluded.target_thickener, critical=excluded.critical, "
                    "metadata_json=excluded.metadata_json",
                    (gid, str(grade_name or gid), str(nlgi_shard), str(target_thickener), int(bool(critical)),
                     registered_at, json.dumps(meta, sort_keys=True)),
                )
            return InUseGradeRecord(
                gid, str(grade_name or gid), str(nlgi_shard), str(target_thickener), bool(critical),
                registered_at, meta,
            )

    def list_in_use_grades(self) -> List[InUseGradeRecord]:
        """List all registered in-use grades ordered by grade_id."""
        with self._lock:
            rows = self._conn.execute("SELECT * FROM in_use_grades ORDER BY grade_id ASC").fetchall()
            return [
                InUseGradeRecord(
                    str(r["grade_id"]), str(r["grade_name"]), str(r["nlgi_shard"]), str(r["target_thickener"]),
                    bool(r["critical"]), str(r["registered_at"]), json.loads(r["metadata_json"] or "{}"),
                )
                for r in rows
            ]

    def get_in_use_grade(self, grade_id: str) -> Optional[InUseGradeRecord]:
        """Fetch one in-use grade by id, or None when not registered."""
        with self._lock:
            r = self._conn.execute("SELECT * FROM in_use_grades WHERE grade_id = ?", (str(grade_id),)).fetchone()
            if r is None:
                return None
            return InUseGradeRecord(
                str(r["grade_id"]), str(r["grade_name"]), str(r["nlgi_shard"]), str(r["target_thickener"]),
                bool(r["critical"]), str(r["registered_at"]), json.loads(r["metadata_json"] or "{}"),
            )

    def record_inspection_batch(
        self, inspection_batch_id: str, grade_id: str, rule_version_id: int,
        release_id: str = "", status: str = "RECEIVED", sample_count: int = 1,
        inspector: str = "", result: Optional[Mapping[str, Any]] = None,
        submitted_at: Optional[str] = None,
    ) -> FormalInspectionBatchRecord:
        """Record a FORMAL inspection batch in the ledger (idempotent by inspection_batch_id).

        Trial calculations never call this method, so the formal ledger only ever contains
        real 送检批 evidence used for release coverage.
        """
        iid = str(inspection_batch_id).strip()
        if not iid:
            raise ValueError("inspection_batch_id is required")
        now = _utc_now()
        submitted = submitted_at or now
        payload = dict(result or {})
        with self._lock:
            existing = self._conn.execute(
                "SELECT * FROM inspection_batches WHERE inspection_batch_id = ?", (iid,)
            ).fetchone()
            if existing is not None:
                return FormalInspectionBatchRecord(
                    str(existing["inspection_batch_id"]), str(existing["grade_id"]), str(existing["release_id"]),
                    int(existing["rule_version_id"]), str(existing["batch_status"]), int(existing["sample_count"]),
                    str(existing["inspector"]), json.loads(existing["result_json"] or "{}"),
                    str(existing["submitted_at"]), str(existing["received_at"]), True,
                )
            with self._conn:
                self._conn.execute(
                    "INSERT INTO inspection_batches (inspection_batch_id, grade_id, release_id, rule_version_id, batch_status, "
                    "sample_count, inspector, result_json, submitted_at, received_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (iid, str(grade_id), str(release_id), int(rule_version_id), str(status), int(sample_count),
                     str(inspector), json.dumps(payload, sort_keys=True), submitted, now),
                )
            return FormalInspectionBatchRecord(
                iid, str(grade_id), str(release_id), int(rule_version_id), str(status), int(sample_count),
                str(inspector), payload, submitted, now, False,
            )

    def list_inspection_batches(
        self, release_id: Optional[str] = None, grade_id: Optional[str] = None, rule_version_id: Optional[int] = None,
    ) -> List[FormalInspectionBatchRecord]:
        """List formal inspection batches with optional release/grade/version filters."""
        clauses, params = [], []
        if release_id is not None:
            clauses.append("release_id = ?"); params.append(str(release_id))
        if grade_id is not None:
            clauses.append("grade_id = ?"); params.append(str(grade_id))
        if rule_version_id is not None:
            clauses.append("rule_version_id = ?"); params.append(int(rule_version_id))
        where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
        with self._lock:
            rows = self._conn.execute(
                f"SELECT * FROM inspection_batches{where} ORDER BY received_at ASC, inspection_batch_id ASC", params
            ).fetchall()
            return [
                FormalInspectionBatchRecord(
                    str(r["inspection_batch_id"]), str(r["grade_id"]), str(r["release_id"]),
                    int(r["rule_version_id"]), str(r["batch_status"]), int(r["sample_count"]),
                    str(r["inspector"]), json.loads(r["result_json"] or "{}"),
                    str(r["submitted_at"]), str(r["received_at"]), False,
                )
                for r in rows
            ]

    def create_release_plan_row(
        self, release_id: str, rule_version_id: int, policy: Mapping[str, Any],
        required_grade_ids: Sequence[str], auto_release: bool, reason: str = "",
    ) -> ReleasePlanRecord:
        """Persist a new release plan in PENDING state."""
        rid = str(release_id)
        now = _utc_now()
        with self._lock:
            if self._conn.execute("SELECT 1 FROM release_plans WHERE release_id = ?", (rid,)).fetchone() is not None:
                raise ValueError(f"Release plan {rid} already exists")
            with self._conn:
                self._conn.execute(
                    "INSERT INTO release_plans (release_id, rule_version_id, policy_json, required_grades_json, "
                    "covered_grades_json, coverage_ratio, status, auto_release, reason, board_json, created_at, updated_at) "
                    "VALUES (?, ?, ?, ?, '[]', 0.0, ?, ?, ?, '{}', ?, ?)",
                    (rid, int(rule_version_id), json.dumps(dict(policy), sort_keys=True),
                     json.dumps(tuple(str(g) for g in required_grade_ids)), RELEASE_PENDING, int(bool(auto_release)),
                     str(reason), now, now),
                )
            return self.get_release_plan(rid)  # type: ignore[return-value]

    def get_release_plan(self, release_id: str) -> Optional[ReleasePlanRecord]:
        """Fetch one release plan record."""
        with self._lock:
            r = self._conn.execute("SELECT * FROM release_plans WHERE release_id = ?", (str(release_id),)).fetchone()
            return self._row_to_release_plan(r) if r is not None else None

    def list_release_plans(self) -> List[ReleasePlanRecord]:
        """List all release plans ordered by creation order."""
        with self._lock:
            rows = self._conn.execute("SELECT * FROM release_plans ORDER BY rowid ASC").fetchall()
            return [self._row_to_release_plan(r) for r in rows]

    @staticmethod
    def _row_to_release_plan(r: sqlite3.Row) -> ReleasePlanRecord:
        return ReleasePlanRecord(
            release_id=str(r["release_id"]), rule_version_id=int(r["rule_version_id"]),
            policy_json=str(r["policy_json"]),
            required_grade_ids=tuple(str(x) for x in json.loads(r["required_grades_json"])),
            covered_grade_ids=tuple(str(x) for x in json.loads(r["covered_grades_json"])),
            coverage_ratio=float(r["coverage_ratio"]), status=str(r["status"]),
            auto_release=bool(r["auto_release"]), reason=str(r["reason"]), board_json=str(r["board_json"]),
            created_at=str(r["created_at"]), updated_at=str(r["updated_at"]),
            released_at=str(r["released_at"]) if r["released_at"] is not None else None,
        )

    def update_release_plan_coverage(
        self, release_id: str, status: str, covered_grade_ids: Sequence[str], coverage_ratio: float,
    ) -> Optional[ReleasePlanRecord]:
        """Persist recomputed coverage and lifecycle status."""
        now = _utc_now()
        with self._lock:
            with self._conn:
                self._conn.execute(
                    "UPDATE release_plans SET status = ?, covered_grades_json = ?, coverage_ratio = ?, updated_at = ? "
                    "WHERE release_id = ?",
                    (str(status), json.dumps(tuple(str(g) for g in covered_grade_ids)), float(coverage_ratio), now, str(release_id)),
                )
            return self.get_release_plan(release_id)

    def mark_release_released(self, release_id: str, covered_grade_ids: Sequence[str], coverage_ratio: float) -> Optional[ReleasePlanRecord]:
        """Mark a release plan RELEASED with the final coverage snapshot."""
        now = _utc_now()
        with self._lock:
            with self._conn:
                self._conn.execute(
                    "UPDATE release_plans SET status = ?, covered_grades_json = ?, coverage_ratio = ?, updated_at = ?, "
                    "released_at = ? WHERE release_id = ?",
                    ("RELEASED", json.dumps(tuple(str(g) for g in covered_grade_ids)), float(coverage_ratio), now, now, str(release_id)),
                )
            return self.get_release_plan(release_id)

    def save_release_board(self, release_id: str, board_payload: Mapping[str, Any]) -> None:
        """Persist the latest materialized replacement board JSON for a release."""
        with self._lock:
            with self._conn:
                self._conn.execute(
                    "UPDATE release_plans SET board_json = ?, updated_at = ? WHERE release_id = ?",
                    (json.dumps(dict(board_payload), sort_keys=True, ensure_ascii=False), _utc_now(), str(release_id)),
                )

    def replace_release_alerts(self, release_id: str, alerts: Sequence[Mapping[str, Any]]) -> int:
        """Replace all alerts of a release with the newly computed rule-version alert set."""
        now = _utc_now()
        with self._lock:
            with self._conn:
                self._conn.execute("DELETE FROM release_alerts WHERE release_id = ?", (str(release_id),))
                for a in alerts:
                    self._conn.execute(
                        "INSERT INTO release_alerts (alert_id, release_id, rule_version_id, severity, alert_code, query_id, "
                        "grade_id, target_thickener, candidate_thickener, candidate_id, message, is_new_ban, status, created_at) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        (
                            str(a["alert_id"]), str(release_id), int(a["rule_version_id"]), str(a.get("severity", "MEDIUM")),
                            str(a.get("alert_code", "THICKENER_MIX_BANNED")), str(a.get("query_id", "")), str(a.get("grade_id", "")),
                            str(a.get("target_thickener", "")), str(a.get("candidate_thickener", "")),
                            str(a.get("candidate_id", "")), str(a.get("message", "")), int(bool(a.get("is_new_ban", False))),
                            str(a.get("status", "OPEN")), now,
                        ),
                    )
            return len(alerts)

    def list_release_alerts(self, release_id: Optional[str] = None) -> List[ReleaseAlertRecord]:
        """List persisted alerts, optionally filtered by release."""
        sql = "SELECT * FROM release_alerts"
        params: Tuple[Any, ...] = ()
        if release_id is not None:
            sql += " WHERE release_id = ?"
            params = (str(release_id),)
        sql += " ORDER BY CAST(severity AS TEXT), alert_id ASC"
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
            return [
                ReleaseAlertRecord(
                    str(r["alert_id"]), str(r["release_id"]), int(r["rule_version_id"]), str(r["severity"]),
                    str(r["alert_code"]), str(r["query_id"]), str(r["grade_id"]), str(r["target_thickener"]),
                    str(r["candidate_thickener"]), str(r["candidate_id"]), str(r["message"]), bool(r["is_new_ban"]),
                    str(r["status"]), str(r["created_at"]),
                )
                for r in rows
            ]

    # -- Open (unsettled) rule-batch tracking and version-switch fencing -----------

    def register_open_batch(
        self, batch_id: str, commit_key: str = "", rule_version_id: Optional[int] = None, detail: str = "",
    ) -> OpenBatchRecord:
        """Register an in-flight batch bound to a rule version.

        Re-registering an existing batch returns the stored record unchanged; a batch that
        was already fenced by a version switch is rejected immediately (resubmission guard).
        """
        bid = str(batch_id).strip()
        if not bid:
            raise ValueError("batch_id is required")
        with self._lock:
            existing = self._conn.execute("SELECT * FROM open_rule_batches WHERE batch_id = ?", (bid,)).fetchone()
            if existing is not None:
                record = self._row_to_open_batch(existing)
                if record.status in FENCED_OPEN_BATCH_STATUSES:
                    raise StaleRuleBatchError(
                        f"未结旧规则批次 {bid} 已随换版拒收（状态 {record.status}，规则 v{record.rule_version_id}）；"
                        "迟到批次与重投均不再受理"
                    )
                return record
            version_id = int(rule_version_id) if rule_version_id is not None else self.get_active_rule().version_id
            now = _utc_now()
            with self._conn:
                self._conn.execute(
                    "INSERT INTO open_rule_batches (batch_id, commit_key, rule_version_id, status, opened_at, closed_at, detail) "
                    "VALUES (?, ?, ?, ?, ?, NULL, ?)",
                    (bid, str(commit_key or f"ck-{bid}"), version_id, OPEN_BATCH_OPEN, now, str(detail)),
                )
            row = self._conn.execute("SELECT * FROM open_rule_batches WHERE batch_id = ?", (bid,)).fetchone()
            return self._row_to_open_batch(row)

    def settle_open_batch(self, batch_id: str) -> Optional[OpenBatchRecord]:
        """Mark an open batch settled after a successful committed commit."""
        with self._lock:
            row = self._conn.execute("SELECT * FROM open_rule_batches WHERE batch_id = ?", (str(batch_id),)).fetchone()
            if row is None:
                return None
            if str(row["status"]) == OPEN_BATCH_OPEN:
                with self._conn:
                    self._conn.execute(
                        "UPDATE open_rule_batches SET status = ?, closed_at = ? WHERE batch_id = ?",
                        (OPEN_BATCH_SETTLED, _utc_now(), str(batch_id)),
                    )
                row = self._conn.execute("SELECT * FROM open_rule_batches WHERE batch_id = ?", (str(batch_id),)).fetchone()
            return self._row_to_open_batch(row)

    def get_open_batch(self, batch_id: str) -> Optional[OpenBatchRecord]:
        """Fetch an open-batch tracking record."""
        with self._lock:
            row = self._conn.execute("SELECT * FROM open_rule_batches WHERE batch_id = ?", (str(batch_id),)).fetchone()
            return self._row_to_open_batch(row) if row is not None else None

    @staticmethod
    def _row_to_open_batch(r: sqlite3.Row) -> OpenBatchRecord:
        return OpenBatchRecord(
            batch_id=str(r["batch_id"]), commit_key=str(r["commit_key"]), rule_version_id=int(r["rule_version_id"]),
            status=str(r["status"]), opened_at=str(r["opened_at"]),
            closed_at=str(r["closed_at"]) if r["closed_at"] is not None else None, detail=str(r["detail"]),
        )

    def guard_unsettled_old_batch(
        self, batch_id: Optional[str] = None, commit_key: Optional[str] = None, rule_version_id: Optional[int] = None,
    ) -> None:
        """Reject late arrival or resubmission of an unsettled batch bound to a superseded version.

        Already-committed (settled) batches remain idempotently replayable through the
        commit key path; only 未结 (open/fenced) old batches are refused here.
        """
        with self._lock:
            active = self.get_active_rule()
            row = None
            if batch_id:
                row = self._conn.execute("SELECT * FROM open_rule_batches WHERE batch_id = ?", (str(batch_id),)).fetchone()
            if row is None and commit_key:
                row = self._conn.execute(
                    "SELECT * FROM open_rule_batches WHERE commit_key = ? ORDER BY opened_at ASC LIMIT 1", (str(commit_key),)
                ).fetchone()
            if row is not None and str(row["status"]) in FENCED_OPEN_BATCH_STATUSES:
                raise StaleRuleBatchError(
                    f"旧规则未结批次 {row['batch_id']}（rule v{row['rule_version_id']}）在换版后迟到/重投，一律拒收"
                )
            if rule_version_id is not None and int(rule_version_id) != active.version_id:
                settled = False
                if commit_key:
                    settled = bool(self._conn.execute(
                        "SELECT 1 FROM batch_commits WHERE commit_key = ? AND status = 'COMMITTED' LIMIT 1", (str(commit_key),)
                    ).fetchone())
                if not settled and batch_id:
                    settled = bool(self._conn.execute(
                        "SELECT 1 FROM batch_commits WHERE batch_id = ? AND status = 'COMMITTED' LIMIT 1", (str(batch_id),)
                    ).fetchone())
                if not settled:
                    raise StaleRuleBatchError(
                        f"批次声明旧规则版本 v{int(rule_version_id)}，当前活跃版本为 v{active.version_id}；"
                        "未结旧规则批次换版后迟到或重投均拒收"
                    )

    def list_fenced_open_batches(self) -> List[str]:
        """Return batch ids currently fenced as stale open batches."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT batch_id FROM open_rule_batches WHERE status IN (?, ?, ?) ORDER BY batch_id ASC",
                FENCED_OPEN_BATCH_STATUSES,
            ).fetchall()
            return [str(r["batch_id"]) for r in rows]

    def save_checkpoint(self, version_id: int, step_index: int, weights: Sequence[float], momentum: Sequence[float], accum_loss: float) -> CheckpointSnapshot:
        """Persist a training/ranking checkpoint bound to the active rule version."""
        with self._lock:
            active = self.get_active_rule()
            if int(version_id) != active.version_id:
                raise VersionConflictError(f"Stale checkpoint version {version_id}; active is {active.version_id}")
            checksum = _checkpoint_digest(version_id, step_index, weights, accum_loss)
            now = _utc_now()
            with self._conn:
                cur = self._conn.execute(
                    "INSERT INTO checkpoint_snapshots (version_id, step_index, weights_json, momentum_json, accum_loss, checksum, is_valid, created_at) VALUES (?, ?, ?, ?, ?, ?, 1, ?)",
                    (int(version_id), int(step_index), json.dumps([float(x) for x in weights]), json.dumps([float(x) for x in momentum]), float(accum_loss), checksum, now),
                )
            return CheckpointSnapshot(int(cur.lastrowid), int(version_id), int(step_index), tuple(float(x) for x in weights), tuple(float(x) for x in momentum), float(accum_loss), checksum, True, now)

    def load_latest_checkpoint(self, version_id: Optional[int] = None) -> Optional[CheckpointSnapshot]:
        """Load the latest valid checkpoint matching the active or requested version."""
        with self._lock:
            target = int(version_id) if version_id is not None else self.get_active_rule().version_id
            row = self._conn.execute("SELECT * FROM checkpoint_snapshots WHERE version_id = ? AND is_valid = 1 ORDER BY snapshot_id DESC LIMIT 1", (target,)).fetchone()
            if row is None:
                return None
            return CheckpointSnapshot(
                int(row["snapshot_id"]), int(row["version_id"]), int(row["step_index"]),
                tuple(float(x) for x in json.loads(row["weights_json"])),
                tuple(float(x) for x in json.loads(row["momentum_json"])),
                float(row["accum_loss"]), str(row["checksum"]), bool(row["is_valid"]), str(row["created_at"]),
            )

    def commit_batch_idempotent(
        self, commit_key: str, batch_id: str, expected_version: int, status: str,
        item_count: int, weight_sum: float, checkpoint_hash: str,
    ) -> CommitReceipt:
        """Commit batch result idempotently using optimistic version locking."""
        with self._lock:
            row = self._conn.execute("SELECT * FROM batch_commits WHERE commit_key = ?", (commit_key,)).fetchone()
            if row is not None:
                return CommitReceipt(str(row["commit_key"]), str(row["batch_id"]), int(row["version_id"]), str(row["status"]), int(row["item_count"]), float(row["weight_sum"]), str(row["checkpoint_hash"]), True, str(row["created_at"]))
            open_row = self._conn.execute(
                "SELECT status FROM open_rule_batches WHERE batch_id = ? OR commit_key = ? ORDER BY rowid ASC LIMIT 1",
                (batch_id, commit_key),
            ).fetchone()
            if open_row is not None and str(open_row["status"]) in FENCED_OPEN_BATCH_STATUSES:
                raise StaleRuleBatchError(
                    f"未结旧规则批次 {batch_id} 已随换版拒收（状态 {open_row['status']}）；迟到批次与重投均不再受理"
                )
            if self._conn.execute("SELECT 1 FROM retracted_batches WHERE batch_id = ?", (batch_id,)).fetchone() is not None:
                raise VersionConflictError(f"Batch {batch_id} has been retracted and frozen")
            active = self.get_active_rule()
            if int(expected_version) != active.version_id:
                raise VersionConflictError(f"Stale rule version {expected_version}; active is {active.version_id}")
            now = _utc_now()
            with self._conn:
                self._conn.execute(
                    "INSERT INTO batch_commits (commit_key, batch_id, version_id, status, item_count, weight_sum, checkpoint_hash, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (commit_key, batch_id, active.version_id, status, int(item_count), float(weight_sum), checkpoint_hash, now),
                )
            return CommitReceipt(commit_key, batch_id, active.version_id, status, int(item_count), float(weight_sum), checkpoint_hash, False, now)

    def rollback_to_version(self, target_version_id: int, reason: str = "policy_rollback") -> RollbackOutcome:
        """Roll back active rule version, invalidate newer checkpoints, and freeze stale batches."""
        with self._lock:
            current = self.get_active_rule()
            target = self.get_rule_version(target_version_id)
            with self._conn:
                self._conn.execute("UPDATE rule_versions SET is_active = 0")
                self._conn.execute("UPDATE rule_versions SET is_active = 1 WHERE version_id = ?", (target.version_id,))
                cur_ckpt = self._conn.execute("UPDATE checkpoint_snapshots SET is_valid = 0 WHERE version_id > ?", (target.version_id,))
                stale_rows = self._conn.execute("SELECT DISTINCT batch_id FROM batch_commits WHERE version_id > ? AND status = 'COMMITTED'", (target.version_id,)).fetchall()
                frozen_ids = tuple(sorted(str(r["batch_id"]) for r in stale_rows))
                self._conn.execute("UPDATE batch_commits SET status = 'FROZEN_ROLLBACK' WHERE version_id > ? AND status = 'COMMITTED'", (target.version_id,))
                self._fence_open_batches_locked(target.version_id, OPEN_BATCH_STALE_ROLLBACK)
                self._conn.execute("INSERT INTO policy_events (event_type, from_version, to_version, detail, created_at) VALUES (?, ?, ?, ?, ?)", ("ROLLBACK", current.version_id, target.version_id, reason, _utc_now()))
            return RollbackOutcome(current.version_id, target.version_id, int(cur_ckpt.rowcount or 0), frozen_ids, reason)

    def retract_late_batch(self, batch_id: str, reason: str = "late_retraction") -> Tuple[str, int]:
        """Retract a late-arriving batch and freeze any committed records for it."""
        with self._lock:
            now = _utc_now()
            with self._conn:
                self._conn.execute("INSERT OR REPLACE INTO retracted_batches (batch_id, reason, retracted_at) VALUES (?, ?, ?)", (batch_id, reason, now))
                cur = self._conn.execute("UPDATE batch_commits SET status = 'RETRACTED' WHERE batch_id = ?", (batch_id,))
                self._conn.execute("INSERT INTO policy_events (event_type, from_version, to_version, detail, created_at) VALUES (?, NULL, NULL, ?, ?)", ("RETRACT", f"{batch_id}:{reason}", now))
            return batch_id, int(cur.rowcount or 0)

    def is_batch_frozen(self, batch_id: str) -> bool:
        """Check whether a batch is retracted or frozen due to rule rollback."""
        with self._lock:
            return bool(
                self._conn.execute("SELECT 1 FROM retracted_batches WHERE batch_id = ?", (batch_id,)).fetchone()
                or self._conn.execute("SELECT 1 FROM batch_commits WHERE batch_id = ? AND status IN ('FROZEN_ROLLBACK', 'RETRACTED')", (batch_id,)).fetchone()
            )

    def list_frozen_batches(self) -> List[str]:
        """Return sorted list of batch_ids that are retracted or frozen by rollback."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT batch_id FROM retracted_batches UNION SELECT batch_id FROM batch_commits WHERE status IN ('FROZEN_ROLLBACK', 'RETRACTED') ORDER BY batch_id ASC"
            ).fetchall()
            return [str(r["batch_id"]) for r in rows]

    def list_commits(self, limit: int = 50) -> List[CommitReceipt]:
        """List recent batch commit receipts from the WAL ledger."""
        with self._lock:
            rows = self._conn.execute("SELECT * FROM batch_commits ORDER BY rowid DESC LIMIT ?", (int(limit),)).fetchall()
            return [CommitReceipt(str(r["commit_key"]), str(r["batch_id"]), int(r["version_id"]), str(r["status"]), int(r["item_count"]), float(r["weight_sum"]), str(r["checkpoint_hash"]), False, str(r["created_at"])) for r in rows]

    def close(self) -> None:
        """Close underlying SQLite connection cleanly."""
        with self._lock:
            self._conn.close()
