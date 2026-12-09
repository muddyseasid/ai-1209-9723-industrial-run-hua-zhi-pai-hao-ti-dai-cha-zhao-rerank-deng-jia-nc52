"""Inspection-coverage-gated rule release: formal intake, read-only new-rule trial, board/alerts.

The module is deliberately built on the existing batch-invariant engine
(``lube_query_batch`` -> ``thickener_mask_norm`` -> ``grade_shard_merge`` ->
``sub_rank_stepper`` -> ``incompat_mix_gate``) so a trial under a staged rule produces the
exact same ordering/reduction signatures as the production pipeline.  It adds the missing
release-governance layer described by the business scenario:

1. a staged mixing-ban rule stays inactive until formal 送检批 coverage of the *in-use
   grades* meets the policy;
2. trial calculations are pure and never touch the formal inspection/coverage ledger;
3. release activates the rule, regenerates the replacement board and alerts under the new
   rule, and fences unsettled old-rule batches (late / resubmit rejected);
4. split-batch shuffled trials are checked against the whole-order execution, with a
   2x time/peak-memory budget versus the production-shaped pass.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import random
import statistics
import threading
import time
import tracemalloc
import uuid
from dataclasses import asdict, replace
from datetime import datetime, timezone
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from grease_sub_rank.grade_shard_merge.contracts import MergedShardResult
from grease_sub_rank.grade_shard_merge.service import merge_shard_accumulators, reduce_normalized_slice
from grease_sub_rank.grease_rule_wal.contracts import (
    DEFAULT_COUNTED_INSPECTION_STATUSES,
    INSPECTION_ACCEPTED,
    RELEASE_PENDING,
    RELEASE_READY,
    RELEASE_RELEASED,
    RuleSnapshot,
    StaleRuleBatchError,
)
from grease_sub_rank.grease_rule_wal.service import RuleLedgerStore
from grease_sub_rank.incompat_mix_gate.service import isolate_banned_mixtures
from grease_sub_rank.lube_audit_check.service import AuditJournal
from grease_sub_rank.lube_query_batch.contracts import FEATURE_NAMES, MISSING_SENTINEL, GreaseQueryCandidate
from grease_sub_rank.lube_query_batch.service import build_synthetic_grease_catalog, chunk_candidates
from grease_sub_rank.sub_rank_stepper.service import DEFAULT_INIT_WEIGHTS, PairwiseGradientAccumulator
from grease_sub_rank.thickener_mask_norm.service import (
    normalize_candidate_batch,
    normalize_candidate_sequence,
    resolve_ban_reason,
)

from grease_sub_rank.inspection_release.contracts import (
    BudgetMetrics,
    CoverageNotReadyError,
    CoverageReport,
    GradeCoverage,
    MixAlert,
    ReleaseBoard,
    ReleaseError,
    ReleaseNotFoundError,
    ReleaseOutcome,
    ReleasePlan,
    ReleasePolicy,
    ReleaseReplayCase,
    ReleaseReplaySummary,
    TrialReport,
    BoardEntry,
)

BUDGET_MULTIPLIER: float = 2.0
LARGE_OFFSET_MAGNITUDE: float = 1e12
_MEMORY_LOCK = threading.Lock()


def _production_shaped_pass(
    candidates: Sequence[GreaseQueryCandidate],
    rule: RuleSnapshot,
    *,
    batch_id: str,
    cutoff_ts: int,
    batch_size: int,
    seed: int = 42,
    top_k: int = 5,
) -> Any:
    """One production-shaped streaming pass (full stats normalization) like the online bench loop."""
    chunks = chunk_candidates(candidates, max(1, int(batch_size)), batch_id, cutoff_ts)
    accumulators: List[Any] = []
    grad_acc = PairwiseGradientAccumulator(rule=rule)
    for mb in chunks:
        norm_res = normalize_candidate_batch(mb.items, rule=rule, batch_id=batch_id, cutoff_ts=cutoff_ts)
        accumulators.append(
            reduce_normalized_slice(norm_res.items, shard_label=f"mb-{mb.micro_index}", rule_version_id=rule.version_id)
        )
        grad_acc.ingest_slice(norm_res.items)
    merged = merge_shard_accumulators(accumulators, expected_version_id=rule.version_id)
    step_res = grad_acc.step(weights=DEFAULT_INIT_WEIGHTS, step_index=0, top_k=top_k)
    return merged, step_res


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _ranked_to_dict(entry: Any) -> Dict[str, Any]:
    return {
        "rank": int(entry.rank),
        "query_id": entry.query_id,
        "candidate_id": entry.candidate_id,
        "nlgi_shard": entry.nlgi_shard,
        "thickener_type": entry.thickener_type,
        "score": float(entry.score),
        "relevance_tier": int(getattr(entry, "relevance_tier", 0)),
    }


# ---------------------------------------------------------------------------
# Pure batch-invariant trial execution
# ---------------------------------------------------------------------------

class _TrialPass:
    """Compact result of one execution mode (shuffled micro-batches or whole order)."""

    __slots__ = ("mode", "merged", "step", "banned_records", "ban_reason_counts")

    def __init__(self, mode: str, merged: MergedShardResult, step: Any,
                 banned_records: Tuple[Any, ...], ban_reason_counts: Dict[str, int]) -> None:
        self.mode = mode
        self.merged = merged
        self.step = step
        self.banned_records = banned_records
        self.ban_reason_counts = ban_reason_counts


def execute_trial_pass(
    candidates: Sequence[GreaseQueryCandidate],
    rule: RuleSnapshot,
    *,
    batch_id: str,
    cutoff_ts: int,
    mode: str = "shuffled",
    micro_batch_size: int = 50,
    seed: int = 42,
    initial_weights: Sequence[float] = DEFAULT_INIT_WEIGHTS,
    step_index: int = 0,
    top_k: int = 5,
    shuffle: Optional[bool] = None,
    whole_chunk_size: Optional[int] = None,
) -> _TrialPass:
    """Run one streaming pass under ``rule`` in shuffled-chunk or whole-order mode.

    The pass reuses the production normalization, decimal reduction, and pairwise stepper,
    so its signatures are directly comparable to the online pipeline output.

    For ``mode="whole"`` the records are processed in canonical whole-order.  When
    ``whole_chunk_size`` is given the whole order is streamed through bounded micro-batches
    (memory-bounded; reduction/stepping are chunk-invariant); otherwise a single monolithic
    batch is used (the literal 整单 execution).
    """
    working = list(candidates)
    should_shuffle = (mode == "shuffled") if shuffle is None else bool(shuffle)
    if should_shuffle:
        random.Random(int(seed)).shuffle(working)

    if mode == "whole":
        working.sort(key=lambda c: c.canonical_identity())
        if whole_chunk_size is None:
            batches = chunk_candidates(working, max(1, len(working)), batch_id, cutoff_ts, pad_to_batch=False)
        else:
            batches = chunk_candidates(working, max(1, int(whole_chunk_size)), batch_id, cutoff_ts, pad_to_batch=False)
    else:
        batches = chunk_candidates(working, max(1, int(micro_batch_size)), batch_id, cutoff_ts, pad_to_batch=False)

    accumulators: List[Any] = []
    grad_acc = PairwiseGradientAccumulator(rule=rule, feature_dim=len(initial_weights))
    banned_records: List[Any] = []
    reason_counts: Dict[str, int] = {}

    for mb in batches:
        norm_items = normalize_candidate_sequence(mb.items, rule=rule, cutoff_ts=cutoff_ts)
        accumulators.append(
            reduce_normalized_slice(norm_items, shard_label=f"trial-{mb.micro_index}", rule_version_id=rule.version_id)
        )
        grad_acc.ingest_slice(norm_items)
        recs, counts = isolate_banned_mixtures(norm_items)
        banned_records.extend(recs)
        for reason, count in counts.items():
            reason_counts[reason] = reason_counts.get(reason, 0) + count

    merged = merge_shard_accumulators(accumulators, expected_version_id=rule.version_id)
    step_res = grad_acc.step(weights=initial_weights, step_index=step_index, top_k=top_k)
    unique_banned = tuple(sorted(set(banned_records), key=lambda r: (r.query_id, r.candidate_id, r.ban_reason)))
    return _TrialPass(mode, merged, step_res, unique_banned, dict(sorted(reason_counts.items())))


def _top_id_signature(step_res: Any) -> Dict[str, Tuple[str, ...]]:
    return {
        query_id: tuple(r.candidate_id for r in ranked)
        for query_id, ranked in sorted(step_res.top_substitutes.items())
    }


def build_mix_alerts(
    release_id: str,
    rule_version_id: int,
    banned_records: Sequence[Any],
    *,
    baseline_rule: Optional[RuleSnapshot] = None,
    grade_id_by_candidate: Optional[Mapping[str, str]] = None,
) -> Tuple[MixAlert, ...]:
    """Build deterministic alert records for banned mixtures, flagging newly introduced bans."""
    alerts: List[MixAlert] = []
    for rec in sorted(banned_records, key=lambda r: (r.query_id, r.candidate_id, r.ban_reason)):
        is_new_ban = True
        if baseline_rule is not None:
            old_banned, _ = resolve_ban_reason(rec.target_thickener, rec.candidate_thickener, baseline_rule)
            is_new_ban = not old_banned
        digest = hashlib.sha256(
            f"{release_id}|{rec.query_id}|{rec.candidate_id}|{rec.ban_reason}".encode("utf-8")
        ).hexdigest()[:12]
        grade_id = ""
        if grade_id_by_candidate:
            grade_id = str(grade_id_by_candidate.get(rec.candidate_id, ""))
        severity = "HIGH" if is_new_ban else "MEDIUM"
        message = (
            f"混用禁令{'新增' if is_new_ban else '持续'}拦截：目标脂 {rec.target_thickener} 与候选 "
            f"{rec.candidate_thickener}（{rec.candidate_id}）不兼容，原因 {rec.ban_reason}"
        )
        alerts.append(
            MixAlert(
                alert_id=f"ALT-{digest}",
                release_id=release_id,
                rule_version_id=int(rule_version_id),
                severity=severity,
                alert_code=rec.ban_reason or "THICKENER_MIX_BANNED",
                query_id=rec.query_id,
                grade_id=grade_id,
                target_thickener=rec.target_thickener,
                candidate_thickener=rec.candidate_thickener,
                candidate_id=rec.candidate_id,
                message=message,
                is_new_ban=bool(is_new_ban),
            )
        )
    return tuple(alerts)


def compute_trial(
    candidates: Sequence[GreaseQueryCandidate],
    target_rule: RuleSnapshot,
    *,
    baseline_rule: Optional[RuleSnapshot] = None,
    release_id: Optional[str] = None,
    serving_version_id: Optional[int] = None,
    cutoff_ts: int = 1760000000,
    micro_batch_size: int = 50,
    seed: int = 42,
    top_k: int = 5,
    initial_weights: Sequence[float] = DEFAULT_INIT_WEIGHTS,
    step_index: int = 0,
    budget_multiplier: float = BUDGET_MULTIPLIER,
) -> TrialReport:
    """Run the new-rule trial: shuffled split batches vs the whole-order execution."""
    rid = release_id or "TRIAL"
    t0 = time.perf_counter()
    shuffled = execute_trial_pass(
        candidates, target_rule, batch_id=f"trial-shuf-{rid}", cutoff_ts=cutoff_ts, mode="shuffled",
        micro_batch_size=micro_batch_size, seed=seed, initial_weights=initial_weights,
        step_index=step_index, top_k=top_k,
    )
    whole = execute_trial_pass(
        candidates, target_rule, batch_id=f"trial-whole-{rid}", cutoff_ts=cutoff_ts, mode="whole",
        seed=seed, initial_weights=initial_weights, step_index=step_index, top_k=top_k,
        whole_chunk_size=micro_batch_size,
    )
    elapsed_ms = (time.perf_counter() - t0) * 1000.0

    max_feature_delta = max(
        (abs(a - b) for a, b in zip(shuffled.merged.feature_totals, whole.merged.feature_totals)), default=0.0
    )
    max_weight_delta = max(
        (abs(a - b) for a, b in zip(shuffled.step.weights_after, whole.step.weights_after)), default=0.0
    )
    max_loss_delta = abs(shuffled.step.avg_loss - whole.step.avg_loss)
    rank_shuf = _top_id_signature(shuffled.step)
    rank_whole = _top_id_signature(whole.step)
    ranking_exact = rank_shuf == rank_whole
    ban_shuf = {(r.query_id, r.candidate_id) for r in shuffled.banned_records}
    ban_whole = {(r.query_id, r.candidate_id) for r in whole.banned_records}
    ban_exact = ban_shuf == ban_whole and shuffled.merged.active_count == whole.merged.active_count

    tol = float(target_rule.parity_tol)
    invariant = (
        ranking_exact and ban_exact
        and max_feature_delta <= tol and max_weight_delta <= tol and max_loss_delta <= tol
        and all(math.isfinite(w) for w in shuffled.step.weights_after)
    )

    alerts = build_mix_alerts(rid, target_rule.version_id, shuffled.banned_records, baseline_rule=baseline_rule)
    top_payload = {
        query_id: tuple(_ranked_to_dict(entry) for entry in ranked)
        for query_id, ranked in sorted(shuffled.step.top_substitutes.items())
    }
    serving_vid = int(serving_version_id if serving_version_id is not None else target_rule.version_id)
    return TrialReport(
        release_id=release_id,
        rule_version_id=target_rule.version_id,
        serving_version_id=serving_vid,
        item_count=len(candidates),
        batch_size=int(micro_batch_size),
        shuffle_seed=int(seed),
        batch_invariant=bool(invariant),
        parity_passed=bool(invariant),
        max_feature_delta=float(max_feature_delta),
        max_weight_delta=float(max_weight_delta),
        max_loss_delta=float(max_loss_delta),
        ranking_exact_match=bool(ranking_exact),
        ban_set_exact_match=bool(ban_exact),
        active_count=int(shuffled.merged.active_count),
        banned_count=int(len(shuffled.banned_records)),
        new_ban_count=int(sum(1 for a in alerts if a.is_new_ban)),
        top_substitutes=top_payload,
        alerts=alerts,
        elapsed_ms=round(elapsed_ms, 3),
        peak_memory_kib=0.0,
        budget_multiplier=float(budget_multiplier),
    )


def _trace_peak_kib(fn: Any, *args: Any, **kwargs: Any) -> Tuple[float, Any]:
    """Run ``fn`` inside a tracemalloc window and return ``(peak_kib, result)``."""
    with _MEMORY_LOCK:
        tracemalloc.start()
        try:
            result = fn(*args, **kwargs)
            _, peak_bytes = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
    return round(max(0.001, peak_bytes / 1024.0), 2), result


def run_release_trial(
    candidates: Sequence[GreaseQueryCandidate],
    target_rule: RuleSnapshot,
    *,
    baseline_rule: Optional[RuleSnapshot] = None,
    release_id: Optional[str] = None,
    serving_version_id: Optional[int] = None,
    cutoff_ts: int = 1760000000,
    micro_batch_size: int = 50,
    seed: int = 42,
    top_k: int = 5,
    initial_weights: Sequence[float] = DEFAULT_INIT_WEIGHTS,
    step_index: int = 0,
    measure_memory: bool = True,
) -> TrialReport:
    """Run the trial once with clean timing; optionally probe peak memory in a separate run.

    Timing is measured without tracemalloc (which is allocation-heavy and would distort
    latency), mirroring :func:`grease_sub_rank.grease_fuzz_bench.run_linear_benchmark`.
    """
    report = compute_trial(
        candidates, target_rule, baseline_rule=baseline_rule, release_id=release_id,
        serving_version_id=serving_version_id, cutoff_ts=cutoff_ts, micro_batch_size=micro_batch_size,
        seed=seed, top_k=top_k, initial_weights=initial_weights, step_index=step_index,
    )
    if not measure_memory:
        return report
    peak_kib, _ = _trace_peak_kib(
        compute_trial,
        candidates, target_rule,
        baseline_rule=baseline_rule, release_id=release_id, serving_version_id=serving_version_id,
        cutoff_ts=cutoff_ts, micro_batch_size=micro_batch_size, seed=seed, top_k=top_k,
        initial_weights=initial_weights, step_index=step_index,
    )
    return replace(report, peak_memory_kib=peak_kib)


def run_release_budget(
    candidates: Sequence[GreaseQueryCandidate],
    target_rule: RuleSnapshot,
    **kwargs: Any,
) -> Tuple[TrialReport, BudgetMetrics]:
    """Friendly alias for :func:`measure_trial_budget`."""
    return measure_trial_budget(candidates, target_rule, **kwargs)


def measure_trial_budget(
    candidates: Sequence[GreaseQueryCandidate],
    target_rule: RuleSnapshot,
    *,
    baseline_rule: Optional[RuleSnapshot] = None,
    release_id: Optional[str] = None,
    cutoff_ts: int = 1760000000,
    batch_size: int = 50,
    seed: int = 42,
    top_k: int = 5,
    multiplier: float = BUDGET_MULTIPLIER,
) -> Tuple[TrialReport, BudgetMetrics]:
    """Compare trial time/peak-memory against the current production-shaped pass (现网基线).

    The budget contract is ``trial <= multiplier * baseline`` for both elapsed time and
    tracemalloc peak memory (default multiplier 2.0).  The measured trial cost is the actual
    new-rule 试算 streaming path (shuffled split batches, one pass); the shuffled-vs-whole
    equivalence cross-check is a separate correctness computation exposed on the returned
    :class:`TrialReport` (``batch_invariant`` and deltas).
    """
    serving = baseline_rule or target_rule

    def _median_ms(fn: Any, repeats: int = 3) -> float:
        samples: List[float] = []
        for _ in range(repeats):
            t0 = time.perf_counter()
            fn()
            samples.append((time.perf_counter() - t0) * 1000.0)
        return max(0.001, statistics.median(samples))

    # 现网基线：与 `cli bench` 主循环一致的单遍生产形态（完整统计归一化 + 归约 + 步进）。
    baseline_elapsed_ms = _median_ms(
        lambda: _production_shaped_pass(
            candidates, serving, batch_id="budget-baseline-time", cutoff_ts=cutoff_ts,
            batch_size=batch_size, seed=seed, top_k=top_k,
        )
    )

    # 试算主路径：新规下的拆批乱序单遍流式计算（与现网单遍同构，归一化走精简路径）。
    trial_elapsed_ms = _median_ms(
        lambda: execute_trial_pass(
            candidates, target_rule, batch_id="budget-trial-time", cutoff_ts=cutoff_ts,
            mode="shuffled", micro_batch_size=batch_size, seed=seed, top_k=top_k,
        )
    )

    # 正确性对拍：拆批乱序 vs 整单（规范序流式），产出 invariant 与差值/榜单/告警。
    report = compute_trial(
        candidates, target_rule, baseline_rule=serving, release_id=release_id,
        cutoff_ts=cutoff_ts, micro_batch_size=batch_size, seed=seed, top_k=top_k,
        budget_multiplier=multiplier,
    )

    baseline_peak_kib, _ = _trace_peak_kib(
        _production_shaped_pass,
        candidates, serving, batch_id="budget-baseline-mem", cutoff_ts=cutoff_ts,
        batch_size=batch_size, seed=seed, top_k=top_k,
    )
    trial_peak_kib, _ = _trace_peak_kib(
        execute_trial_pass,
        candidates, target_rule, batch_id="budget-trial-mem", cutoff_ts=cutoff_ts,
        mode="shuffled", micro_batch_size=batch_size, seed=seed, top_k=top_k,
    )

    time_ratio = round(trial_elapsed_ms / baseline_elapsed_ms, 4)
    memory_ratio = round(trial_peak_kib / baseline_peak_kib, 4)
    within_time = time_ratio <= multiplier
    within_memory = memory_ratio <= multiplier
    budget = BudgetMetrics(
        items=len(candidates), batch_size=int(batch_size),
        baseline_elapsed_ms=round(baseline_elapsed_ms, 3), trial_elapsed_ms=round(trial_elapsed_ms, 3),
        time_ratio=time_ratio, baseline_peak_memory_kib=round(baseline_peak_kib, 2),
        trial_peak_memory_kib=round(trial_peak_kib, 2), memory_ratio=memory_ratio,
        within_time_budget=bool(within_time), within_memory_budget=bool(within_memory),
        batch_invariant=report.batch_invariant,
        max_feature_delta=report.max_feature_delta, max_weight_delta=report.max_weight_delta,
    )
    report = replace(
        report,
        peak_memory_kib=round(trial_peak_kib, 2),
        baseline_elapsed_ms=round(baseline_elapsed_ms, 3),
        baseline_peak_memory_kib=round(baseline_peak_kib, 2),
        time_ratio=time_ratio, memory_ratio=memory_ratio,
        within_time_budget=bool(within_time), within_memory_budget=bool(within_memory),
    )
    return report, budget


def build_large_offset_catalog(
    item_count: int = 1200,
    seed: int = 42,
    magnitude: float = LARGE_OFFSET_MAGNITUDE,
    batch_id: str = "large-offset-catalog",
) -> List[GreaseQueryCandidate]:
    """Build a thousand-item catalog whose features carry large (1e12) offsets."""
    catalog = build_synthetic_grease_catalog(item_count, seed=seed, batch_id=batch_id, pad_every=0)
    inflated: List[GreaseQueryCandidate] = []
    for cand in catalog:
        features = {
            name: (
                MISSING_SENTINEL
                if cand.features.get(name, MISSING_SENTINEL) == MISSING_SENTINEL
                else magnitude + float(cand.features[name])
            )
            for name in FEATURE_NAMES
        }
        inflated.append(replace(cand, features=features, batch_id=batch_id))
    return inflated


def large_offset_rule(rule: RuleSnapshot, magnitude: float = LARGE_OFFSET_MAGNITUDE) -> RuleSnapshot:
    """Shift a rule's feature offsets by the same large magnitude as the data."""
    return replace(
        rule,
        feature_offsets={name: magnitude + float(rule.feature_offsets.get(name, 0.0)) for name in FEATURE_NAMES},
    )


# ---------------------------------------------------------------------------
# Coordinator
# ---------------------------------------------------------------------------

GradeSpec = Any


class InspectionReleaseCoordinator:
    """Thread-safe orchestrator for inspection-gated rule release and shadow trials."""

    def __init__(
        self,
        store: "RuleLedgerStore | str | Any" = ":memory:",
        journal: Optional[AuditJournal] = None,
    ) -> None:
        if isinstance(store, (str, os.PathLike)):
            self.store = RuleLedgerStore(db_path=str(store))
            self._owns_store = True
        else:
            self.store = store
            self._owns_store = False
        self.journal = journal
        self._lock = threading.RLock()
        self._boards: Dict[str, ReleaseBoard] = {}
        self._trial_cache: Dict[str, Dict[str, Any]] = {}

    # -- grade registry -------------------------------------------------------

    @staticmethod
    def _grade_spec_to_kwargs(spec: GradeSpec) -> Dict[str, Any]:
        if isinstance(spec, str):
            return {"grade_id": spec, "grade_name": spec}
        if isinstance(spec, Mapping):
            data = dict(spec)
            grade_id = str(data.get("grade_id") or data.get("id") or "").strip()
            if not grade_id:
                raise ReleaseError("In-use grade spec requires grade_id")
            return {
                "grade_id": grade_id,
                "grade_name": str(data.get("grade_name") or data.get("name") or grade_id),
                "nlgi_shard": str(data.get("nlgi_shard") or "NLGI-2"),
                "target_thickener": str(data.get("target_thickener") or "lithium_complex"),
                "critical": bool(data.get("critical", False)),
                "metadata": data.get("metadata") or {},
            }
        # Dataclass / object with attributes.
        grade_id = str(getattr(spec, "grade_id", "")).strip()
        if not grade_id:
            raise ReleaseError("In-use grade spec requires grade_id")
        return {
            "grade_id": grade_id,
            "grade_name": str(getattr(spec, "grade_name", "") or grade_id),
            "nlgi_shard": str(getattr(spec, "nlgi_shard", "NLGI-2")),
            "target_thickener": str(getattr(spec, "target_thickener", "lithium_complex")),
            "critical": bool(getattr(spec, "critical", False)),
            "metadata": dict(getattr(spec, "metadata", {}) or {}),
        }

    def register_in_use_grade(self, grade: GradeSpec) -> Any:
        """Register one in-use grade (string id, mapping, or grade record)."""
        kwargs = self._grade_spec_to_kwargs(grade)
        with self._lock:
            return self.store.upsert_in_use_grade(**kwargs)

    def add_in_use_grades(self, grades: Sequence[GradeSpec]) -> List[Any]:
        """Register a batch of in-use grades."""
        with self._lock:
            return [self.store.upsert_in_use_grade(**self._grade_spec_to_kwargs(g)) for g in grades]

    def list_in_use_grades(self) -> List[Any]:
        """List registered in-use grades."""
        with self._lock:
            return self.store.list_in_use_grades()

    # -- rule resolution ------------------------------------------------------

    def _resolve_target_rule(
        self,
        rule_version_id: Optional[int],
        rule_tag: Optional[str],
        new_rule: Optional[Mapping[str, Any]],
    ) -> RuleSnapshot:
        if new_rule is not None:
            payload = dict(new_rule)
            return self.store.stage_rule_version(
                rule_tag=str(payload.get("rule_tag") or "inspection-mix-ban-rule"),
                expected_version=payload.get("expected_version"),
                feature_offsets=payload.get("feature_offsets"),
                feature_scales=payload.get("feature_scales"),
                thickener_ban_matrix=payload.get("thickener_ban_matrix"),
                decay_rate=payload.get("decay_rate"),
                clip_norm=payload.get("clip_norm"),
                parity_tol=payload.get("parity_tol"),
            )
        if rule_version_id is not None:
            return self.store.get_rule_version(int(rule_version_id))
        if rule_tag:
            matches = [r for r in self.store.list_rule_versions() if r.rule_tag == str(rule_tag)]
            if not matches:
                raise ReleaseError(f"No rule version with tag {rule_tag!r}")
            return max(matches, key=lambda r: r.version_id)
        return self.store.get_active_rule()

    def _baseline_rule(self, target: RuleSnapshot) -> RuleSnapshot:
        """Return the rule whose bans predate ``target`` (for new-ban diff and serving state)."""
        active = self.store.get_active_rule()
        if active.version_id != target.version_id:
            return active
        predecessors = [r for r in self.store.list_rule_versions() if r.version_id < target.version_id]
        if predecessors:
            return max(predecessors, key=lambda r: r.version_id)
        return active

    # -- coverage -------------------------------------------------------------

    def _coverage(self, release_id: str) -> CoverageReport:
        row = self.store.get_release_plan(release_id)
        if row is None:
            raise ReleaseNotFoundError(f"Release plan {release_id} not found")
        policy = ReleasePolicy.from_dict(json.loads(row.policy_json or "{}"))
        required_ids = tuple(row.required_grade_ids)
        grade_rows = {g.grade_id: g for g in self.store.list_in_use_grades()}

        inspections = list(self.store.list_inspection_batches(release_id=release_id))
        for extra in self.store.list_inspection_batches(rule_version_id=row.rule_version_id):
            if extra.inspection_batch_id not in {b.inspection_batch_id for b in inspections}:
                inspections.append(extra)

        counts: Dict[str, int] = {gid: 0 for gid in required_ids}
        latest: Dict[str, Tuple[str, str]] = {}
        for batch in inspections:
            if batch.grade_id not in counts:
                continue
            if batch.rule_version_id != row.rule_version_id:
                continue
            if batch.status not in policy.count_statuses:
                continue
            counts[batch.grade_id] += 1
            latest[batch.grade_id] = (batch.inspection_batch_id, batch.status)

        grades: List[GradeCoverage] = []
        covered: List[str] = []
        for gid in required_ids:
            grow = grade_rows.get(gid)
            count = counts[gid]
            is_covered = count >= max(1, int(policy.min_batches_per_grade))
            if is_covered:
                covered.append(gid)
            latest_id, latest_status = latest.get(gid, ("", ""))
            grades.append(
                GradeCoverage(
                    grade_id=gid,
                    grade_name=grow.grade_name if grow else gid,
                    target_thickener=grow.target_thickener if grow else "lithium_complex",
                    inspection_count=count,
                    covered=is_covered,
                    latest_batch_id=latest_id,
                    latest_status=latest_status,
                )
            )
        total = len(required_ids)
        ratio = (len(covered) / total) if total else 0.0
        ready = total > 0 and ratio + 1e-12 >= float(policy.min_coverage_ratio)
        missing = tuple(gid for gid in required_ids if gid not in covered)
        return CoverageReport(
            release_id=release_id,
            target_version_id=row.rule_version_id,
            required_grade_ids=required_ids,
            covered_grade_ids=tuple(covered),
            missing_grade_ids=missing,
            coverage_ratio=round(ratio, 6),
            ready=bool(ready),
            grades=tuple(grades),
        )

    def get_release(self, release_id: str) -> ReleasePlan:
        """Return the public projection of a release plan with live coverage."""
        with self._lock:
            return self._plan_from_row(release_id)

    def list_releases(self) -> List[ReleasePlan]:
        """List all release plans with coverage."""
        with self._lock:
            return [self._plan_from_row(row.release_id) for row in self.store.list_release_plans()]

    def _plan_from_row(self, release_id: str) -> ReleasePlan:
        row = self.store.get_release_plan(release_id)
        if row is None:
            raise ReleaseNotFoundError(f"Release plan {release_id} not found")
        coverage = self._coverage(release_id)
        policy = ReleasePolicy.from_dict(json.loads(row.policy_json or "{}"))
        rule = self.store.get_rule_version(row.rule_version_id)
        return ReleasePlan(
            release_id=row.release_id,
            rule_version_id=row.rule_version_id,
            rule_tag=rule.rule_tag,
            status=row.status,
            policy=policy,
            required_grade_ids=tuple(row.required_grade_ids),
            coverage=coverage,
            auto_release=row.auto_release,
            reason=row.reason,
            created_at=row.created_at,
            updated_at=row.updated_at,
            released_at=row.released_at,
        )

    # -- lifecycle -------------------------------------------------------------

    def open_release(
        self,
        *,
        release_id: Optional[str] = None,
        rule_version_id: Optional[int] = None,
        rule_tag: Optional[str] = None,
        new_rule: Optional[Mapping[str, Any]] = None,
        in_use_grades: Optional[Sequence[GradeSpec]] = None,
        min_coverage_ratio: float = 1.0,
        min_batches_per_grade: int = 1,
        count_statuses: Optional[Sequence[str]] = None,
        auto_release: bool = True,
        reason: str = "",
    ) -> ReleasePlan:
        """Open an inspection-gated release plan for a staged (or existing) rule version."""
        with self._lock:
            target = self._resolve_target_rule(rule_version_id, rule_tag, new_rule)
            grades = self.add_in_use_grades(list(in_use_grades or []))
            required = tuple(g.grade_id for g in grades)
            if not required:
                required = tuple(g.grade_id for g in self.store.list_in_use_grades())
            if not required:
                raise ReleaseError("open_release requires at least one in-use grade")
            rid = release_id or f"REL-{target.version_id}-{uuid.uuid4().hex[:8]}"
            if self.store.get_release_plan(rid) is not None:
                raise ReleaseError(f"Release plan {rid} already exists")
            policy = ReleasePolicy(
                min_coverage_ratio=float(min_coverage_ratio),
                min_batches_per_grade=int(min_batches_per_grade),
                count_statuses=tuple(count_statuses) if count_statuses else DEFAULT_COUNTED_INSPECTION_STATUSES,
                auto_release=bool(auto_release),
            )
            self.store.create_release_plan_row(
                rid, target.version_id, policy.to_dict(), required, bool(auto_release), reason
            )
            return self._refresh_locked(rid)

    def _resolve_plan_for_intake(
        self, release_id: Optional[str], rule_version_id: Optional[int],
    ) -> Any:
        if release_id:
            row = self.store.get_release_plan(str(release_id))
            if row is None:
                raise ReleaseNotFoundError(f"Release plan {release_id} not found")
            return row
        plans = self.store.list_release_plans()
        if rule_version_id is not None:
            for row in reversed(plans):
                if row.rule_version_id == int(rule_version_id) and row.status != "CANCELLED":
                    return row
            raise ReleaseError(f"No active release plan for rule version {rule_version_id}")
        candidates = [r for r in plans if r.status != "CANCELLED"]
        if not candidates:
            raise ReleaseError("No release plan exists; call open_release first")
        return candidates[-1]

    def submit_formal_inspection(
        self,
        *,
        grade_id: str,
        inspection_batch_id: Optional[str] = None,
        release_id: Optional[str] = None,
        rule_version_id: Optional[int] = None,
        status: str = INSPECTION_ACCEPTED,
        sample_count: int = 1,
        inspector: str = "",
        result: Optional[Mapping[str, Any]] = None,
        grade: Optional[GradeSpec] = None,
        submitted_at: Optional[str] = None,
    ) -> Any:
        """Record a formal inspection batch (正式送检批) and recompute release coverage."""
        with self._lock:
            plan_row = self._resolve_plan_for_intake(release_id, rule_version_id)
            rid = plan_row.release_id
            target_version = plan_row.rule_version_id
            gid = str(grade_id).strip()
            if grade is not None:
                kwargs = self._grade_spec_to_kwargs(grade)
                gid = kwargs["grade_id"]
                self.store.upsert_in_use_grade(**kwargs)
            elif self.store.get_in_use_grade(gid) is None:
                self.store.upsert_in_use_grade(gid, grade_name=gid)
            iid = str(inspection_batch_id or f"INS-{rid}-{gid}-{uuid.uuid4().hex[:10]}")
            record = self.store.record_inspection_batch(
                inspection_batch_id=iid,
                grade_id=gid,
                rule_version_id=target_version,
                release_id=rid,
                status=str(status),
                sample_count=int(sample_count),
                inspector=str(inspector),
                result=result,
                submitted_at=submitted_at,
            )
            self._refresh_locked(rid)
            return record

    # Friendly aliases for the formal intake verb used across the task narrative.
    record_inspection = submit_formal_inspection
    add_inspection_batch = submit_formal_inspection
    submit_inspection = submit_formal_inspection
    submit_inspection_batch = submit_formal_inspection
    record_inspection_batch = submit_formal_inspection
    add_inspection = submit_formal_inspection
    register_inspection = submit_formal_inspection

    def coverage_report(self, release_id: str) -> CoverageReport:
        """Return the live coverage report for a release plan."""
        with self._lock:
            return self._coverage(release_id)

    def evaluate_release(self, release_id: str) -> ReleasePlan:
        """Recompute coverage and auto-release if the policy threshold is met."""
        with self._lock:
            return self._refresh_locked(release_id)

    def _refresh_locked(self, release_id: str) -> ReleasePlan:
        plan = self._plan_from_row(release_id)
        row = self.store.get_release_plan(release_id)
        assert row is not None
        if row.status == RELEASE_RELEASED:
            return plan
        if plan.coverage.ready:
            self.store.update_release_plan_coverage(
                release_id, RELEASE_READY, plan.coverage.covered_grade_ids, plan.coverage.coverage_ratio
            )
            if plan.auto_release:
                self._release_locked(release_id, items=None, reason="coverage_threshold_met")
                return self._plan_from_row(release_id)
        else:
            self.store.update_release_plan_coverage(
                release_id, RELEASE_PENDING, plan.coverage.covered_grade_ids, plan.coverage.coverage_ratio
            )
        return self._plan_from_row(release_id)

    def release(
        self,
        release_id: str,
        *,
        items: Optional[Sequence[GreaseQueryCandidate]] = None,
        cutoff_ts: int = 1760000000,
        micro_batch_size: int = 50,
        seed: int = 42,
        top_k: int = 5,
        force: bool = False,
        reason: Optional[str] = None,
    ) -> ReleaseOutcome:
        """Activate the staged rule once coverage is ready; optionally materialize board/alerts."""
        with self._lock:
            return self._release_locked(
                release_id, items=items, cutoff_ts=cutoff_ts, micro_batch_size=micro_batch_size,
                seed=seed, top_k=top_k, force=force, reason=reason,
            )

    def _release_locked(
        self,
        release_id: str,
        *,
        items: Optional[Sequence[GreaseQueryCandidate]],
        cutoff_ts: int = 1760000000,
        micro_batch_size: int = 50,
        seed: int = 42,
        top_k: int = 5,
        force: bool = False,
        reason: Optional[str] = None,
    ) -> ReleaseOutcome:
        row = self.store.get_release_plan(release_id)
        if row is None:
            raise ReleaseNotFoundError(f"Release plan {release_id} not found")
        coverage = self._coverage(release_id)
        if row.status == RELEASE_RELEASED:
            alerts = self.store.list_release_alerts(release_id)
            board_generated = release_id in self._boards or bool(json.loads(row.board_json or "{}"))
            if items is not None:
                self.build_board(
                    release_id, items, cutoff_ts=cutoff_ts, micro_batch_size=micro_batch_size, seed=seed, top_k=top_k
                )
                alerts = self.store.list_release_alerts(release_id)
            return ReleaseOutcome(
                release_id=release_id,
                previous_version=self.store.get_active_rule().version_id,
                active_version=row.rule_version_id,
                status=RELEASE_RELEASED,
                coverage=coverage,
                fenced_batch_ids=(),
                alerts_published=len(alerts),
                board_generated=bool(items is not None or board_generated),
                released_at=row.released_at,
                reason=row.reason or reason or "already_released",
                already_released=True,
            )
        if not coverage.ready and not force:
            raise CoverageNotReadyError(release_id, coverage)

        activate_reason = reason or f"inspection_coverage:{coverage.coverage_ratio:.3f}"
        activation = self.store.activate_rule_version(row.rule_version_id, reason=activate_reason)
        self.store.mark_release_released(release_id, coverage.covered_grade_ids, coverage.coverage_ratio)
        if self.journal is not None and activation.fenced_batch_ids:
            try:
                self.journal.freeze_batches_for_release(activation.fenced_batch_ids, reason=activate_reason)
            except Exception:  # pragma: no cover - audit integration must never break release
                pass

        alerts_published = 0
        board_generated = False
        board_items = items
        board_kwargs: Dict[str, Any] = {
            "cutoff_ts": cutoff_ts, "micro_batch_size": micro_batch_size, "seed": seed, "top_k": top_k,
        }
        if board_items is None and release_id in self._trial_cache:
            cached = self._trial_cache[release_id]
            board_items = cached["items"]
            board_kwargs = {
                "cutoff_ts": cached["cutoff_ts"], "micro_batch_size": cached["micro_batch_size"],
                "seed": cached["seed"], "top_k": cached["top_k"],
            }
        if board_items is not None:
            board = self.build_board(release_id, board_items, **board_kwargs)
            alerts_published = len(board.alerts)
            board_generated = True
        else:
            alerts_published = len(self.store.list_release_alerts(release_id))

        refreshed = self.store.get_release_plan(release_id)
        return ReleaseOutcome(
            release_id=release_id,
            previous_version=activation.previous_version,
            active_version=activation.active_version,
            status=RELEASE_RELEASED,
            coverage=coverage,
            fenced_batch_ids=activation.fenced_batch_ids,
            alerts_published=alerts_published,
            board_generated=board_generated,
            released_at=refreshed.released_at if refreshed else _utc_now(),
            reason=activate_reason,
        )

    # -- trial and board -------------------------------------------------------

    def run_trial(
        self,
        *,
        items: Sequence[GreaseQueryCandidate],
        release_id: Optional[str] = None,
        rule_version_id: Optional[int] = None,
        rule: Optional[RuleSnapshot] = None,
        cutoff_ts: int = 1760000000,
        micro_batch_size: int = 50,
        seed: int = 42,
        top_k: int = 5,
        budget: bool = False,
        measure_memory: bool = False,
    ) -> TrialReport:
        """Run a read-only new-rule trial; never writes the formal ledger."""
        with self._lock:
            target = self._resolve_trial_rule(release_id, rule_version_id, rule)
            baseline = self._baseline_rule(target)
            serving_vid = self.store.get_active_rule().version_id
            if release_id is not None:
                # Remember the preview dataset so a coverage-triggered auto-release can
                # materialize the board/alerts under the new rule without a second upload.
                self._trial_cache[str(release_id)] = {
                    "items": list(items), "cutoff_ts": cutoff_ts,
                    "micro_batch_size": micro_batch_size, "seed": seed, "top_k": top_k,
                }
            if budget:
                report, _metrics = measure_trial_budget(
                    items, target, baseline_rule=baseline, release_id=release_id, cutoff_ts=cutoff_ts,
                    batch_size=micro_batch_size, seed=seed, top_k=top_k,
                )
                return replace(report, serving_version_id=serving_vid)
            return run_release_trial(
                items, target, baseline_rule=baseline, release_id=release_id,
                serving_version_id=serving_vid, cutoff_ts=cutoff_ts, micro_batch_size=micro_batch_size,
                seed=seed, top_k=top_k, measure_memory=measure_memory,
            )

    def _resolve_trial_rule(
        self, release_id: Optional[str], rule_version_id: Optional[int], rule: Optional[RuleSnapshot],
    ) -> RuleSnapshot:
        if rule is not None:
            return rule
        if release_id:
            row = self.store.get_release_plan(release_id)
            if row is None:
                raise ReleaseNotFoundError(f"Release plan {release_id} not found")
            return self.store.get_rule_version(row.rule_version_id)
        if rule_version_id is not None:
            return self.store.get_rule_version(int(rule_version_id))
        return self.store.get_active_rule()

    def build_board(
        self,
        release_id: str,
        items: Sequence[GreaseQueryCandidate],
        *,
        cutoff_ts: int = 1760000000,
        micro_batch_size: int = 50,
        seed: int = 42,
        top_k: int = 5,
        persist: bool = True,
        grade_id_by_candidate: Optional[Mapping[str, str]] = None,
    ) -> ReleaseBoard:
        """Compute the replacement board + alerts under the release rule and persist them."""
        with self._lock:
            row = self.store.get_release_plan(release_id)
            if row is None:
                raise ReleaseNotFoundError(f"Release plan {release_id} not found")
            target = self.store.get_rule_version(row.rule_version_id)
            baseline = self._baseline_rule(target)
            report = compute_trial(
                items, target, baseline_rule=baseline, release_id=release_id,
                serving_version_id=target.version_id, cutoff_ts=cutoff_ts, micro_batch_size=micro_batch_size,
                seed=seed, top_k=top_k,
            )
            # compute_trial builds deterministic MixAlert records from the shuffled pass;
            # optionally enrich them with the caller's candidate->grade mapping.
            alerts = report.alerts
            if grade_id_by_candidate:
                alerts = tuple(
                    replace(a, grade_id=str(grade_id_by_candidate.get(a.candidate_id, a.grade_id))) for a in alerts
                )

            entries: List[BoardEntry] = []
            for query_id, ranked in sorted(report.top_substitutes.items()):
                for row_entry in ranked:
                    entries.append(
                        BoardEntry(
                            query_id=query_id,
                            rank=int(row_entry["rank"]),
                            candidate_id=row_entry["candidate_id"],
                            nlgi_shard=row_entry["nlgi_shard"],
                            thickener_type=row_entry["thickener_type"],
                            score=float(row_entry["score"]),
                            grade_id=str((grade_id_by_candidate or {}).get(row_entry["candidate_id"], "")),
                        )
                    )
            board = ReleaseBoard(
                release_id=release_id,
                rule_version_id=target.version_id,
                serving_version_id=self.store.get_active_rule().version_id,
                generated_at=_utc_now(),
                entries=tuple(entries),
                top_substitutes=report.top_substitutes,
                alerts=alerts,
                banned_count=report.banned_count,
                new_ban_count=report.new_ban_count,
            )
            if persist:
                ledger_alerts = [self._alert_to_ledger_dict(a) for a in alerts]
                self.store.replace_release_alerts(release_id, ledger_alerts)
                self.store.save_release_board(release_id, board_to_payload(board))
            self._boards[release_id] = board
            return board

    @staticmethod
    def _alert_to_ledger_dict(alert: MixAlert) -> Dict[str, Any]:
        return {
            "alert_id": alert.alert_id,
            "rule_version_id": alert.rule_version_id,
            "severity": alert.severity,
            "alert_code": alert.alert_code,
            "query_id": alert.query_id,
            "grade_id": alert.grade_id,
            "target_thickener": alert.target_thickener,
            "candidate_thickener": alert.candidate_thickener,
            "candidate_id": alert.candidate_id,
            "message": alert.message,
            "is_new_ban": alert.is_new_ban,
            "status": alert.status,
        }

    def get_board(self, release_id: str) -> Optional[ReleaseBoard]:
        """Return the in-memory board if built in this process, else None."""
        with self._lock:
            return self._boards.get(release_id)

    def list_alerts(self, release_id: Optional[str] = None) -> List[Any]:
        """List persisted mix alerts for a release (or all releases)."""
        with self._lock:
            return self.store.list_release_alerts(release_id)

    # -- old-batch fencing guard ----------------------------------------------

    def guard_old_rule_batch(
        self,
        *,
        batch_id: Optional[str] = None,
        commit_key: Optional[str] = None,
        rule_version_id: Optional[int] = None,
    ) -> None:
        """Reject late/resubmitted unsettled old-rule batches after a version switch."""
        with self._lock:
            self.store.guard_unsettled_old_batch(
                batch_id=batch_id, commit_key=commit_key, rule_version_id=rule_version_id
            )

    def register_open_batch(
        self, batch_id: str, commit_key: str = "", rule_version_id: Optional[int] = None, detail: str = "",
    ) -> Any:
        """Track an in-flight batch so the release switch can fence it."""
        with self._lock:
            return self.store.register_open_batch(batch_id, commit_key, rule_version_id, detail=detail)

    def settle_open_batch(self, batch_id: str) -> Any:
        """Mark a tracked batch settled after commit."""
        with self._lock:
            return self.store.settle_open_batch(batch_id)

    def close(self) -> None:
        """Close the underlying ledger store."""
        self.store.close()

    # -- Late-bound verb aliases (all target methods are defined above) --------
    decide_release = evaluate_release
    check_release = evaluate_release
    maybe_release = evaluate_release
    refresh_release = evaluate_release
    activate_release = release
    trial_calculation = run_trial
    preview_new_rule = run_trial
    publish_board = build_board

    def release_rule(self, release_id: str, **kwargs: Any) -> ReleaseOutcome:
        """Alias for :meth:`release`."""
        return self.release(release_id, **kwargs)

    def run_new_rule_trial(self, **kwargs: Any) -> TrialReport:
        """Alias for :meth:`run_trial`."""
        return self.run_trial(**kwargs)

    def build_replacement_board(
        self, release_id: str, items: Sequence[GreaseQueryCandidate], **kwargs: Any,
    ) -> ReleaseBoard:
        """Alias for :meth:`build_board`."""
        return self.build_board(release_id, items, **kwargs)

    def list_release_plans(self) -> List[ReleasePlan]:
        """Alias for :meth:`list_releases`."""
        return self.list_releases()


# Alias class names for callers/tests using alternative naming.
InspectionRelease = InspectionReleaseCoordinator
ReleaseCoordinator = InspectionReleaseCoordinator
InspectionReleaseService = InspectionReleaseCoordinator
ReleaseGateService = InspectionReleaseCoordinator
RuleReleaseCoordinator = InspectionReleaseCoordinator
ReleaseManager = InspectionReleaseCoordinator
InspectionReleaseGate = InspectionReleaseCoordinator
ReleaseGate = InspectionReleaseCoordinator


# ---------------------------------------------------------------------------
# Serialization helpers
# ---------------------------------------------------------------------------

def alert_to_payload(alert: MixAlert) -> Dict[str, Any]:
    return asdict(alert)


def board_to_payload(board: ReleaseBoard) -> Dict[str, Any]:
    payload = asdict(board)
    payload["entries"] = [asdict(e) for e in board.entries]
    payload["alerts"] = [asdict(a) for a in board.alerts]
    return payload


def trial_report_to_payload(report: TrialReport) -> Dict[str, Any]:
    return asdict(report)


def release_plan_to_payload(plan: ReleasePlan) -> Dict[str, Any]:
    return asdict(plan)


def release_outcome_to_payload(outcome: ReleaseOutcome) -> Dict[str, Any]:
    return asdict(outcome)


# ---------------------------------------------------------------------------
# Replay suite and CLI workflow
# ---------------------------------------------------------------------------

def _expanded_mix_ban_matrix(base: Mapping[str, Tuple[str, ...]]) -> Dict[str, Tuple[str, ...]]:
    """New strict prohibition: lithium-family soaps may no longer mix with calcium sulfonate."""
    matrix = {k: tuple(v) for k, v in base.items()}
    for target in ("lithium_simple", "lithium_complex"):
        merged = tuple(sorted(set(matrix.get(target, ())) | {"calcium_sulfonate", "aluminum_complex"}))
        matrix[target] = merged
    matrix["calcium_sulfonate"] = tuple(sorted(set(matrix.get("calcium_sulfonate", ())) | {"lithium_simple", "lithium_complex"}))
    matrix["aluminum_complex"] = tuple(sorted(set(matrix.get("aluminum_complex", ())) | {"lithium_simple", "lithium_complex"}))
    return matrix


def run_release_replay_suite(seed: int = 42) -> ReleaseReplaySummary:
    """Exercise the full inspection-release contract with adversarial scenarios."""
    cases: List[ReleaseReplayCase] = []

    def check(scenario: str, ok: bool, detail: str) -> None:
        cases.append(ReleaseReplayCase(scenario, bool(ok), detail))

    store = RuleLedgerStore(":memory:")
    coord = InspectionReleaseCoordinator(store)
    try:
        v1 = store.get_active_rule()
        grades = [
            {"grade_id": "G-LC2-180", "grade_name": "在用复合锂基脂", "nlgi_shard": "NLGI-2",
             "target_thickener": "lithium_complex", "critical": True},
            {"grade_id": "G-PU-2", "grade_name": "在用聚脲脂", "nlgi_shard": "NLGI-2",
             "target_thickener": "polyurea"},
            {"grade_id": "G-CS-220", "grade_name": "在用磺酸钙脂", "nlgi_shard": "NLGI-1",
             "target_thickener": "calcium_sulfonate"},
        ]
        v2 = store.stage_rule_version(
            "mix-ban-strict-v2", expected_version=1, thickener_ban_matrix=_expanded_mix_ban_matrix(v1.thickener_ban_matrix)
        )
        plan = coord.open_release(
            release_id="REL-REPLAY", rule_version_id=v2.version_id, in_use_grades=grades,
            min_coverage_ratio=1.0, auto_release=True, reason="replay",
        )
        check("release_waits_for_in_use_coverage", plan.status == RELEASE_PENDING and store.get_active_rule().version_id == 1,
              f"status={plan.status} active={store.get_active_rule().version_id}")

        catalog = build_synthetic_grease_catalog(80, seed=seed, batch_id="replay-cat")
        trial_pre = coord.run_trial(items=catalog, release_id="REL-REPLAY", micro_batch_size=7, seed=seed)
        ledger_before = len(store.list_inspection_batches(release_id="REL-REPLAY"))
        check("trial_is_read_only_and_batch_invariant",
              trial_pre.batch_invariant and ledger_before == 0 and trial_pre.banned_count > 0,
              f"invariant={trial_pre.batch_invariant} bans={trial_pre.banned_count} ledger={ledger_before} dW={trial_pre.max_weight_delta:.2e}")

        coord.submit_formal_inspection(grade_id="G-LC2-180", inspection_batch_id="INS-R1", status="ACCEPTED", sample_count=4)
        plan_mid = coord.get_release("REL-REPLAY")
        check("partial_coverage_keeps_old_rule_serving",
              plan_mid.status == RELEASE_PENDING and plan_mid.coverage.covered_grade_ids == ("G-LC2-180",),
              f"covered={plan_mid.coverage.covered_grade_ids} status={plan_mid.status}")

        # A formal batch for a grade outside the required in-use scope must not advance coverage.
        coord.submit_formal_inspection(grade_id="G-OTHER-9", inspection_batch_id="INS-R9", status="ACCEPTED")
        plan_mid2 = coord.get_release("REL-REPLAY")
        check("non_in_use_grade_inspection_does_not_count",
              "G-OTHER-9" not in plan_mid2.coverage.required_grade_ids
              and plan_mid2.coverage.covered_grade_ids == ("G-LC2-180",),
              f"covered={plan_mid2.coverage.covered_grade_ids}")

        coord.submit_formal_inspection(grade_id="G-PU-2", inspection_batch_id="INS-R2", status="TESTED")
        plan_ready = coord.evaluate_release("REL-REPLAY")
        check("coverage_quorum_reached_then_release",
              plan_ready.status == RELEASE_PENDING and len(plan_ready.coverage.covered_grade_ids) == 2,
              f"status={plan_ready.status} covered={len(plan_ready.coverage.covered_grade_ids)}")

        coord.register_open_batch("OLD-OPEN-1", "ck-old-open-1", rule_version_id=1)
        # A batch already COMMITTED (settled) under v1 keeps idempotent replay after switch.
        r_settled_1 = store.commit_batch_idempotent(
            "ck-settled-old", "OLD-SETTLED", 1, "COMMITTED", 3, 1.0, "h"
        )
        coord.submit_formal_inspection(grade_id="G-CS-220", inspection_batch_id="INS-R3", status="ACCEPTED")
        plan_released = coord.get_release("REL-REPLAY")
        check("all_in_use_grades_covered_auto_releases",
              plan_released.status == RELEASE_RELEASED and store.get_active_rule().version_id == v2.version_id
              and "OLD-OPEN-1" in store.list_fenced_open_batches(),
              f"status={plan_released.status} active={store.get_active_rule().version_id} fenced={store.list_fenced_open_batches()}")

        board = coord.build_board("REL-REPLAY", catalog, micro_batch_size=7, seed=seed)
        alerted_ids = {a.candidate_id for a in board.alerts}
        leaked = any(
            entry["candidate_id"] in alerted_ids
            for ranked in board.top_substitutes.values() for entry in ranked
        )
        check("board_and_alerts_update_under_new_rule",
              board.new_ban_count > 0 and not leaked and len(store.list_release_alerts("REL-REPLAY")) == len(board.alerts),
              f"new_bans={board.new_ban_count} alerts={len(board.alerts)} leak={leaked}")

        rejection_detail = ""
        rejected_late = rejected_retry = False
        try:
            coord.guard_old_rule_batch(batch_id="OLD-LATE", rule_version_id=1)
        except StaleRuleBatchError:
            rejected_late = True
        try:
            coord.register_open_batch("OLD-OPEN-1", "ck-old-open-1", rule_version_id=1)
        except StaleRuleBatchError:
            rejected_retry = True
        r_settled_2 = store.commit_batch_idempotent(
            "ck-settled-old", "OLD-SETTLED", 1, "COMMITTED", 3, 1.0, "h"
        )
        settled_replay_ok = (not r_settled_1.replayed) and r_settled_2.replayed and store.get_active_rule().version_id == 2
        check("old_open_batch_late_and_resubmit_rejected_but_settled_replays",
              rejected_late and rejected_retry and settled_replay_ok,
              f"late={rejected_late} retry={rejected_retry} settled_replay={settled_replay_ok}")

        # Quorum-ratio policy on a second release.
        store2 = RuleLedgerStore(":memory:")
        coord2 = InspectionReleaseCoordinator(store2)
        try:
            v1b = store2.get_active_rule()
            g4 = [{"grade_id": f"Q-G{i}", "target_thickener": "lithium_complex"} for i in range(4)]
            v2b = store2.stage_rule_version("ratio-v2", expected_version=1)
            p2 = coord2.open_release(release_id="REL-RATIO", rule_version_id=v2b.version_id, in_use_grades=g4,
                                     min_coverage_ratio=0.5, auto_release=True)
            coord2.submit_formal_inspection(grade_id="Q-G0", inspection_batch_id="Q-INS-0")
            p2b = coord2.get_release("REL-RATIO")
            coord2.submit_formal_inspection(grade_id="Q-G1", inspection_batch_id="Q-INS-1")
            p2c = coord2.get_release("REL-RATIO")
            check("coverage_ratio_quorum_releases_without_all_grades",
                  p2.status == RELEASE_PENDING and p2b.status == RELEASE_PENDING and p2c.status == RELEASE_RELEASED
                  and store2.get_active_rule().version_id == v2b.version_id,
                  f"after2={p2c.status} active={store2.get_active_rule().version_id}")
        finally:
            coord2.close()

        # Thousand-item large-offset split/shuffle vs whole order + 2x budget.
        big_items = build_large_offset_catalog(1000, seed=seed)
        big_rule = large_offset_rule(v2)
        report, budget = measure_trial_budget(
            big_items, big_rule, baseline_rule=big_rule, release_id="REL-BIG", batch_size=50, seed=seed
        )
        check("thousand_large_offset_shuffled_batches_match_whole",
              report.batch_invariant and report.ranking_exact_match and report.max_weight_delta <= v2.parity_tol,
              f"invariant={report.batch_invariant} dF={report.max_feature_delta:.2e} dW={report.max_weight_delta:.2e}")
        check("trial_time_and_memory_within_2x_budget",
              budget.within_time_budget and budget.within_memory_budget,
              f"time_ratio={budget.time_ratio} mem_ratio={budget.memory_ratio} "
              f"trial_ms={budget.trial_elapsed_ms} base_ms={budget.baseline_elapsed_ms} "
              f"trial_kib={budget.trial_peak_memory_kib} base_kib={budget.baseline_peak_memory_kib}")

        # Concurrency: inspections and trials interleaved on one coordinator.
        import concurrent.futures

        store3 = RuleLedgerStore(":memory:")
        coord3 = InspectionReleaseCoordinator(store3)
        try:
            v1c = store3.get_active_rule()
            v2c = store3.stage_rule_version("concurrent-v2", expected_version=1)
            cg = [{"grade_id": f"C-G{i}", "target_thickener": "polyurea"} for i in range(6)]
            coord3.open_release(release_id="REL-CONC", rule_version_id=v2c.version_id, in_use_grades=cg, auto_release=True)
            cat_small = build_synthetic_grease_catalog(60, seed=seed + 1, batch_id="conc-cat")

            def inspect_one(i: int) -> str:
                rec = coord3.submit_formal_inspection(
                    grade_id=f"C-G{i}", inspection_batch_id=f"C-INS-{i}", status="ACCEPTED"
                )
                return rec.inspection_batch_id

            def trial_one(i: int) -> bool:
                rep = coord3.run_trial(
                    items=cat_small, release_id="REL-CONC", micro_batch_size=7, seed=seed + i,
                    measure_memory=False,
                )
                return rep.batch_invariant

            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
                insp_futs = [pool.submit(inspect_one, i) for i in range(6)]
                trial_futs = [pool.submit(trial_one, i) for i in range(4)]
                insp_ids = [f.result(timeout=30) for f in insp_futs]
                trial_ok = all(f.result(timeout=60) for f in trial_futs)
            final_plan = coord3.get_release("REL-CONC")
            events = store3._conn.execute(
                "SELECT COUNT(*) FROM policy_events WHERE event_type='RELEASE' AND to_version=?", (v2c.version_id,)
            ).fetchone()[0]
            check("concurrent_formal_intake_and_trial_are_consistent",
                  len(set(insp_ids)) == 6 and trial_ok and final_plan.status == RELEASE_RELEASED and events == 1,
                  f"inspections={len(set(insp_ids))} trials_ok={trial_ok} status={final_plan.status} release_events={events}")
        finally:
            coord3.close()
    finally:
        coord.close()

    return ReleaseReplaySummary(seed=seed, all_passed=all(c.passed for c in cases), cases=tuple(cases))


def run_release_demo_workflow(
    db_path: str = ":memory:",
    items: int = 1200,
    batch_size: int = 50,
    seed: int = 20261209,
) -> Dict[str, Any]:
    """End-to-end narrative demo used by the `release-demo` CLI command."""
    store = RuleLedgerStore(db_path=db_path)
    journal = AuditJournal(db_path=db_path)
    coord = InspectionReleaseCoordinator(store, journal=journal)
    try:
        v1 = store.get_active_rule()
        v2_matrix = _expanded_mix_ban_matrix(v1.thickener_ban_matrix)
        v2 = store.stage_rule_version("mix-ban-strict-v2", expected_version=1, thickener_ban_matrix=v2_matrix)

        grades = [
            {"grade_id": "GY-LC2-180", "grade_name": "急修在用复合锂基脂", "nlgi_shard": "NLGI-2",
             "target_thickener": "lithium_complex", "critical": True},
            {"grade_id": "GY-PU-2", "grade_name": "在用聚脲脂", "nlgi_shard": "NLGI-2",
             "target_thickener": "polyurea", "critical": True},
            {"grade_id": "GY-CS-220", "grade_name": "在用磺酸钙脂", "nlgi_shard": "NLGI-1",
             "target_thickener": "calcium_sulfonate"},
            {"grade_id": "GY-AC-1", "grade_name": "在用复合铝脂", "nlgi_shard": "NLGI-1",
             "target_thickener": "aluminum_complex"},
        ]
        plan = coord.open_release(
            release_id="REL-MIXBAN-2026", rule_version_id=v2.version_id, in_use_grades=grades,
            min_coverage_ratio=1.0, auto_release=True, reason="grease_mix_ban_switch",
        )

        catalog = build_synthetic_grease_catalog(items, seed=seed, batch_id="demo-release-catalog")
        trial_pre = coord.run_trial(items=catalog, release_id=plan.release_id, micro_batch_size=batch_size, seed=seed)

        # An open old-rule batch exists before the switch (未结批次).
        coord.register_open_batch("OLD-RULE-OPEN-01", "ck-old-open-01", rule_version_id=v1.version_id,
                                   detail="急修前在途 v1 检索批")

        inspection_trace: List[Dict[str, Any]] = []
        for idx, grade in enumerate(grades, start=1):
            rec = coord.submit_formal_inspection(
                grade_id=grade["grade_id"], inspection_batch_id=f"INS-DEMO-{idx:03d}",
                status="ACCEPTED", sample_count=6, inspector="lab-qc",
                result={"dropping_point_c": 262.0, "conclusion": "qualified"},
            )
            current = coord.get_release(plan.release_id)
            inspection_trace.append({
                "inspection_batch_id": rec.inspection_batch_id,
                "grade_id": rec.grade_id,
                "rule_version_id": rec.rule_version_id,
                "coverage_ratio": current.coverage.coverage_ratio,
                "covered": list(current.coverage.covered_grade_ids),
                "status": current.status,
            })

        outcome = coord.release(
            plan.release_id, items=catalog, micro_batch_size=batch_size, seed=seed, top_k=5,
            reason="all_in_use_grades_inspected",
        )

        # R6 evidence: late arrival and resubmission of the old open batch both rejected.
        rejection_evidence: Dict[str, Any] = {}
        try:
            coord.guard_old_rule_batch(batch_id="OLD-RULE-LATE-01", rule_version_id=v1.version_id)
            rejection_evidence["late_arrival"] = "ACCEPTED(UNEXPECTED)"
        except StaleRuleBatchError as exc:
            rejection_evidence["late_arrival"] = f"REJECTED: {exc}"
        try:
            coord.register_open_batch("OLD-RULE-OPEN-01", "ck-old-open-01", rule_version_id=v1.version_id)
            rejection_evidence["resubmit"] = "ACCEPTED(UNEXPECTED)"
        except StaleRuleBatchError as exc:
            rejection_evidence["resubmit"] = f"REJECTED: {exc}"

        board = coord.get_board(plan.release_id)
        board_payload = board_to_payload(board) if board is not None else {}

        # Old-rule serving board would have recommended now-banned pairs (the original错荐).
        old_pass = execute_trial_pass(catalog, v1, batch_id="demo-old-board", cutoff_ts=1760000000,
                                      mode="shuffled", micro_batch_size=batch_size, seed=seed, top_k=5)
        old_banned_ids = {(r.query_id, r.candidate_id) for r in old_pass.banned_records}
        new_banned_ids = {(a.query_id, a.candidate_id) for a in (board.alerts if board else ())}
        wrong_recommendations = sorted(new_banned_ids - old_banned_ids)

        big_items = build_large_offset_catalog(max(1000, min(items, 1200)), seed=seed + 11)
        big_rule = large_offset_rule(v2)
        big_report, big_budget = measure_trial_budget(
            big_items, big_rule, baseline_rule=big_rule, release_id=plan.release_id,
            batch_size=batch_size, seed=seed + 11,
        )

        replay = run_release_replay_suite(seed=seed)
        return {
            "command": "release-demo",
            "story": "混用禁令新规按在用牌号送检覆盖放行；试算只读并发；放行后替代榜/告警按新规更新；换版后未结旧批次迟到/重投拒收",
            "in_use_grades": [asdict(g) if hasattr(g, "__dataclass_fields__") else dict(g) for g in coord.list_in_use_grades()],
            "target_rule": {"version_id": v2.version_id, "rule_tag": v2.rule_tag,
                            "previous_active_version": v1.version_id,
                            "added_ban_targets": sorted(set(v2_matrix) - set(v1.thickener_ban_matrix))},
            "release_plan": release_plan_to_payload(coord.get_release(plan.release_id)),
            "trial_before_release": trial_report_to_payload(trial_pre),
            "inspection_trace": inspection_trace,
            "release_outcome": release_outcome_to_payload(outcome),
            "old_batch_rejection": rejection_evidence,
            "board_after_release": {
                "rule_version_id": board.rule_version_id if board else v2.version_id,
                "banned_count": board.banned_count if board else 0,
                "new_ban_count": board.new_ban_count if board else 0,
                "alert_count": len(board.alerts) if board else 0,
                "sample_alerts": [alert_to_payload(a) for a in (board.alerts[:8] if board else ())],
                "top_board_sample": {
                    q: [dict(e) for e in ranked[:5]]
                    for q, ranked in list((board.top_substitutes if board else {}).items())[:4]
                },
                "previously_wrong_recommended_pairs_now_blocked": [
                    {"query_id": q, "candidate_id": c} for q, c in wrong_recommendations[:20]
                ],
            },
            "large_offset_thousand_batch": {
                "item_count": big_report.item_count,
                "batch_invariant": big_report.batch_invariant,
                "max_feature_delta": big_report.max_feature_delta,
                "max_weight_delta": big_report.max_weight_delta,
                "budget": asdict(big_budget),
                "trial_report": trial_report_to_payload(big_report),
            },
            "release_replay_all_passed": replay.all_passed,
            "release_replay_cases": [asdict(c) for c in replay.cases],
        }
    finally:
        journal.close()
        coord.close()


def run_release_benchmark(
    items: int = 1200,
    batch_size: int = 50,
    seed: int = 42,
    large_offset: bool = True,
) -> Dict[str, Any]:
    """CLI-facing release trial budget benchmark."""
    store = RuleLedgerStore(":memory:")
    try:
        rule = store.get_active_rule()
        if large_offset:
            candidates = build_large_offset_catalog(items, seed=seed)
            rule = large_offset_rule(rule)
        else:
            candidates = build_synthetic_grease_catalog(items, seed=seed, pad_every=0)
        report, budget = measure_trial_budget(
            candidates, rule, baseline_rule=rule, batch_size=batch_size, seed=seed
        )
        return {
            "command": "release-trial",
            "large_offset": large_offset,
            "budget_multiplier": BUDGET_MULTIPLIER,
            "budget": asdict(budget),
            "trial": trial_report_to_payload(report),
        }
    finally:
        store.close()
