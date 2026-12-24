"""End-to-end Market News Radar pipeline orchestrator, ops alerting, and exit-code tiers."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Sequence
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from market_news_radar.analyzer import (
    AnalysisOutcome,
    DeepSeekAnalyzer,
    LLMErrorKind,
)
from market_news_radar.feishu import (
    FeishuClient,
    FeishuDeliveryError,
    build_digest_card,
    build_news_card,
    build_ops_alert_card,
)
from market_news_radar.fetchers import fetch_all_sources
from market_news_radar.filters import filter_fresh, is_noise_item
from market_news_radar.models import (
    AnalyzedNewsItem,
    FetchResult,
    RadarState,
    RawNewsItem,
    RunSummary,
    Settings,
    SourceConfig,
    SourceHealth,
)
from market_news_radar.security import SecretRedactor
from market_news_radar.state import (
    is_duplicate,
    is_event_seen,
    load_state,
    mark_seen,
    save_state,
    url_hash,
)

logger = logging.getLogger(__name__)

COLD_START_WINDOW_MINUTES = 60
RECENT_EVENT_WINDOW_HOURS = 24
ALERT_COOLDOWN_HOURS = 24
LLM_TRANSIENT_ALERT_STREAK = 6
TIER1_SOURCE_ALERT_STREAK = 36
MAJORITY_SOURCE_ALERT_STREAK = 3

_GRADE_RANK: dict[str, int] = {"S": 0, "A": 1, "B": 2, "C": 3}


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _can_send_alert(last_alert_at: datetime | None, now_utc: datetime) -> bool:
    if last_alert_at is None:
        return True
    return (now_utc - _ensure_utc(last_alert_at)) >= timedelta(
        hours=ALERT_COOLDOWN_HOURS
    )


def _collect_recent_event_keys(state: RadarState, now_utc: datetime) -> list[str]:
    cutoff = now_utc - timedelta(hours=RECENT_EVENT_WINDOW_HOURS)
    keys: list[str] = []
    seen_keys: set[str] = set()
    for entry in sorted(
        state.seen,
        key=lambda e: _ensure_utc(e.seen_at),
        reverse=True,
    ):
        if _ensure_utc(entry.seen_at) < cutoff:
            continue
        if not entry.event_key:
            continue
        norm = entry.event_key.strip().lower()
        if norm and norm not in seen_keys:
            seen_keys.add(norm)
            keys.append(norm)
    return keys


def _build_redactor(settings: Settings) -> SecretRedactor:
    return SecretRedactor(
        [
            settings.llm_api_key,
            settings.feishu_webhook_url,
            settings.feishu_webhook_secret,
            settings.finnhub_api_key,
        ]
    )


def format_card_preview(card: dict[str, Any], index: int, total: int) -> str:
    """Format a Feishu interactive card into a clean Chinese terminal preview."""
    header = card.get("header", {})
    template = header.get("template", "default")
    title = header.get("title", {}).get("content", "")

    lines = [
        f"================ 卡片预览 [{index}/{total}] (颜色: {template}) ================",
        title,
        "------------------------------------------------------------------",
    ]
    for elem in card.get("elements", []):
        tag = elem.get("tag")
        if tag == "markdown":
            content = str(elem.get("content", "")).strip()
            if content:
                lines.append(content)
        elif tag == "hr":
            lines.append("------------------------------------------------------------------")
        elif tag == "note":
            note_parts = [
                str(ne.get("content", "")).strip()
                for ne in elem.get("elements", [])
                if isinstance(ne, dict) and str(ne.get("content", "")).strip()
            ]
            if note_parts:
                lines.append(" · ".join(note_parts))
        elif tag == "action":
            for act in elem.get("actions", []):
                if isinstance(act, dict) and act.get("url"):
                    lines.append(f"🔗 原文链接：{act['url']}")
    lines.append("==================================================================")
    return "\n".join(lines)


def _print_dry_run_preview(
    preview_cards: Sequence[dict[str, Any]],
    *,
    fetched_count: int,
    fresh_count: int,
    candidate_count: int,
    analyzed_count: int,
    is_cold_start: bool,
    used_fallback: bool,
) -> None:
    mode_tags: list[str] = ["DRY-RUN 预览"]
    if is_cold_start:
        mode_tags.append("冷启动保护")
    if used_fallback:
        mode_tags.append("规则兜底")
    print(
        f"\n[{' | '.join(mode_tags)}] "
        f"抓取 {fetched_count} 条 → 时效内 {fresh_count} 条 → 去重去噪候选 {candidate_count} 条 → "
        f"研判通过 {analyzed_count} 条 → 生成卡片 {len(preview_cards)} 张"
    )
    if not preview_cards:
        print("本轮无可推送的 S/A 级新闻卡片。")
        return
    total = len(preview_cards)
    for idx, card in enumerate(preview_cards, start=1):
        print(format_card_preview(card, idx, total))


def _update_source_health(
    state: RadarState,
    fetch_result: FetchResult,
    redactor: SecretRedactor,
) -> tuple[bool, bool]:
    """Update per-source and majority-failure streaks; return (all_failed, majority_failed)."""
    for sid in fetch_result.succeeded_sources:
        sh = state.health.sources.setdefault(sid, SourceHealth())
        sh.consecutive_failures = 0
        sh.last_error = None

    for sid, err in fetch_result.failed_sources.items():
        sh = state.health.sources.setdefault(sid, SourceHealth())
        sh.consecutive_failures += 1
        sh.last_error = redactor.redact(str(err))[:300]

    succeeded_set = set(fetch_result.succeeded_sources)
    failed_set = set(fetch_result.failed_sources.keys()) - succeeded_set
    total_active = len(succeeded_set) + len(failed_set)

    if total_active == 0:
        return False, False

    all_sources_failed = len(succeeded_set) == 0 and len(failed_set) == total_active
    majority_failed = len(failed_set) * 2 >= total_active

    if majority_failed:
        state.health.majority_failure_streak += 1
    else:
        state.health.majority_failure_streak = 0

    return all_sources_failed, majority_failed


def _send_ops_alert_card(
    feishu_client: Any,
    card: dict[str, Any],
    *,
    now_utc: datetime,
    cards_attempted: int,
    interval_seconds: float,
    sleep_fn: Callable[[float], None],
    redactor: SecretRedactor,
) -> tuple[bool, int]:
    """Send a single grey ops alert card; returns (succeeded, updated_cards_attempted)."""
    if cards_attempted > 0 and interval_seconds > 0:
        sleep_fn(interval_seconds)
    cards_attempted += 1
    try:
        feishu_client.send_card(card, now_ts=int(now_utc.timestamp()))
        return True, cards_attempted
    except FeishuDeliveryError as exc:
        logger.warning(
            "Ops alert Feishu delivery failed: %s",
            redactor.redact(str(exc)),
        )
        return False, cards_attempted


def _emit_source_ops_alerts(
    *,
    state: RadarState,
    fetch_result: FetchResult,
    source_by_id: dict[str, SourceConfig],
    all_sources_failed: bool,
    now_utc: datetime,
    feishu_client: Any | None,
    cards_attempted: int,
    interval_seconds: float,
    sleep_fn: Callable[[float], None],
    redactor: SecretRedactor,
) -> tuple[int, bool, int]:
    """Evaluate and send cooled-down Tier-1 and majority/all-source ops alerts."""
    if feishu_client is None:
        return 0, False, cards_attempted

    ops_alerts_sent = 0
    alert_feishu_failed = False

    # 1. Tier-1 source consecutive failures >= 36 (per-source 24h cooldown)
    due_tier1: list[tuple[str, SourceConfig, SourceHealth]] = []
    for sid in fetch_result.failed_sources:
        src = source_by_id.get(sid)
        if src is None or not src.enabled or src.tier != 1:
            continue
        sh = state.health.sources.get(sid)
        if sh is None or sh.consecutive_failures < TIER1_SOURCE_ALERT_STREAK:
            continue
        if _can_send_alert(sh.last_alert_at, now_utc):
            due_tier1.append((sid, src, sh))

    if due_tier1:
        lines = [
            f"{src.name} (`{sid}`) 已连续失败 {sh.consecutive_failures} 轮"
            + (f"：{sh.last_error}" if sh.last_error else "")
            for sid, src, sh in due_tier1
        ]
        lines.append("请检查目标信源是否改版、限流或需要替换同级别公开源。")
        card = build_ops_alert_card("Tier 1 信源持续失联", lines, now_utc)
        ok, cards_attempted = _send_ops_alert_card(
            feishu_client,
            card,
            now_utc=now_utc,
            cards_attempted=cards_attempted,
            interval_seconds=interval_seconds,
            sleep_fn=sleep_fn,
            redactor=redactor,
        )
        if ok:
            for _, _, sh in due_tier1:
                sh.last_alert_at = now_utc
            ops_alerts_sent += 1
        else:
            alert_feishu_failed = True

    # 2. Majority (>= 50%) failure streak >= 3 OR 100% enabled non-skipped sources failed
    majority_due = (
        all_sources_failed
        or state.health.majority_failure_streak >= MAJORITY_SOURCE_ALERT_STREAK
    ) and _can_send_alert(state.health.majority_last_alert_at, now_utc)

    if majority_due:
        failed_count = len(fetch_result.failed_sources)
        total_active = failed_count + len(set(fetch_result.succeeded_sources))
        title = (
            "全部启用信源抓取失败"
            if all_sources_failed
            else "多数信源持续抓取失败"
        )
        sample_failed = ", ".join(list(fetch_result.failed_sources.keys())[:8])
        lines = [
            f"本轮失败信源：{failed_count}/{total_active}（连续多数失败 {state.health.majority_failure_streak} 轮）",
            f"受影响信源：{sample_failed}",
            "请检查运行环境网络连通性、DNS 或目标站点访问策略。",
        ]
        card = build_ops_alert_card(title, lines, now_utc)
        ok, cards_attempted = _send_ops_alert_card(
            feishu_client,
            card,
            now_utc=now_utc,
            cards_attempted=cards_attempted,
            interval_seconds=interval_seconds,
            sleep_fn=sleep_fn,
            redactor=redactor,
        )
        if ok:
            state.health.majority_last_alert_at = now_utc
            ops_alerts_sent += 1
        else:
            alert_feishu_failed = True

    return ops_alerts_sent, alert_feishu_failed, cards_attempted


def _emit_llm_ops_alerts(
    *,
    state: RadarState,
    outcome: AnalysisOutcome,
    now_utc: datetime,
    feishu_client: Any | None,
    cards_attempted: int,
    interval_seconds: float,
    sleep_fn: Callable[[float], None],
    redactor: SecretRedactor,
) -> tuple[int, bool, int]:
    """Evaluate and send cooled-down DeepSeek 401/402 or transient-streak>=6 ops alerts."""
    if feishu_client is None or outcome.llm_error is None:
        return 0, False, cards_attempted

    err = outcome.llm_error
    if not _can_send_alert(state.health.llm.last_alert_at, now_utc):
        return 0, False, cards_attempted

    card: dict[str, Any] | None = None
    if err.kind == LLMErrorKind.PERMANENT_AUTH_OR_QUOTA:
        code_line = (
            f"接口返回 HTTP {err.status_code}（API Key 无效或账户余额不足）"
            if err.status_code is not None
            else "模型接口鉴权或额度异常"
        )
        card = build_ops_alert_card(
            "DeepSeek 鉴权或余额异常（已切换规则兜底）",
            [
                code_line,
                f"错误详情：{redactor.redact(str(err))[:200]}",
                "系统已自动切换为 S 级关键词规则兜底模式，请尽快检查 LLM_API_KEY 或充值余额。",
            ],
            now_utc,
        )
    elif (
        err.kind == LLMErrorKind.TRANSIENT
        and state.health.llm.consecutive_failures >= LLM_TRANSIENT_ALERT_STREAK
    ):
        card = build_ops_alert_card(
            "DeepSeek 连续多次调用异常（已降级运行）",
            [
                f"连续失败轮次：{state.health.llm.consecutive_failures} 次",
                f"最近错误：{state.health.llm.last_error or redactor.redact(str(err))[:200]}",
                "系统已自动降级为 S 级规则兜底，请检查模型服务状态或接口配置。",
            ],
            now_utc,
        )

    if card is None:
        return 0, False, cards_attempted

    ok, cards_attempted = _send_ops_alert_card(
        feishu_client,
        card,
        now_utc=now_utc,
        cards_attempted=cards_attempted,
        interval_seconds=interval_seconds,
        sleep_fn=sleep_fn,
        redactor=redactor,
    )
    if ok:
        state.health.llm.last_alert_at = now_utc
        return 1, False, cards_attempted
    return 0, True, cards_attempted


def run_pipeline(
    settings: Settings,
    sources: Sequence[SourceConfig],
    state_path: Path,
    *,
    dry_run: bool = False,
    init_state: bool = False,
    now: datetime | None = None,
    fetch_fn: Callable[[Sequence[SourceConfig], Settings], FetchResult] | None = None,
    analyzer: Any | None = None,
    feishu: Any | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> RunSummary:
    """Execute one full Market News Radar fetch -> filter -> analyze -> deliver -> persist cycle."""
    now_utc = _ensure_utc(now) if now is not None else datetime.now(timezone.utc)
    redactor = _build_redactor(settings)
    source_by_id = {src.id: src for src in sources}

    # 1. Load persisted state (recovering cleanly as cold start if missing/corrupt).
    state, is_cold_start = load_state(state_path)

    # 2. Fetch all enabled sources & update per-source health counters.
    actual_fetch = fetch_fn if fetch_fn is not None else fetch_all_sources
    fetch_result = actual_fetch(sources, settings)
    all_sources_failed, _ = _update_source_health(state, fetch_result, redactor)

    redacted_failed = {
        sid: redactor.redact(str(err))
        for sid, err in fetch_result.failed_sources.items()
    }

    feishu_client = feishu
    if (
        feishu_client is None
        and not dry_run
        and settings.feishu_webhook_url.strip()
    ):
        feishu_client = FeishuClient(
            webhook_url=settings.feishu_webhook_url,
            secret=settings.feishu_webhook_secret,
            redactor=redactor,
            sleep_fn=sleep_fn,
        )

    ops_alerts_sent = 0
    feishu_failed = False
    cards_attempted = 0

    # 2b. If 100% of enabled non-skipped sources failed -> best-effort ops alert, save state, exit 1.
    if all_sources_failed:
        logger.error(
            "All %d enabled non-skipped sources failed; aborting run with exit_code=1.",
            len(fetch_result.failed_sources),
        )
        if not dry_run:
            sent_src_alerts, src_alert_failed, cards_attempted = (
                _emit_source_ops_alerts(
                    state=state,
                    fetch_result=fetch_result,
                    source_by_id=source_by_id,
                    all_sources_failed=True,
                    now_utc=now_utc,
                    feishu_client=feishu_client,
                    cards_attempted=cards_attempted,
                    interval_seconds=settings.card_send_interval_seconds,
                    sleep_fn=sleep_fn,
                    redactor=redactor,
                )
            )
            ops_alerts_sent += sent_src_alerts
            if src_alert_failed:
                feishu_failed = True
            save_state(
                state,
                state_path,
                now=now_utc,
                max_age_days=settings.state_retention_days,
                max_entries=settings.state_max_entries,
            )

        return RunSummary(
            exit_code=1,
            fetched_count=len(fetch_result.items),
            fresh_count=0,
            candidate_count=0,
            analyzed_count=0,
            cards_sent=0,
            ops_alerts_sent=ops_alerts_sent,
            used_fallback=False,
            is_cold_start=is_cold_start,
            dry_run=dry_run,
            feishu_failed=feishu_failed,
            succeeded_sources=list(fetch_result.succeeded_sources),
            failed_sources=redacted_failed,
            skipped_sources=list(fetch_result.skipped_sources),
            preview_cards=[],
        )

    # 3. Handle --init-state (seed dedup state with all fetched items, no LLM / Feishu).
    if init_state:
        fresh_for_init = filter_fresh(
            fetch_result.items,
            now=now_utc,
            max_age_minutes=settings.max_age_minutes,
        )
        if not dry_run:
            for raw in fetch_result.items:
                mark_seen(state, raw, now=now_utc)
            save_state(
                state,
                state_path,
                now=now_utc,
                max_age_days=settings.state_retention_days,
                max_entries=settings.state_max_entries,
            )
        return RunSummary(
            exit_code=0,
            fetched_count=len(fetch_result.items),
            fresh_count=len(fresh_for_init),
            candidate_count=0,
            analyzed_count=0,
            cards_sent=0,
            ops_alerts_sent=0,
            used_fallback=False,
            is_cold_start=is_cold_start,
            dry_run=dry_run,
            feishu_failed=False,
            succeeded_sources=list(fetch_result.succeeded_sources),
            failed_sources=redacted_failed,
            skipped_sources=list(fetch_result.skipped_sources),
            preview_cards=[],
        )

    # 4. Freshness gate (60m push eligibility on cold start; configured max_age_minutes otherwise).
    effective_max_age = (
        min(settings.max_age_minutes, COLD_START_WINDOW_MINUTES)
        if is_cold_start
        else settings.max_age_minutes
    )
    fresh_items = filter_fresh(
        fetch_result.items,
        now=now_utc,
        max_age_minutes=effective_max_age,
    )

    # 5. Local deduplication + noise blocklist (noise items marked seen immediately).
    candidates: list[RawNewsItem] = []
    seen_batch_ids: set[str] = set()
    seen_batch_url_hashes: set[str] = set()

    prioritized_fresh = sorted(
        fresh_items,
        key=lambda item: (
            int(item.source_tier),
            -_ensure_utc(item.published_at).timestamp()
            if item.published_at is not None
            else float("inf"),
        ),
    )

    for item in prioritized_fresh:
        if is_duplicate(item, state, now_utc):
            continue
        item_uh = url_hash(item.url) if item.url.strip() else ""
        if item.id in seen_batch_ids or (item_uh and item_uh in seen_batch_url_hashes):
            continue
        seen_batch_ids.add(item.id)
        if item_uh:
            seen_batch_url_hashes.add(item_uh)

        if is_noise_item(item):
            if not dry_run:
                mark_seen(state, item, now=now_utc)
            continue

        candidates.append(item)

    # 6. LLM analysis with recent 24h event_keys + LLM health tracking.
    recent_event_keys = _collect_recent_event_keys(state, now_utc)
    if candidates:
        actual_analyzer = (
            analyzer
            if analyzer is not None
            else DeepSeekAnalyzer(settings, redactor=redactor)
        )
        outcome: AnalysisOutcome = actual_analyzer.analyze_candidates(
            candidates,
            recent_event_keys=recent_event_keys,
        )
        if outcome.llm_error is not None:
            state.health.llm.consecutive_failures += 1
            state.health.llm.last_error_code = outcome.llm_error.status_code
            state.health.llm.last_error = redactor.redact(str(outcome.llm_error))[:300]
        elif not outcome.used_fallback:
            state.health.llm.consecutive_failures = 0
            state.health.llm.last_error_code = None
            state.health.llm.last_error = None
    else:
        outcome = AnalysisOutcome()

    # 7. Process analyzed results with strict state-consistency semantics.
    raw_by_id: dict[str, RawNewsItem] = {item.id: item for item in fetch_result.items}
    for cand in candidates:
        raw_by_id[cand.id] = cand

    # 7a. Mark LLM-dropped items (B/C/duplicates) seen immediately.
    if not dry_run:
        for dropped_id in outcome.dropped_item_ids:
            raw = raw_by_id.get(dropped_id)
            if raw is not None:
                mark_seen(state, raw, now=now_utc)

    # 7b. Filter by grade threshold, cross-run event_key dedup, and cold-start 60m guard.
    min_rank = _GRADE_RANK[settings.min_push_grade]
    cold_cutoff = now_utc - timedelta(minutes=COLD_START_WINDOW_MINUTES)
    eligible: list[AnalyzedNewsItem] = []

    for item in outcome.analyzed:
        raw = raw_by_id.get(item.raw_id)
        grade_rank = _GRADE_RANK.get(item.grade, 99)

        if not item.should_push or grade_rank > min_rank:
            if not dry_run and raw is not None:
                mark_seen(state, raw, now=now_utc)
            continue

        if item.event_key and is_event_seen(item.event_key, state, now_utc):
            if not dry_run and raw is not None:
                mark_seen(state, raw, now=now_utc)
            continue

        if is_cold_start and _ensure_utc(item.published_at) < cold_cutoff:
            continue

        eligible.append(item)

    # 7c. Sort: S before A, newest published_at first.
    eligible.sort(
        key=lambda x: (
            _GRADE_RANK.get(x.grade, 99),
            -_ensure_utc(x.published_at).timestamp(),
        )
    )

    # Deduplicate intra-run identical non-empty event_keys (preserving highest priority).
    deliverable: list[AnalyzedNewsItem] = []
    batch_event_keys: set[str] = set()
    for item in eligible:
        norm_ek = item.event_key.strip().lower() if item.event_key else ""
        if norm_ek and norm_ek in batch_event_keys:
            if not dry_run:
                raw = raw_by_id.get(item.raw_id)
                if raw is not None:
                    mark_seen(state, raw, now=now_utc)
            continue
        if norm_ek:
            batch_event_keys.add(norm_ek)
        deliverable.append(item)

    # 7d. Apply cold-start cap or normal S/A throttling + digest bundling.
    if is_cold_start:
        deliverable = deliverable[: max(0, settings.cold_start_max_push)]

    s_items = [item for item in deliverable if item.grade == "S"]
    a_items = [item for item in deliverable if item.grade == "A"]

    planned_cards: list[tuple[dict[str, Any], list[AnalyzedNewsItem]]] = []
    for item in s_items:
        planned_cards.append(
            (build_news_card(item, is_fallback=outcome.used_fallback), [item])
        )

    max_a = max(0, settings.max_a_cards_per_run)
    for item in a_items[:max_a]:
        planned_cards.append((build_news_card(item, is_fallback=False), [item]))

    overflow_a = a_items[max_a:]
    if overflow_a:
        planned_cards.append((build_digest_card(overflow_a), overflow_a))

    # 8. Deliver via Feishu (or render terminal preview in dry_run without state writes).
    cards_sent = 0
    preview_cards: list[dict[str, Any]] = []
    delivered_raw_ids: set[str] = set()
    failed_delivery_raw_ids: set[str] = set()
    non_retryable_feishu_failure = False

    if dry_run:
        preview_cards = [card for card, _ in planned_cards]
        _print_dry_run_preview(
            preview_cards,
            fetched_count=len(fetch_result.items),
            fresh_count=len(fresh_items),
            candidate_count=len(candidates),
            analyzed_count=len(outcome.analyzed),
            is_cold_start=is_cold_start,
            used_fallback=outcome.used_fallback,
        )
    else:
        if planned_cards:
            if feishu_client is None:
                logger.error(
                    "FEISHU_WEBHOOK_URL is not configured; cannot deliver %d card(s).",
                    len(planned_cards),
                )
                feishu_failed = True
                for _, card_items in planned_cards:
                    for item in card_items:
                        failed_delivery_raw_ids.add(item.raw_id)
            else:
                for idx, (card, card_items) in enumerate(planned_cards):
                    if cards_attempted > 0 and settings.card_send_interval_seconds > 0:
                        sleep_fn(settings.card_send_interval_seconds)
                    cards_attempted += 1
                    try:
                        feishu_client.send_card(card, now_ts=int(now_utc.timestamp()))
                    except FeishuDeliveryError as exc:
                        logger.error(
                            "Feishu card delivery failed: %s",
                            redactor.redact(str(exc)),
                        )
                        feishu_failed = True
                        for item in card_items:
                            failed_delivery_raw_ids.add(item.raw_id)
                        if not exc.retryable:
                            non_retryable_feishu_failure = True
                            for _, rem_items in planned_cards[idx + 1 :]:
                                for rem_item in rem_items:
                                    failed_delivery_raw_ids.add(rem_item.raw_id)
                            break
                    else:
                        cards_sent += 1
                        for item in card_items:
                            delivered_raw_ids.add(item.raw_id)
                            raw = raw_by_id.get(item.raw_id)
                            if raw is not None:
                                mark_seen(
                                    state,
                                    raw,
                                    now=now_utc,
                                    event_key=item.event_key or None,
                                )

        # Cold-start protection: record ALL fetched items (except those whose Feishu send failed).
        if is_cold_start:
            for raw in fetch_result.items:
                if raw.id in delivered_raw_ids or raw.id in failed_delivery_raw_ids:
                    continue
                mark_seen(state, raw, now=now_utc)

        # 9. Evaluate and send 24h-cooldown ops alerts (LLM + Sources).
        if feishu_client is not None and not non_retryable_feishu_failure:
            sent_llm_alerts, llm_alert_failed, cards_attempted = _emit_llm_ops_alerts(
                state=state,
                outcome=outcome,
                now_utc=now_utc,
                feishu_client=feishu_client,
                cards_attempted=cards_attempted,
                interval_seconds=settings.card_send_interval_seconds,
                sleep_fn=sleep_fn,
                redactor=redactor,
            )
            ops_alerts_sent += sent_llm_alerts
            if llm_alert_failed:
                feishu_failed = True

            sent_src_alerts, src_alert_failed, cards_attempted = (
                _emit_source_ops_alerts(
                    state=state,
                    fetch_result=fetch_result,
                    source_by_id=source_by_id,
                    all_sources_failed=False,
                    now_utc=now_utc,
                    feishu_client=feishu_client,
                    cards_attempted=cards_attempted,
                    interval_seconds=settings.card_send_interval_seconds,
                    sleep_fn=sleep_fn,
                    redactor=redactor,
                )
            )
            ops_alerts_sent += sent_src_alerts
            if src_alert_failed:
                feishu_failed = True

        # 10. Persist state BEFORE returning (even when exit_code == 1).
        save_state(
            state,
            state_path,
            now=now_utc,
            max_age_days=settings.state_retention_days,
            max_entries=settings.state_max_entries,
        )

    exit_code = 1 if feishu_failed else 0
    return RunSummary(
        exit_code=exit_code,
        fetched_count=len(fetch_result.items),
        fresh_count=len(fresh_items),
        candidate_count=len(candidates),
        analyzed_count=len(outcome.analyzed),
        cards_sent=cards_sent,
        ops_alerts_sent=ops_alerts_sent,
        used_fallback=outcome.used_fallback,
        is_cold_start=is_cold_start,
        dry_run=dry_run,
        feishu_failed=feishu_failed,
        succeeded_sources=list(fetch_result.succeeded_sources),
        failed_sources=redacted_failed,
        skipped_sources=list(fetch_result.skipped_sources),
        preview_cards=preview_cards,
    )
