"""TDD tests for Task 6: end-to-end pipeline orchestrator, ops alerts, exit codes, and CLI."""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx
import pytest

from market_news_radar.analyzer import AnalysisOutcome, LLMCallError, LLMErrorKind
from market_news_radar.cli import main as cli_main
from market_news_radar.feishu import FeishuDeliveryError
from market_news_radar.models import (
    AnalyzedNewsItem,
    FetchResult,
    RawNewsItem,
    Settings,
    SourceConfig,
)
from market_news_radar.pipeline import run_pipeline
from market_news_radar.state import load_state


def _mk_raw(
    i: int,
    now: datetime,
    *,
    mins_ago: int = 10,
    source_id: str = "s1",
    source_name: str = "CNBC",
    source_tier: int = 1,
    title: str | None = None,
) -> RawNewsItem:
    return RawNewsItem(
        id=f"r{i}",
        native_id=f"n{i}",
        source_id=source_id,
        source_name=source_name,
        source_tier=source_tier,  # type: ignore[arg-type]
        category_hint="macro",
        title=title or f"Unique Market Story Number {i}",
        summary="body",
        url=f"https://cnbc.com/{i}",
        published_at=now - timedelta(minutes=mins_ago),
        language="en",
    )


def _mk_analyzed(
    i: int,
    grade: str,
    now: datetime,
    *,
    mins_ago: int = 10,
    event_key: str | None = None,
    should_push: bool | None = None,
) -> AnalyzedNewsItem:
    return AnalyzedNewsItem(
        raw_id=f"r{i}",
        should_push=(grade in {"S", "A"}) if should_push is None else should_push,
        grade=grade,  # type: ignore[arg-type]
        categories=["宏观"],
        title_zh=f"标题{i}",
        summary_zh="• 核心事实",
        affected_assets=["BTC"],
        sentiment="偏利多",
        logic_zh="盘面逻辑",
        event_key=f"evt-{i}" if event_key is None else event_key,
        source_name="CNBC",
        url=f"https://cnbc.com/{i}",
        published_at=now - timedelta(minutes=mins_ago),
    )


def _mk_source(
    sid: str = "s1",
    name: str = "CNBC",
    tier: int = 1,
    enabled: bool = True,
) -> SourceConfig:
    return SourceConfig(
        id=sid,
        name=name,
        adapter="rss",
        url=f"https://{sid}.example.com/rss",
        category="macro",
        language="en",
        tier=tier,  # type: ignore[arg-type]
        enabled=enabled,
    )


def _write_warm_state(path: Path) -> None:
    path.write_text('{"version":1,"seen":[],"health":{}}', encoding="utf-8")


def test_pipeline_cold_start_caps_push_at_3_within_60m_and_records_all_seen(
    tmp_path: Path,
) -> None:
    now = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc)
    # 5 recent items (10m ago), 1 item at 75m ago (>60m, <=90m), 1 stale item at 180m ago
    raws = [
        _mk_raw(0, now, mins_ago=15),
        _mk_raw(1, now, mins_ago=5),
        _mk_raw(2, now, mins_ago=10),
        _mk_raw(3, now, mins_ago=20),
        _mk_raw(4, now, mins_ago=25),
        _mk_raw(5, now, mins_ago=75),
        _mk_raw(6, now, mins_ago=180),
    ]
    sent: list[dict[str, Any]] = []
    analyzed_inputs: list[str] = []

    class FakeAnalyzer:
        def analyze_candidates(self, items, recent_event_keys=()):
            analyzed_inputs.extend(it.id for it in items)
            # Make r3 grade S (should rank first), others grade A
            out = [
                _mk_analyzed(
                    int(it.id[1:]),
                    "S" if it.id == "r3" else "A",
                    now,
                    mins_ago=int((now - it.published_at).total_seconds() // 60),
                )
                for it in items
            ]
            return AnalysisOutcome(
                analyzed=out,
                dropped_item_ids=[],
                used_fallback=False,
                llm_error=None,
            )

    class FakeFeishu:
        def send_card(self, card, now_ts=None):
            sent.append(card)

    sleeps: list[float] = []
    summary = run_pipeline(
        Settings(feishu_webhook_url="https://hook"),
        [_mk_source()],
        tmp_path / "state.json",
        now=now,
        fetch_fn=lambda s, cfg: FetchResult(
            items=raws,
            succeeded_sources=["s1"],
            failed_sources={},
            skipped_sources=[],
        ),
        analyzer=FakeAnalyzer(),
        feishu=FakeFeishu(),
        sleep_fn=sleeps.append,
    )

    assert summary.exit_code == 0
    assert summary.is_cold_start is True
    assert summary.cards_sent == 3
    assert len(sent) == 3
    # Item 5 (75m ago) and Item 6 (180m ago) must not be eligible for cold-start push
    assert "r5" not in analyzed_inputs and "r6" not in analyzed_inputs
    # S-grade r3 comes first (red), followed by newest A items r1 (5m) and r2 (10m)
    assert sent[0]["header"]["template"] == "red"
    assert "标题3" in sent[0]["header"]["title"]["content"]
    assert "标题1" in sent[1]["header"]["title"]["content"]
    assert "标题2" in sent[2]["header"]["title"]["content"]
    # 3 cards => 2 intervals of 0.5s
    assert sleeps == [0.5, 0.5]

    # ALL 7 fetched items recorded in state
    state, cold = load_state(tmp_path / "state.json")
    assert cold is False
    assert len(state.seen) == 7


def test_pipeline_init_state_marks_all_seen_without_calling_llm_or_feishu(
    tmp_path: Path,
) -> None:
    now = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc)
    raws = [_mk_raw(0, now, mins_ago=5), _mk_raw(1, now, mins_ago=120)]

    class BoomAnalyzer:
        def analyze_candidates(self, items, recent_event_keys=()):
            raise AssertionError("LLM must not be called during --init-state")

    class BoomFeishu:
        def send_card(self, card, now_ts=None):
            raise AssertionError("Feishu must not be called during --init-state")

    summary = run_pipeline(
        Settings(feishu_webhook_url="https://hook"),
        [_mk_source()],
        tmp_path / "state.json",
        init_state=True,
        now=now,
        fetch_fn=lambda s, cfg: FetchResult(
            items=raws,
            succeeded_sources=["s1"],
            failed_sources={},
            skipped_sources=[],
        ),
        analyzer=BoomAnalyzer(),
        feishu=BoomFeishu(),
        sleep_fn=lambda _: None,
    )

    assert summary.exit_code == 0
    assert summary.cards_sent == 0
    assert summary.fetched_count == 2
    state, cold = load_state(tmp_path / "state.json")
    assert cold is False
    assert {e.native_key for e in state.seen} == {"s1:n0", "s1:n1"}


def test_pipeline_a_grade_overflow_bundles_6th_plus_into_single_digest(
    tmp_path: Path,
) -> None:
    now = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc)
    state_path = tmp_path / "state.json"
    _write_warm_state(state_path)
    raws = [_mk_raw(i, now, mins_ago=i + 1) for i in range(7)]
    sent: list[dict[str, Any]] = []

    class FakeAnalyzer:
        def analyze_candidates(self, items, recent_event_keys=()):
            return AnalysisOutcome(
                analyzed=[_mk_analyzed(i, "A", now, mins_ago=i + 1) for i in range(7)],
                dropped_item_ids=[],
                used_fallback=False,
                llm_error=None,
            )

    class FakeFeishu:
        def send_card(self, card, now_ts=None):
            sent.append(card)

    summary = run_pipeline(
        Settings(feishu_webhook_url="https://hook"),
        [_mk_source()],
        state_path,
        now=now,
        fetch_fn=lambda s, cfg: FetchResult(
            items=raws,
            succeeded_sources=["s1"],
            failed_sources={},
            skipped_sources=[],
        ),
        analyzer=FakeAnalyzer(),
        feishu=FakeFeishu(),
        sleep_fn=lambda _: None,
    )

    assert summary.exit_code == 0
    assert summary.cards_sent == 6  # 5 solo orange A cards + 1 turquoise digest card
    assert [c["header"]["template"] for c in sent] == [
        "orange",
        "orange",
        "orange",
        "orange",
        "orange",
        "turquoise",
    ]
    state, _ = load_state(state_path)
    assert len(state.seen) == 7


def test_pipeline_does_not_mark_seen_when_feishu_fails_and_exits_1(
    tmp_path: Path,
) -> None:
    now = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc)
    state_path = tmp_path / "state.json"
    _write_warm_state(state_path)
    raws = [_mk_raw(0, now), _mk_raw(1, now)]

    class FakeAnalyzer:
        def analyze_candidates(self, items, recent_event_keys=()):
            return AnalysisOutcome(
                analyzed=[_mk_analyzed(0, "S", now)],
                dropped_item_ids=["r1"],
                used_fallback=False,
                llm_error=None,
            )

    class FailingFeishu:
        def send_card(self, card, now_ts=None):
            raise FeishuDeliveryError("rejected", code=19021, retryable=False)

    summary = run_pipeline(
        Settings(feishu_webhook_url="https://hook"),
        [_mk_source()],
        state_path,
        now=now,
        fetch_fn=lambda s, cfg: FetchResult(
            items=raws,
            succeeded_sources=["s1"],
            failed_sources={},
            skipped_sources=[],
        ),
        analyzer=FakeAnalyzer(),
        feishu=FailingFeishu(),
        sleep_fn=lambda _: None,
    )

    assert summary.exit_code == 1
    assert summary.feishu_failed is True
    assert summary.cards_sent == 0
    state, _ = load_state(state_path)
    seen_keys = {e.native_key for e in state.seen}
    assert "s1:n1" in seen_keys  # rejected B/C item IS marked seen
    assert "s1:n0" not in seen_keys  # failed S item NOT marked seen so next run retries


def test_pipeline_blank_webhook_with_deliverable_cards_fails_cleanly(
    tmp_path: Path,
) -> None:
    now = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc)
    state_path = tmp_path / "state.json"
    _write_warm_state(state_path)
    raws = [_mk_raw(0, now)]

    class FakeAnalyzer:
        def analyze_candidates(self, items, recent_event_keys=()):
            return AnalysisOutcome(
                analyzed=[_mk_analyzed(0, "S", now)],
                dropped_item_ids=[],
                used_fallback=False,
                llm_error=None,
            )

    summary = run_pipeline(
        Settings(feishu_webhook_url=""),
        [_mk_source()],
        state_path,
        now=now,
        fetch_fn=lambda s, cfg: FetchResult(
            items=raws,
            succeeded_sources=["s1"],
            failed_sources={},
            skipped_sources=[],
        ),
        analyzer=FakeAnalyzer(),
        feishu=None,
        sleep_fn=lambda _: None,
    )

    assert summary.exit_code == 1
    assert summary.feishu_failed is True
    assert summary.cards_sent == 0
    state, _ = load_state(state_path)
    assert state.seen == []


def test_pipeline_dry_run_previews_cards_without_mutating_state_or_calling_feishu(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    now = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc)
    state_path = tmp_path / "state.json"
    raws = [_mk_raw(0, now, mins_ago=5)]

    class FakeAnalyzer:
        def analyze_candidates(self, items, recent_event_keys=()):
            return AnalysisOutcome(
                analyzed=[_mk_analyzed(0, "S", now, mins_ago=5)],
                dropped_item_ids=[],
                used_fallback=True,
                llm_error=LLMCallError(
                    "402", kind=LLMErrorKind.PERMANENT_AUTH_OR_QUOTA, status_code=402
                ),
            )

    class BoomFeishu:
        def send_card(self, card, now_ts=None):
            raise AssertionError("Feishu must not be called in dry_run")

    summary = run_pipeline(
        Settings(feishu_webhook_url="https://hook"),
        [_mk_source()],
        state_path,
        dry_run=True,
        now=now,
        fetch_fn=lambda s, cfg: FetchResult(
            items=raws,
            succeeded_sources=["s1"],
            failed_sources={},
            skipped_sources=[],
        ),
        analyzer=FakeAnalyzer(),
        feishu=BoomFeishu(),
        sleep_fn=lambda _: None,
    )

    assert summary.exit_code == 0
    assert summary.dry_run is True
    assert summary.cards_sent == 0
    assert summary.ops_alerts_sent == 0
    assert len(summary.preview_cards) == 1
    assert summary.preview_cards[0]["header"]["template"] == "blue"
    assert not state_path.exists()
    out = capsys.readouterr().out
    assert "标题0" in out


def test_pipeline_noise_event_dedup_and_min_push_grade_s(tmp_path: Path) -> None:
    now = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc)
    state_path = tmp_path / "state.json"
    _write_warm_state(state_path)
    raws = [
        _mk_raw(0, now, title="Sponsored: Top 5 Coins to Buy Price Prediction"),
        _mk_raw(1, now, title="Federal Reserve holds rates steady"),
        _mk_raw(2, now, title="Mid-tier company earnings update"),
    ]
    seen_event_keys_passed: list[list[str]] = []
    sent: list[dict[str, Any]] = []

    class FakeAnalyzer:
        def analyze_candidates(self, items, recent_event_keys=()):
            seen_event_keys_passed.append(list(recent_event_keys))
            out = []
            for it in items:
                if it.id == "r1":
                    out.append(_mk_analyzed(1, "S", now, event_key="fed-hold-2026-12"))
                elif it.id == "r2":
                    out.append(_mk_analyzed(2, "A", now, event_key="mid-tier-2026-12"))
                elif it.id == "r3":
                    out.append(_mk_analyzed(3, "S", now, event_key="fed-hold-2026-12"))
            return AnalysisOutcome(
                analyzed=out,
                dropped_item_ids=[],
                used_fallback=False,
                llm_error=None,
            )

    class FakeFeishu:
        def send_card(self, card, now_ts=None):
            sent.append(card)

    # Run 1 with min_push_grade="S": r0 noise marked seen, r1 pushed, r2 (grade A) suppressed & marked seen
    summary1 = run_pipeline(
        Settings(feishu_webhook_url="https://hook", min_push_grade="S"),
        [_mk_source()],
        state_path,
        now=now,
        fetch_fn=lambda s, cfg: FetchResult(
            items=raws,
            succeeded_sources=["s1"],
            failed_sources={},
            skipped_sources=[],
        ),
        analyzer=FakeAnalyzer(),
        feishu=FakeFeishu(),
        sleep_fn=lambda _: None,
    )
    assert summary1.exit_code == 0
    assert summary1.candidate_count == 2  # r0 filtered by noise blocklist
    assert summary1.cards_sent == 1
    state1, _ = load_state(state_path)
    assert {e.native_key for e in state1.seen} == {"s1:n0", "s1:n1", "s1:n2"}

    # Run 2: new item r3 with different URL/title but same event_key -> passed in recent_event_keys & suppressed
    raws2 = [_mk_raw(3, now + timedelta(minutes=10), title="Completely different follow-up wording")]
    summary2 = run_pipeline(
        Settings(feishu_webhook_url="https://hook", min_push_grade="S"),
        [_mk_source()],
        state_path,
        now=now + timedelta(minutes=10),
        fetch_fn=lambda s, cfg: FetchResult(
            items=raws2,
            succeeded_sources=["s1"],
            failed_sources={},
            skipped_sources=[],
        ),
        analyzer=FakeAnalyzer(),
        feishu=FakeFeishu(),
        sleep_fn=lambda _: None,
    )
    assert summary2.exit_code == 0
    assert summary2.cards_sent == 0
    assert "fed-hold-2026-12" in seen_event_keys_passed[-1]
    state2, _ = load_state(state_path)
    assert "s1:n3" in {e.native_key for e in state2.seen}


def test_pipeline_sends_rate_limited_ops_alert_on_llm_402_once_per_24h(
    tmp_path: Path,
) -> None:
    now = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc)
    state_path = tmp_path / "state.json"
    _write_warm_state(state_path)
    sent: list[dict[str, Any]] = []

    class QuotaAnalyzer:
        def analyze_candidates(self, items, recent_event_keys=()):
            return AnalysisOutcome(
                analyzed=[],
                dropped_item_ids=[],
                used_fallback=True,
                llm_error=LLMCallError(
                    "402", kind=LLMErrorKind.PERMANENT_AUTH_OR_QUOTA, status_code=402
                ),
            )

    class FakeFeishu:
        def send_card(self, card, now_ts=None):
            sent.append(card)

    raws = [_mk_raw(0, now)]
    run_pipeline(
        Settings(feishu_webhook_url="https://hook"),
        [_mk_source()],
        state_path,
        now=now,
        fetch_fn=lambda s, cfg: FetchResult(
            items=raws,
            succeeded_sources=["s1"],
            failed_sources={},
            skipped_sources=[],
        ),
        analyzer=QuotaAnalyzer(),
        feishu=FakeFeishu(),
        sleep_fn=lambda _: None,
    )
    run_pipeline(
        Settings(feishu_webhook_url="https://hook"),
        [_mk_source()],
        state_path,
        now=now + timedelta(hours=1),
        fetch_fn=lambda s, cfg: FetchResult(
            items=[_mk_raw(0, now + timedelta(hours=1))],
            succeeded_sources=["s1"],
            failed_sources={},
            skipped_sources=[],
        ),
        analyzer=QuotaAnalyzer(),
        feishu=FakeFeishu(),
        sleep_fn=lambda _: None,
    )
    grey_alerts = [c for c in sent if c["header"]["template"] == "grey"]
    assert len(grey_alerts) == 1  # cooled down for 24h


def test_pipeline_llm_transient_streak_6_and_source_health_alerts(
    tmp_path: Path,
) -> None:
    now = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc)
    state_path = tmp_path / "state.json"
    _write_warm_state(state_path)
    sent: list[dict[str, Any]] = []

    class TransientAnalyzer:
        def analyze_candidates(self, items, recent_event_keys=()):
            return AnalysisOutcome(
                analyzed=[],
                dropped_item_ids=[],
                used_fallback=True,
                llm_error=LLMCallError("timeout", kind=LLMErrorKind.TRANSIENT, status_code=None),
            )

    class FakeFeishu:
        def send_card(self, card, now_ts=None):
            sent.append(card)

    sources = [_mk_source("s1", "CNBC", tier=1), _mk_source("s2", "Yahoo", tier=2)]

    # 5 transient runs -> 0 alerts
    for step in range(5):
        t = now + timedelta(minutes=10 * step)
        run_pipeline(
            Settings(feishu_webhook_url="https://hook"),
            sources,
            state_path,
            now=t,
            fetch_fn=lambda s, cfg, t=t: FetchResult(
                items=[_mk_raw(step, t)],
                succeeded_sources=["s1", "s2"],
                failed_sources={},
                skipped_sources=[],
            ),
            analyzer=TransientAnalyzer(),
            feishu=FakeFeishu(),
            sleep_fn=lambda _: None,
        )
    assert len(sent) == 0

    # 6th transient run -> 1 grey ops alert
    t6 = now + timedelta(minutes=50)
    summary6 = run_pipeline(
        Settings(feishu_webhook_url="https://hook"),
        sources,
        state_path,
        now=t6,
        fetch_fn=lambda s, cfg: FetchResult(
            items=[_mk_raw(6, t6)],
            succeeded_sources=["s1", "s2"],
            failed_sources={},
            skipped_sources=[],
        ),
        analyzer=TransientAnalyzer(),
        feishu=FakeFeishu(),
        sleep_fn=lambda _: None,
    )
    assert summary6.exit_code == 0
    assert summary6.ops_alerts_sent == 1
    assert sent[-1]["header"]["template"] == "grey"

    # Majority source failure (1 of 2 = 50% fails) for 2 runs -> no new alert; 3rd run -> 1 new alert
    for step in range(3):
        t = t6 + timedelta(minutes=10 * (step + 1))
        summary = run_pipeline(
            Settings(feishu_webhook_url="https://hook"),
            sources,
            state_path,
            now=t,
            fetch_fn=lambda s, cfg: FetchResult(
                items=[],
                succeeded_sources=["s2"],
                failed_sources={"s1": "HTTP 503"},
                skipped_sources=[],
            ),
            analyzer=TransientAnalyzer(),
            feishu=FakeFeishu(),
            sleep_fn=lambda _: None,
        )
        assert summary.exit_code == 0
        expected_alerts = 1 if step == 2 else 0
        assert summary.ops_alerts_sent == expected_alerts


def test_pipeline_tier1_36_failures_and_all_sources_failed_exit_1(
    tmp_path: Path,
) -> None:
    now = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc)
    state_path = tmp_path / "state.json"
    # Pre-seed s1 (Tier 1) at 35 consecutive failures, while s2 & s3 succeed (<50% failed)
    state_path.write_text(
        '{"version":1,"seen":[],"health":{"sources":{"s1":{"consecutive_failures":35,"last_error":"timeout","last_alert_at":null}}}}',
        encoding="utf-8",
    )
    sources = [
        _mk_source("s1", "Fed", tier=1),
        _mk_source("s2", "CNBC", tier=1),
        _mk_source("s3", "Yahoo", tier=2),
    ]
    sent: list[dict[str, Any]] = []

    class FakeFeishu:
        def send_card(self, card, now_ts=None):
            sent.append(card)

    # 36th failure on Tier-1 s1 -> triggers Tier-1 ops alert, exit_code=0
    summary = run_pipeline(
        Settings(feishu_webhook_url="https://hook"),
        sources,
        state_path,
        now=now,
        fetch_fn=lambda s, cfg: FetchResult(
            items=[],
            succeeded_sources=["s2", "s3"],
            failed_sources={"s1": "timeout"},
            skipped_sources=[],
        ),
        feishu=FakeFeishu(),
        sleep_fn=lambda _: None,
    )
    assert summary.exit_code == 0
    assert summary.ops_alerts_sent == 1
    state, _ = load_state(state_path)
    assert state.health.sources["s1"].consecutive_failures == 36
    assert state.health.sources["s1"].last_alert_at is not None

    # Now 100% of enabled non-skipped sources fail -> persist state, send ops alert, return exit_code=1
    t2 = now + timedelta(minutes=10)
    summary_all_fail = run_pipeline(
        Settings(feishu_webhook_url="https://hook"),
        sources,
        state_path,
        now=t2,
        fetch_fn=lambda s, cfg: FetchResult(
            items=[],
            succeeded_sources=[],
            failed_sources={"s1": "down", "s2": "down", "s3": "down"},
            skipped_sources=[],
        ),
        feishu=FakeFeishu(),
        sleep_fn=lambda _: None,
    )
    assert summary_all_fail.exit_code == 1
    assert summary_all_fail.ops_alerts_sent == 1
    state2, _ = load_state(state_path)
    assert state2.health.sources["s2"].consecutive_failures == 1
    assert state2.health.majority_failure_streak == 1
    assert state2.health.majority_last_alert_at is not None


def test_cli_check_sources_and_test_feishu_and_log_redaction(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    sources_yaml = tmp_path / "sources.yaml"
    sources_yaml.write_text(
        """sources:
  - id: ok_src
    name: OK Feed
    adapter: rss
    url: https://ok.test/rss
    category: macro
    language: en
    tier: 1
    enabled: true
  - id: bad_src
    name: Bad Feed
    adapter: rss
    url: https://bad.test/rss
    category: crypto
    language: en
    tier: 2
    enabled: true
""",
        encoding="utf-8",
    )
    env_file = tmp_path / ".env"
    secret_hook = "https://open.feishu.cn/open-apis/bot/v2/hook/super-secret-hook-token"
    env_file.write_text(
        f"FEISHU_WEBHOOK_URL={secret_hook}\nFEISHU_WEBHOOK_SECRET=top-secret-sign-key\nLLM_API_KEY=sk-secret-key-9999\n",
        encoding="utf-8",
    )

    # Mock fetch_all_sources used by check-sources
    now = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc)

    def fake_fetch(sources, settings, client_factory=None):
        src = sources[0]
        if src.id == "ok_src":
            return FetchResult(
                items=[_mk_raw(0, now, source_id="ok_src", source_name="OK Feed")],
                succeeded_sources=["ok_src"],
                failed_sources={},
                skipped_sources=[],
            )
        return FetchResult(
            items=[],
            succeeded_sources=[],
            failed_sources={"bad_src": f"ConnectError to {secret_hook}"},
            skipped_sources=[],
        )

    monkeypatch.setattr("market_news_radar.cli.fetch_all_sources", fake_fetch)

    rc = cli_main(
        ["check-sources", "--sources", str(sources_yaml), "--env-file", str(env_file)]
    )
    assert rc == 0
    out = capsys.readouterr().out
    assert "ok_src" in out and "bad_src" in out
    assert "super-secret-hook-token" not in out

    # Test root logger redaction installed by CLI
    logging.getLogger("market_news_radar.test_probe").warning(
        "Leaked %s %s %s", secret_hook, "top-secret-sign-key", "sk-secret-key-9999"
    )
    err = capsys.readouterr().err
    assert "super-secret-hook-token" not in err
    assert "top-secret-sign-key" not in err
    assert "sk-secret-key-9999" not in err

    # Test `test-feishu` command with mocked httpx transport
    sent_payloads: list[dict[str, Any]] = []

    def feishu_handler(req: httpx.Request) -> httpx.Response:
        sent_payloads.append(req.read().decode("utf-8"))  # type: ignore[arg-type]
        return httpx.Response(200, json={"code": 0, "msg": "success"})

    monkeypatch.setattr(
        "market_news_radar.cli._build_feishu_http_client",
        lambda timeout: httpx.Client(transport=httpx.MockTransport(feishu_handler)),
    )
    rc_feishu = cli_main(["test-feishu", "--env-file", str(env_file)])
    assert rc_feishu == 0
    assert len(sent_payloads) == 1
    assert '"sign"' in sent_payloads[0]

    # Test `test-feishu` fails cleanly when webhook missing
    empty_env = tmp_path / "empty.env"
    empty_env.write_text("", encoding="utf-8")
    monkeypatch.delenv("FEISHU_WEBHOOK_URL", raising=False)
    monkeypatch.delenv("FEISHU_WEBHOOK_SECRET", raising=False)
    rc_missing = cli_main(["test-feishu", "--env-file", str(empty_env)])
    assert rc_missing == 1


def test_pipeline_partial_digest_failure_preserves_consistency(tmp_path: Path) -> None:
    now = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc)
    state_path = tmp_path / "state.json"
    _write_warm_state(state_path)
    raws = [_mk_raw(i, now, mins_ago=i + 1) for i in range(7)]

    class FakeAnalyzer:
        def analyze_candidates(self, items, recent_event_keys=()):
            return AnalysisOutcome(
                analyzed=[_mk_analyzed(i, "A", now, mins_ago=i + 1) for i in range(7)],
                dropped_item_ids=[],
                used_fallback=False,
                llm_error=None,
            )

    class FailOnDigestFeishu:
        def send_card(self, card, now_ts=None):
            if card["header"]["template"] == "turquoise":
                raise FeishuDeliveryError("rate limit exhausted", code=11232, retryable=True)

    summary = run_pipeline(
        Settings(feishu_webhook_url="https://hook"),
        [_mk_source()],
        state_path,
        now=now,
        fetch_fn=lambda s, cfg: FetchResult(
            items=raws,
            succeeded_sources=["s1"],
            failed_sources={},
            skipped_sources=[],
        ),
        analyzer=FakeAnalyzer(),
        feishu=FailOnDigestFeishu(),
        sleep_fn=lambda _: None,
    )

    assert summary.exit_code == 1
    assert summary.feishu_failed is True
    assert summary.cards_sent == 5
    state, _ = load_state(state_path)
    seen_keys = {e.native_key for e in state.seen}
    # Items 0..4 sent as solo cards -> marked seen; items 5..6 in failed digest -> NOT marked seen
    assert seen_keys == {f"s1:n{i}" for i in range(5)}


def test_pipeline_warm_fallback_keeps_unmatched_unseen_until_llm_recovers(
    tmp_path: Path,
) -> None:
    now = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc)
    state_path = tmp_path / "state.json"
    _write_warm_state(state_path)
    raws = [
        _mk_raw(0, now, mins_ago=5, title="Binance Will List ABC Token"),
        _mk_raw(1, now, mins_ago=5, title="Major bank reports strong quarterly inflows"),
    ]
    sent: list[dict[str, Any]] = []

    class FallbackAnalyzer:
        def analyze_candidates(self, items, recent_event_keys=()):
            return AnalysisOutcome(
                analyzed=[_mk_analyzed(0, "S", now, mins_ago=5)],
                dropped_item_ids=[],
                used_fallback=True,
                llm_error=LLMCallError("503", kind=LLMErrorKind.TRANSIENT, status_code=503),
            )

    class RecoveredAnalyzer:
        def __init__(self) -> None:
            self.received_ids: list[str] = []

        def analyze_candidates(self, items, recent_event_keys=()):
            self.received_ids = [it.id for it in items]
            return AnalysisOutcome(
                analyzed=[_mk_analyzed(1, "A", now, mins_ago=5)],
                dropped_item_ids=[],
                used_fallback=False,
                llm_error=None,
            )

    class FakeFeishu:
        def send_card(self, card, now_ts=None):
            sent.append(card)

    # Run 1: fallback pushes r0 as blue card; r1 remains unseen
    s1 = run_pipeline(
        Settings(feishu_webhook_url="https://hook"),
        [_mk_source()],
        state_path,
        now=now,
        fetch_fn=lambda s, cfg: FetchResult(
            items=raws,
            succeeded_sources=["s1"],
            failed_sources={},
            skipped_sources=[],
        ),
        analyzer=FallbackAnalyzer(),
        feishu=FakeFeishu(),
        sleep_fn=lambda _: None,
    )
    assert s1.exit_code == 0 and s1.used_fallback is True and s1.cards_sent == 1
    assert sent[0]["header"]["template"] == "blue"
    st1, _ = load_state(state_path)
    assert {e.native_key for e in st1.seen} == {"s1:n0"}
    assert st1.health.llm.consecutive_failures == 1

    # Run 2: LLM recovers, receives r1, pushes orange card, resets LLM health
    rec = RecoveredAnalyzer()
    s2 = run_pipeline(
        Settings(feishu_webhook_url="https://hook"),
        [_mk_source()],
        state_path,
        now=now + timedelta(minutes=10),
        fetch_fn=lambda s, cfg: FetchResult(
            items=raws,
            succeeded_sources=["s1"],
            failed_sources={},
            skipped_sources=[],
        ),
        analyzer=rec,
        feishu=FakeFeishu(),
        sleep_fn=lambda _: None,
    )
    assert s2.exit_code == 0 and s2.used_fallback is False and s2.cards_sent == 1
    assert rec.received_ids == ["r1"]
    assert sent[1]["header"]["template"] == "orange"
    st2, _ = load_state(state_path)
    assert st2.health.llm.consecutive_failures == 0
    assert st2.health.llm.last_error is None


def test_pipeline_corrupt_state_recovers_as_cold_start_and_dry_run_never_mutates_existing_file(
    tmp_path: Path,
) -> None:
    now = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc)
    state_path = tmp_path / "state.json"
    state_path.write_text("{truncated-corrupt-json", encoding="utf-8")
    raws = [_mk_raw(i, now, mins_ago=5) for i in range(4)]

    class FakeAnalyzer:
        def analyze_candidates(self, items, recent_event_keys=()):
            return AnalysisOutcome(
                analyzed=[_mk_analyzed(int(it.id[1:]), "A", now, mins_ago=5) for it in items],
                dropped_item_ids=[],
                used_fallback=False,
                llm_error=None,
            )

    class FakeFeishu:
        def send_card(self, card, now_ts=None):
            pass

    # First recover corrupt state cleanly on real run
    summary = run_pipeline(
        Settings(feishu_webhook_url="https://hook"),
        [_mk_source()],
        state_path,
        now=now,
        fetch_fn=lambda s, cfg: FetchResult(
            items=raws,
            succeeded_sources=["s1"],
            failed_sources={},
            skipped_sources=[],
        ),
        analyzer=FakeAnalyzer(),
        feishu=FakeFeishu(),
        sleep_fn=lambda _: None,
    )
    assert summary.is_cold_start is True and summary.cards_sent == 3 and summary.exit_code == 0
    before_bytes = state_path.read_text(encoding="utf-8")

    # Now dry_run with a new item r99 -> existing state file bytes must remain untouched
    summary_dry = run_pipeline(
        Settings(feishu_webhook_url="https://hook"),
        [_mk_source()],
        state_path,
        dry_run=True,
        now=now + timedelta(minutes=5),
        fetch_fn=lambda s, cfg: FetchResult(
            items=[
                raws[0],
                _mk_raw(
                    99,
                    now + timedelta(minutes=5),
                    mins_ago=1,
                    title="Nvidia unveils next-generation Blackwell Ultra GPU roadmap",
                ),
            ],
            succeeded_sources=["s1"],
            failed_sources={},
            skipped_sources=[],
        ),
        analyzer=FakeAnalyzer(),
        feishu=FakeFeishu(),
        sleep_fn=lambda _: None,
    )
    assert summary_dry.exit_code == 0
    assert summary_dry.candidate_count == 1  # r0 deduplicated against existing state
    assert len(summary_dry.preview_cards) == 1
    assert state_path.read_text(encoding="utf-8") == before_bytes


def test_pipeline_cooldown_resets_after_24h_tier2_no_alert_and_source_recovery_resets(
    tmp_path: Path,
) -> None:
    now = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc)
    state_path = tmp_path / "state.json"
    # Tier-2 s3 at 40 failures must NOT trigger Tier-1 alert
    state_path.write_text(
        '{"version":1,"seen":[],"health":{"sources":{"s3":{"consecutive_failures":40,"last_error":"err","last_alert_at":null}}}}',
        encoding="utf-8",
    )
    sources = [
        _mk_source("s1", "Fed", tier=1),
        _mk_source("s2", "CNBC", tier=1),
        _mk_source("s3", "Yahoo", tier=2),
    ]
    sent: list[dict[str, Any]] = []

    class QuotaAnalyzer:
        def analyze_candidates(self, items, recent_event_keys=()):
            return AnalysisOutcome(
                analyzed=[],
                dropped_item_ids=[],
                used_fallback=True,
                llm_error=LLMCallError(
                    "401", kind=LLMErrorKind.PERMANENT_AUTH_OR_QUOTA, status_code=401
                ),
            )

    class FakeFeishu:
        def send_card(self, card, now_ts=None):
            sent.append(card)

    # t0: s3 (Tier 2) fails (41st time, <50% of 3 sources), LLM 401 -> only 1 alert (for LLM, NOT Tier 2)
    run_pipeline(
        Settings(feishu_webhook_url="https://hook"),
        sources,
        state_path,
        now=now,
        fetch_fn=lambda s, cfg: FetchResult(
            items=[_mk_raw(0, now)],
            succeeded_sources=["s1", "s2"],
            failed_sources={"s3": "down"},
            skipped_sources=[],
        ),
        analyzer=QuotaAnalyzer(),
        feishu=FakeFeishu(),
        sleep_fn=lambda _: None,
    )
    assert len(sent) == 1

    # t0 + 23h: cooled down, AND s3 recovers -> s3 consecutive_failures resets to 0
    t23 = now + timedelta(hours=23)
    run_pipeline(
        Settings(feishu_webhook_url="https://hook"),
        sources,
        state_path,
        now=t23,
        fetch_fn=lambda s, cfg: FetchResult(
            items=[_mk_raw(1, t23)],
            succeeded_sources=["s1", "s2", "s3"],
            failed_sources={},
            skipped_sources=[],
        ),
        analyzer=QuotaAnalyzer(),
        feishu=FakeFeishu(),
        sleep_fn=lambda _: None,
    )
    assert len(sent) == 1
    st_mid, _ = load_state(state_path)
    assert st_mid.health.sources["s3"].consecutive_failures == 0
    assert st_mid.health.sources["s3"].last_error is None

    # t0 + 24h: cooldown expired -> 2nd LLM 401 alert fires
    t24 = now + timedelta(hours=24)
    run_pipeline(
        Settings(feishu_webhook_url="https://hook"),
        sources,
        state_path,
        now=t24,
        fetch_fn=lambda s, cfg: FetchResult(
            items=[_mk_raw(2, t24)],
            succeeded_sources=["s1", "s2", "s3"],
            failed_sources={},
            skipped_sources=[],
        ),
        analyzer=QuotaAnalyzer(),
        feishu=FakeFeishu(),
        sleep_fn=lambda _: None,
    )
    assert len(sent) == 2


def test_cli_run_check_sources_all_fail_and_test_feishu_rejection(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    sources_yaml = tmp_path / "sources.yaml"
    sources_yaml.write_text(
        """sources:
  - id: s1
    name: Feed One
    adapter: rss
    url: https://s1.test/rss
    category: macro
    language: en
    tier: 1
    enabled: true
""",
        encoding="utf-8",
    )
    env_file = tmp_path / ".env"
    secret_hook = "https://open.feishu.cn/open-apis/bot/v2/hook/leak-check-token-888"
    env_file.write_text(
        f"FEISHU_WEBHOOK_URL={secret_hook}\nFEISHU_WEBHOOK_SECRET=sign-secret-888\n",
        encoding="utf-8",
    )
    state_file = tmp_path / "state.json"

    # CLI `run --init-state`
    now = datetime.now(timezone.utc)
    monkeypatch.setattr(
        "market_news_radar.pipeline.fetch_all_sources",
        lambda sources, settings: FetchResult(
            items=[_mk_raw(0, now, mins_ago=2)],
            succeeded_sources=["s1"],
            failed_sources={},
            skipped_sources=[],
        ),
    )
    rc_init = cli_main(
        [
            "run",
            "--init-state",
            "--state-file",
            str(state_file),
            "--sources",
            str(sources_yaml),
            "--env-file",
            str(env_file),
        ]
    )
    assert rc_init == 0
    assert state_file.exists()

    # CLI `check-sources` returns 1 when 0 sources succeed
    monkeypatch.setattr(
        "market_news_radar.cli.fetch_all_sources",
        lambda sources, settings, client_factory=None: FetchResult(
            items=[],
            succeeded_sources=[],
            failed_sources={"s1": "TimeoutError"},
            skipped_sources=[],
        ),
    )
    rc_all_bad = cli_main(
        ["check-sources", "--sources", str(sources_yaml), "--env-file", str(env_file)]
    )
    assert rc_all_bad == 1

    # CLI `test-feishu` returns 1 on HTTP 200 code=19021 and never leaks hook token
    monkeypatch.setattr(
        "market_news_radar.cli._build_feishu_http_client",
        lambda timeout: httpx.Client(
            transport=httpx.MockTransport(
                lambda req: httpx.Response(
                    200,
                    json={"code": 19021, "msg": f"sign fail for {secret_hook}"},
                )
            )
        ),
    )
    rc_bad_sign = cli_main(["test-feishu", "--env-file", str(env_file)])
    assert rc_bad_sign == 1
    out = capsys.readouterr().out
    assert "leak-check-token-888" not in out


def test_cli_unhandled_settings_error_still_redacts_secrets(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    bad_env = tmp_path / "bad.env"
    secret_hook = "https://open.feishu.cn/open-apis/bot/v2/hook/invalid-cfg-token-555"
    bad_env.write_text(
        f"FEISHU_WEBHOOK_URL={secret_hook}\n"
        f"LLM_API_KEY=sk-invalid-cfg-555\n"
        f"MIN_PUSH_GRADE=INVALID_{secret_hook}\n",
        encoding="utf-8",
    )
    monkeypatch.delenv("MIN_PUSH_GRADE", raising=False)
    monkeypatch.delenv("FEISHU_WEBHOOK_URL", raising=False)
    monkeypatch.delenv("LLM_API_KEY", raising=False)

    rc = cli_main(["run", "--dry-run", "--env-file", str(bad_env)])
    assert rc == 1
    captured = capsys.readouterr()
    combined = captured.out + captured.err
    assert "invalid-cfg-token-555" not in combined
    assert "sk-invalid-cfg-555" not in combined


def test_pipeline_preserves_selected_candidate_when_duplicate_url_spans_sources(
    tmp_path: Path,
) -> None:
    now = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc)
    state_path = tmp_path / "state.json"
    _write_warm_state(state_path)
    shared_url = "https://cnbc.com/shared-story"
    item_t1 = RawNewsItem(
        id="same-url-hash",
        native_id="t1-native",
        source_id="cnbc_top",
        source_name="CNBC Top News",
        source_tier=1,
        category_hint="macro",
        title="Fed signals rate pause",
        summary="body",
        url=shared_url,
        published_at=now - timedelta(minutes=5),
        language="en",
    )
    item_t2 = RawNewsItem(
        id="same-url-hash",
        native_id="t2-native",
        source_id="cnbc_economy",
        source_name="CNBC Economy",
        source_tier=2,
        category_hint="macro",
        title="Fed signals rate pause",
        summary="body",
        url=shared_url,
        published_at=now - timedelta(minutes=5),
        language="en",
    )

    class FakeAnalyzer:
        def analyze_candidates(self, items, recent_event_keys=()):
            assert len(items) == 1 and items[0].source_id == "cnbc_top"
            return AnalysisOutcome(
                analyzed=[
                    AnalyzedNewsItem(
                        raw_id="same-url-hash",
                        should_push=True,
                        grade="S",
                        categories=["宏观"],
                        title_zh="美联储释放暂停加息信号",
                        summary_zh="事实",
                        affected_assets=["SPY"],
                        sentiment="偏利多",
                        logic_zh="逻辑",
                        event_key="fed-pause-2026",
                        source_name="CNBC Top News",
                        url=shared_url,
                        published_at=now - timedelta(minutes=5),
                    )
                ],
                dropped_item_ids=[],
                used_fallback=False,
                llm_error=None,
            )

    class FakeFeishu:
        def send_card(self, card, now_ts=None):
            pass

    sources = [
        _mk_source("cnbc_top", "CNBC Top News", tier=1),
        _mk_source("cnbc_economy", "CNBC Economy", tier=2),
    ]
    summary = run_pipeline(
        Settings(feishu_webhook_url="https://hook"),
        sources,
        state_path,
        now=now,
        fetch_fn=lambda s, cfg: FetchResult(
            items=[item_t1, item_t2],
            succeeded_sources=["cnbc_top", "cnbc_economy"],
            failed_sources={},
            skipped_sources=[],
        ),
        analyzer=FakeAnalyzer(),
        feishu=FakeFeishu(),
        sleep_fn=lambda _: None,
    )
    assert summary.exit_code == 0 and summary.cards_sent == 1
    state, _ = load_state(state_path)
    assert [e.native_key for e in state.seen] == ["cnbc_top:t1-native"]

