from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path

from market_news_radar.filters import fallback_evaluate, filter_fresh, is_noise_item
from market_news_radar.models import RadarState, RawNewsItem, SeenEntry
from market_news_radar.state import (
    canonicalize_url,
    is_duplicate,
    is_event_seen,
    load_state,
    mark_seen,
    normalize_title,
    prune_state,
    save_state,
    title_similarity,
    url_hash,
)


def test_canonicalize_url_strips_utm_and_fragment():
    u = "https://www.cnbc.com/2026/12/24/fed.html?utm_source=rss&ref=1&utm_medium=feed#top"
    assert canonicalize_url(u) == "https://www.cnbc.com/2026/12/24/fed.html?ref=1"

    u2 = "HTTPS://WWW.CNBC.COM/2026/12/24/fed/?fbclid=abc&gclid=xyz&utm_campaign=c#sec"
    assert canonicalize_url(u2) == "https://www.cnbc.com/2026/12/24/fed"

    assert url_hash(u) == url_hash("https://www.cnbc.com/2026/12/24/fed.html?ref=1")


def test_load_state_recovers_from_missing_or_corrupt_json(tmp_path: Path):
    missing = tmp_path / "missing.json"
    state, cold = load_state(missing)
    assert cold is True and state.seen == []

    corrupt = tmp_path / "corrupt.json"
    corrupt.write_text("{broken json", encoding="utf-8")
    state2, cold2 = load_state(corrupt)
    assert cold2 is True and state2.seen == []

    empty = tmp_path / "empty.json"
    empty.write_text("   \n", encoding="utf-8")
    state3, cold3 = load_state(empty)
    assert cold3 is True and state3.seen == []

    bad_schema = tmp_path / "bad_schema.json"
    bad_schema.write_text('{"version": "not-an-int", "seen": "bad"}', encoding="utf-8")
    state4, cold4 = load_state(bad_schema)
    assert cold4 is True and state4.seen == []


def test_save_and_reload_state_persists_atomically_and_marks_warm(tmp_path: Path):
    now = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc)
    state_path = tmp_path / "nested" / "radar_state.json"
    state, cold = load_state(state_path)
    assert cold is True

    item = RawNewsItem(
        id="1",
        native_id="n1",
        source_id="cnbc",
        source_name="CNBC",
        source_tier=1,
        category_hint="macro",
        title="Fed holds rates steady",
        summary="",
        url="https://cnbc.com/fed?utm_source=rss",
        published_at=now - timedelta(minutes=5),
        language="en",
    )
    mark_seen(state, item, now=now, event_key="fomc-hold-2026-12")
    save_state(state, state_path, now=now)

    reloaded, cold_after = load_state(state_path)
    assert cold_after is False
    assert len(reloaded.seen) == 1
    assert reloaded.seen[0].native_key == "cnbc:n1"
    assert reloaded.seen[0].event_key == "fomc-hold-2026-12"
    # Ensure no leftover temp files in directory
    assert [p.name for p in state_path.parent.iterdir()] == ["radar_state.json"]


def test_three_layer_dedup_and_7day_5000_prune(tmp_path: Path):
    now = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc)
    state, _ = load_state(tmp_path / "s.json")
    item1 = RawNewsItem(
        id="1",
        native_id="n1",
        source_id="cnbc",
        source_name="CNBC",
        source_tier=1,
        category_hint="macro",
        title="Federal Reserve holds interest rates steady at December meeting",
        summary="...",
        url="https://cnbc.com/a?utm_source=x",
        published_at=now - timedelta(minutes=5),
        language="en",
    )
    mark_seen(state, item1, now=now, event_key="fomc-rate-hold-2026-12")
    same_url = item1.model_copy(
        update={"id": "2", "native_id": "n2", "url": "https://cnbc.com/a"}
    )
    near_title = item1.model_copy(
        update={
            "id": "3",
            "native_id": "n3",
            "source_id": "mw",
            "url": "https://mw.com/b",
            "title": "Federal Reserve holds interest rates steady at December FOMC meeting",
        }
    )
    assert is_duplicate(same_url, state, now) is True
    assert is_duplicate(near_title, state, now) is True
    assert is_event_seen("fomc-rate-hold-2026-12", state, now) is True

    prune_state(state, now=now + timedelta(days=8), max_age_days=7, max_entries=5000)
    assert state.seen == []


def test_native_id_chinese_similarity_24h_window_and_5000_cap():
    now = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc)
    state = RadarState()

    zh_item = RawNewsItem(
        id="z1",
        native_id="bb-100",
        source_id="blockbeats",
        source_name="BlockBeats",
        source_tier=1,
        category_hint="macro",
        title="【快讯】美联储宣布维持基准利率不变，鲍威尔称不急于降息",
        summary="",
        url="https://theblockbeats.info/flash/100",
        published_at=now - timedelta(minutes=2),
        language="zh",
    )
    mark_seen(state, zh_item, now=now, event_key="fed-hold-zh-2026-12")

    # Same (source_id, native_id) with totally different URL and title
    same_native = zh_item.model_copy(
        update={
            "id": "z2",
            "url": "https://theblockbeats.info/flash/other-slug",
            "title": "完全不同的备用标题",
        }
    )
    assert is_duplicate(same_native, state, now) is True

    # Near-duplicate Chinese title from a different source within 24h
    zh_near = zh_item.model_copy(
        update={
            "id": "z3",
            "native_id": "other-1",
            "source_id": "jinse",
            "url": "https://jinse.cn/lives/1",
            "title": "美联储宣布维持基准利率不变，鲍威尔表示不急于降息",
        }
    )
    assert title_similarity(zh_item.title, zh_near.title) >= 0.78
    assert is_duplicate(zh_near, state, now) is True

    # Distinct Chinese news on same topic should NOT trigger dedup
    zh_distinct = zh_item.model_copy(
        update={
            "id": "z4",
            "native_id": "other-2",
            "source_id": "jinse",
            "url": "https://jinse.cn/lives/2",
            "title": "美联储鲍威尔：劳动力市场正在逐步降温，关税影响仍需评估",
        }
    )
    assert title_similarity(zh_item.title, zh_distinct.title) < 0.78
    assert is_duplicate(zh_distinct, state, now) is False

    # English template differing by asset should NOT falsely collide
    assert (
        title_similarity(
            "Bitcoin surges to $100,000 after ETF inflows",
            "Ethereum surges to $4,000 after ETF inflows",
        )
        < 0.78
    )

    # Title similarity and event_key only apply within the 24h window
    after_25h = now + timedelta(hours=25)
    assert is_duplicate(zh_near, state, after_25h) is False
    assert is_event_seen("fed-hold-zh-2026-12", state, after_25h) is False
    assert is_event_seen("FED-HOLD-ZH-2026-12", state, now) is True
    assert is_event_seen("   ", state, now) is False

    # 5,000-entry pruning cap keeps the newest 5,000 entries
    big_state = RadarState(
        seen=[
            SeenEntry(
                url_hash=f"h{i}",
                native_key=f"s:{i}",
                norm_title=normalize_title(f"Headline number {i}"),
                event_key=None,
                seen_at=now - timedelta(minutes=5050 - i),
            )
            for i in range(5050)
        ]
    )
    prune_state(big_state, now=now, max_age_days=7, max_entries=5000)
    assert len(big_state.seen) == 5000
    assert big_state.seen[0].native_key == "s:50"
    assert big_state.seen[-1].native_key == "s:5049"


def test_freshness_gate_handles_naive_missing_and_future_timestamps():
    now = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc)
    base = dict(
        native_id="x",
        source_id="s",
        source_name="S",
        source_tier=1,
        category_hint="crypto",
        title="T",
        summary="",
        url="https://x.com/1",
        language="en",
    )
    fresh_naive = RawNewsItem(id="1", published_at=datetime(2026, 12, 24, 11, 30), **base)
    stale = RawNewsItem(id="2", published_at=now - timedelta(minutes=120), **base)
    missing_non_flash = RawNewsItem(id="3", published_at=None, is_flash=False, **base)
    missing_flash = RawNewsItem(id="4", published_at=None, is_flash=True, **base)
    slight_future = RawNewsItem(id="5", published_at=now + timedelta(minutes=3), **base)
    far_future = RawNewsItem(id="6", published_at=now + timedelta(minutes=30), **base)
    # 19:00 UTC+8 == 11:00 UTC (60 minutes old -> fresh)
    bj_tz = timezone(timedelta(hours=8))
    aware_non_utc = RawNewsItem(
        id="7", published_at=datetime(2026, 12, 24, 19, 0, tzinfo=bj_tz), **base
    )

    kept = {
        i.id
        for i in filter_fresh(
            [
                fresh_naive,
                stale,
                missing_non_flash,
                missing_flash,
                slight_future,
                far_future,
                aware_non_utc,
            ],
            now=now,
            max_age_minutes=90,
        )
    }
    assert kept == {"1", "4", "5", "7"}


def test_noise_blocklist_and_stier_fallback():
    now = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc)
    base = dict(
        native_id="x",
        source_id="ct",
        source_name="CT",
        source_tier=2,
        category_hint="crypto",
        summary="",
        url="https://x.com/1",
        published_at=now,
        language="en",
    )
    noise = RawNewsItem(
        id="1",
        title="Sponsored: Top 5 Altcoins to Buy This Week Price Prediction",
        **base,
    )
    catalyst = RawNewsItem(
        id="2", title="Binance Will List XYZ Token on Spot Market", **base
    )
    fluff = RawNewsItem(
        id="3", title="Local developer hosts small meetup in Austin", **base
    )
    assert is_noise_item(noise) is True
    assert is_noise_item(catalyst) is False

    for noisy_title in [
        "Press Release: New Meme Coin Presale",
        "Bitcoin Price Analysis: Bears Eye Support",
        "Crypto Weekly Recap: Everything You Missed",
        "Top 10 Stocks to Buy in 2027",
        "Listen to our new market Podcast episode",
        "Free Webinar on Trading Indicators",
        "Advertorial: Best Wallet App",
    ]:
        assert is_noise_item(RawNewsItem(id="n", title=noisy_title, **base)) is True

    out = fallback_evaluate([catalyst, fluff])
    assert len(out) == 1 and out[0].raw_id == "2" and out[0].grade == "S"
    assert out[0].should_push is True
    assert out[0].sentiment == "中性观望"
    assert out[0].logic_zh == "规则兜底：命中 S 级突发关键词（未经过 AI 深度分析）"
    assert "币圈" in out[0].categories


def test_fallback_evaluate_covers_macro_crypto_us_stock_and_missing_published_at():
    fixed_now = datetime(2026, 12, 24, 15, 30, tzinfo=timezone.utc)
    macro_zh = RawNewsItem(
        id="m1",
        native_id="m1",
        source_id="bb",
        source_name="BlockBeats",
        source_tier=1,
        category_hint="macro",
        title="美联储意外宣布紧急降息50个基点",
        summary="美联储发布声明称立即下调利率。",
        url="https://example.com/m1",
        published_at=None,
        language="zh",
        is_flash=True,
    )
    us_stock = RawNewsItem(
        id="s1",
        native_id="s1",
        source_id="cnbc",
        source_name="CNBC",
        source_tier=1,
        category_hint="us_stock",
        title="NVDA raises Q4 revenue guidance amid export control review",
        summary="",
        url="https://example.com/s1",
        published_at=datetime(2026, 12, 24, 15, 0),  # naive datetime
        language="en",
    )
    crypto_sec = RawNewsItem(
        id="c1",
        native_id="c1",
        source_id="cd",
        source_name="CoinDesk",
        source_tier=1,
        category_hint="crypto",
        title="SEC approves spot Ethereum ETF after prolonged review",
        summary="",
        url="https://example.com/c1",
        published_at=fixed_now - timedelta(minutes=10),
        language="en",
    )
    sponsored_nvda = RawNewsItem(
        id="n1",
        native_id="n1",
        source_id="ct",
        source_name="CT",
        source_tier=2,
        category_hint="us_stock",
        title="Sponsored: NVDA Price Prediction for Next Month",
        summary="",
        url="https://example.com/n1",
        published_at=fixed_now,
        language="en",
    )

    out = fallback_evaluate([macro_zh, us_stock, crypto_sec, sponsored_nvda], now=fixed_now)
    assert [a.raw_id for a in out] == ["m1", "s1", "c1"]

    by_id = {a.raw_id: a for a in out}
    assert by_id["m1"].published_at == fixed_now
    assert "宏观" in by_id["m1"].categories
    assert by_id["s1"].published_at == datetime(2026, 12, 24, 15, 0, tzinfo=timezone.utc)
    assert "美股" in by_id["s1"].categories
    assert "NVDA" in by_id["s1"].affected_assets
    assert "币圈" in by_id["c1"].categories

    # Also verify default now=None uses UTC-aware current time
    out_default_now = fallback_evaluate([macro_zh])
    assert len(out_default_now) == 1
    assert out_default_now[0].published_at.tzinfo is not None
