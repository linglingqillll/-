"""Unit tests for DeepSeek batched analyzer, JSON repair, clustering, and fallback."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

import httpx

from market_news_radar.analyzer import (
    AnalysisOutcome,
    DeepSeekAnalyzer,
    LLMCallError,
    LLMErrorKind,
)
from market_news_radar.models import RawNewsItem, Settings


def _raw(
    idx: str,
    title: str,
    source: str = "CNBC",
    *,
    tier: int = 1,
    published_at: datetime | None = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc),
    category_hint: str = "macro",
    language: str = "en",
    is_flash: bool = False,
) -> RawNewsItem:
    return RawNewsItem(
        id=idx,
        native_id=idx,
        source_id=source.lower().replace(" ", "_"),
        source_name=source,
        source_tier=tier,  # type: ignore[arg-type]
        category_hint=category_hint,  # type: ignore[arg-type]
        title=title,
        summary=title,
        url=f"https://example.com/{idx}",
        published_at=published_at,
        language=language,  # type: ignore[arg-type]
        is_flash=is_flash,
    )


def _chat_response(content: str, status_code: int = 200) -> httpx.Response:
    return httpx.Response(
        status_code,
        json={"choices": [{"message": {"content": content}}]},
    )


def test_analyzer_batches_15_max_30_and_parses_structured_json():
    body = {
        "choices": [
            {
                "message": {
                    "content": json.dumps(
                        {
                            "results": [
                                {
                                    "index": 0,
                                    "should_push": True,
                                    "grade": "S",
                                    "categories": ["宏观", "币圈"],
                                    "title_zh": "美联储暗示推迟降息",
                                    "summary_zh": "鲍威尔称通胀黏性仍高。",
                                    "affected_assets": ["BTC", "QQQ"],
                                    "sentiment": "偏利空",
                                    "logic_zh": "流动性预期收紧压制风险资产。",
                                    "event_key": "fed-delay-cut-2026-12",
                                    "corroborating_sources": ["BlockBeats"],
                                },
                                {
                                    "index": 1,
                                    "should_push": False,
                                    "grade": "C",
                                    "categories": ["币圈"],
                                    "title_zh": "重复快讯",
                                    "summary_zh": "",
                                    "affected_assets": ["BTC"],
                                    "sentiment": "中性观望",
                                    "logic_zh": "",
                                    "event_key": "fed-delay-cut-2026-12",
                                    "duplicate_of_index": 0,
                                },
                            ]
                        }
                    )
                }
            }
        ]
    }
    transport = httpx.MockTransport(lambda req: httpx.Response(200, json=body))
    analyzer = DeepSeekAnalyzer(
        Settings(llm_api_key="sk-test"),
        client=httpx.Client(transport=transport),
    )
    out = analyzer.analyze_candidates(
        [
            _raw("0", "Fed hints delay"),
            _raw("1", "Duplicate fed news", "BlockBeats"),
        ]
    )
    assert isinstance(out, AnalysisOutcome)
    assert out.used_fallback is False and out.llm_error is None
    assert len(out.analyzed) == 1 and out.analyzed[0].grade == "S"
    assert out.analyzed[0].corroborating_sources == ["BlockBeats"]
    assert "1" in out.dropped_item_ids


def test_analyzer_sorts_by_tier_then_newest_and_caps_at_30_in_2_batches():
    base_time = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc)
    items: list[RawNewsItem] = []
    # 20 Tier-2 items (newer timestamps) and 16 Tier-1 items (slightly older)
    for i in range(20):
        items.append(
            _raw(
                f"t2-{i}",
                f"Tier2 story {i}",
                "Yahoo Finance",
                tier=2,
                published_at=base_time + timedelta(minutes=i),
            )
        )
    for i in range(16):
        items.append(
            _raw(
                f"t1-{i}",
                f"Tier1 story {i}",
                "CNBC",
                tier=1,
                published_at=base_time - timedelta(minutes=20 - i),
            )
        )

    batch_titles: list[list[str]] = []

    def handler(req: httpx.Request) -> httpx.Response:
        payload = json.loads(req.content.decode("utf-8"))
        user_payload = json.loads(payload["messages"][1]["content"])
        batch_items = user_payload["items"]
        batch_titles.append([entry["title"] for entry in batch_items])
        results = [
            {
                "index": entry["index"],
                "should_push": False,
                "grade": "B",
                "categories": ["宏观"],
                "title_zh": f"新闻{entry['index']}",
                "summary_zh": "常规动态",
                "affected_assets": ["SPY"],
                "sentiment": "中性观望",
                "logic_zh": "无明显催化",
                "event_key": f"evt-{len(batch_titles)}-{entry['index']}",
            }
            for entry in batch_items
        ]
        return _chat_response(json.dumps({"results": results}))

    analyzer = DeepSeekAnalyzer(
        Settings(llm_api_key="sk-test"),
        client=httpx.Client(transport=httpx.MockTransport(handler)),
    )
    out = analyzer.analyze_candidates(items)

    # Exactly 2 batches of 15 items each (capped at 30 out of 36)
    assert len(batch_titles) == 2
    assert len(batch_titles[0]) == 15
    assert len(batch_titles[1]) == 15
    # All 16 Tier-1 items come first in descending timestamp order (t1-15 .. t1-0)
    assert batch_titles[0][0] == "Tier1 story 15"
    assert batch_titles[0][-1] == "Tier1 story 1"
    assert batch_titles[1][0] == "Tier1 story 0"
    # Followed by top 14 newest Tier-2 items (t2-19 .. t2-6)
    assert batch_titles[1][1] == "Tier2 story 19"
    assert batch_titles[1][-1] == "Tier2 story 6"
    # 30 evaluated B-grade items are dropped; 6 uncapped overflow items are NOT dropped
    assert len(out.dropped_item_ids) == 30
    assert "t2-0" not in out.dropped_item_ids
    assert "t2-5" not in out.dropped_item_ids


def test_analyzer_request_payload_headers_and_prompt_contract():
    captured: dict[str, object] = {}

    def handler(req: httpx.Request) -> httpx.Response:
        captured["url"] = str(req.url)
        captured["auth"] = req.headers.get("Authorization")
        captured["body"] = json.loads(req.content.decode("utf-8"))
        return _chat_response(
            json.dumps(
                {
                    "results": [
                        {
                            "index": 0,
                            "should_push": False,
                            "grade": "B",
                            "categories": ["宏观"],
                            "title_zh": "常规动态",
                            "summary_zh": "无重大催化",
                            "affected_assets": ["SPY"],
                            "sentiment": "中性观望",
                            "logic_zh": "影响有限",
                            "event_key": "routine-update",
                        }
                    ]
                }
            )
        )

    settings = Settings(
        llm_api_key="sk-contract-key",
        llm_base_url="https://api.deepseek.com/",
        llm_model="deepseek-flash",
        llm_timeout_seconds=30.0,
    )
    analyzer = DeepSeekAnalyzer(
        settings,
        client=httpx.Client(transport=httpx.MockTransport(handler)),
    )
    analyzer.analyze_candidates(
        [_raw("0", "Fed releases minutes")],
        recent_event_keys=["fomc-rate-hold-2026-12", "btc-etf-inflow-2026-12"],
    )

    assert captured["url"] == "https://api.deepseek.com/chat/completions"
    assert captured["auth"] == "Bearer sk-contract-key"
    body = captured["body"]
    assert isinstance(body, dict)
    assert body["model"] == "deepseek-flash"
    assert body["temperature"] == 0.1
    assert body["max_tokens"] == 4096
    assert body["response_format"] == {"type": "json_object"}
    assert body["thinking"] == {"type": "disabled"}

    system_prompt = body["messages"][0]["content"]
    user_prompt = body["messages"][1]["content"]
    assert "json" in system_prompt.lower()
    for required_token in (
        "S",
        "A",
        "B",
        "C",
        "duplicate_of_index",
        "corroborating_sources",
        "recent_event_keys",
        "偏利多",
        "偏利空",
        "中性观望",
        "宏观",
        "币圈",
        "美股",
    ):
        assert required_token in system_prompt
    assert "fomc-rate-hold-2026-12" in user_prompt
    assert "btc-etf-inflow-2026-12" in user_prompt


def test_analyzer_handles_whitespace_empty_and_fenced_json():
    calls = {"n": 0}

    def handler(req: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] == 1:
            return _chat_response("    \n\t  ")
        fenced = (
            '```json\n'
            '{"results":[{"index":0,"should_push":true,"grade":"A",'
            '"categories":["美股"],"title_zh":"英伟达上调营收指引",'
            '"summary_zh":"Q4指引超市场预期。","affected_assets":["NVDA"],'
            '"sentiment":"偏利多","logic_zh":"AI芯片需求强劲支撑科技股估值。",'
            '"event_key":"nvda-guidance-2026-12"}]}\n'
            '```'
        )
        return _chat_response(fenced)

    analyzer = DeepSeekAnalyzer(
        Settings(llm_api_key="sk-test"),
        client=httpx.Client(transport=httpx.MockTransport(handler)),
    )
    out = analyzer.analyze_candidates([_raw("0", "Nvidia raises Q4 revenue guidance")])
    assert calls["n"] == 2
    assert out.used_fallback is False and out.llm_error is None
    assert len(out.analyzed) == 1 and out.analyzed[0].grade == "A"


def test_analyzer_falls_back_cleanly_after_repeated_malformed_json():
    calls = {"n": 0}

    def handler(req: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        return _chat_response("{not valid json at all")

    analyzer = DeepSeekAnalyzer(
        Settings(llm_api_key="sk-test"),
        client=httpx.Client(transport=httpx.MockTransport(handler)),
    )
    out = analyzer.analyze_candidates(
        [
            _raw("0", "Federal Reserve cuts interest rates by 50 bps"),
            _raw("1", "Small software company updates blog layout"),
        ]
    )
    assert calls["n"] == 2  # initial attempt + 1 retry
    assert out.used_fallback is True
    assert isinstance(out.llm_error, LLMCallError)
    assert out.llm_error.kind == LLMErrorKind.TRANSIENT
    assert [item.raw_id for item in out.analyzed] == ["0"]
    assert "1" not in out.dropped_item_ids


def test_analyzer_classifies_402_and_401_permanent_error_without_retry():
    for status_code, msg in (
        (402, "Insufficient Balance"),
        (401, "Authentication Fails"),
    ):
        calls = {"n": 0}

        def handler(
            req: httpx.Request,
            _code: int = status_code,
            _msg: str = msg,
        ) -> httpx.Response:
            calls["n"] += 1
            return httpx.Response(_code, json={"error": {"message": _msg}})

        analyzer = DeepSeekAnalyzer(
            Settings(llm_api_key="sk-test"),
            client=httpx.Client(transport=httpx.MockTransport(handler)),
        )
        out = analyzer.analyze_candidates(
            [
                _raw("0", "Binance Will List MEGA Token"),
                _raw("1", "Minor corporate update"),
            ]
        )
        assert calls["n"] == 1  # NO retry on 401/402
        assert out.used_fallback is True
        assert out.llm_error is not None
        assert out.llm_error.kind == LLMErrorKind.PERMANENT_AUTH_OR_QUOTA
        assert out.llm_error.status_code == status_code
        assert [a.raw_id for a in out.analyzed] == ["0"]
        assert "1" not in out.dropped_item_ids


def test_analyzer_retries_once_on_transient_5xx_429_and_timeout():
    # 503 then 200 succeeds
    calls_503 = {"n": 0}

    def handler_503(req: httpx.Request) -> httpx.Response:
        calls_503["n"] += 1
        if calls_503["n"] == 1:
            return httpx.Response(503, text="Service Unavailable")
        return _chat_response(
            json.dumps(
                {
                    "results": [
                        {
                            "index": 0,
                            "should_push": True,
                            "grade": "S",
                            "categories": ["宏观"],
                            "title_zh": "美国CPI大幅高于预期",
                            "summary_zh": "核心CPI同比升至3.5%。",
                            "affected_assets": ["QQQ", "BTC"],
                            "sentiment": "偏利空",
                            "logic_zh": "通胀反弹推迟降息预期。",
                            "event_key": "us-cpi-hot-2026-12",
                        }
                    ]
                }
            )
        )

    analyzer_ok = DeepSeekAnalyzer(
        Settings(llm_api_key="sk-test"),
        client=httpx.Client(transport=httpx.MockTransport(handler_503)),
    )
    out_ok = analyzer_ok.analyze_candidates([_raw("0", "US CPI jumps above forecast")])
    assert calls_503["n"] == 2
    assert out_ok.used_fallback is False and out_ok.llm_error is None
    assert len(out_ok.analyzed) == 1

    # Timeout twice falls back with TRANSIENT
    calls_to = {"n": 0}

    def handler_timeout(req: httpx.Request) -> httpx.Response:
        calls_to["n"] += 1
        raise httpx.ReadTimeout("timed out reading from api.deepseek.com")

    analyzer_to = DeepSeekAnalyzer(
        Settings(llm_api_key="sk-test"),
        client=httpx.Client(transport=httpx.MockTransport(handler_timeout)),
    )
    out_to = analyzer_to.analyze_candidates(
        [
            _raw("0", "SEC approves spot ETH ETF options"),
            _raw("1", "Analyst attends blockchain conference"),
        ]
    )
    assert calls_to["n"] == 2
    assert out_to.used_fallback is True
    assert out_to.llm_error is not None
    assert out_to.llm_error.kind == LLMErrorKind.TRANSIENT
    assert out_to.llm_error.status_code is None
    assert [a.raw_id for a in out_to.analyzed] == ["0"]
    assert "1" not in out_to.dropped_item_ids

    # 429 rate limit twice -> retries once, TRANSIENT with status_code=429, fallback
    calls_429 = {"n": 0}

    def handler_429(req: httpx.Request) -> httpx.Response:
        calls_429["n"] += 1
        return httpx.Response(429, json={"error": {"message": "Rate limit exceeded"}})

    analyzer_429 = DeepSeekAnalyzer(
        Settings(llm_api_key="sk-test"),
        client=httpx.Client(transport=httpx.MockTransport(handler_429)),
    )
    out_429 = analyzer_429.analyze_candidates(
        [
            _raw("0", "US CPI surprises sharply to upside"),
            _raw("1", "Small startup hires new designer"),
        ]
    )
    assert calls_429["n"] == 2
    assert out_429.used_fallback is True
    assert out_429.llm_error is not None
    assert out_429.llm_error.kind == LLMErrorKind.TRANSIENT
    assert out_429.llm_error.status_code == 429
    assert [a.raw_id for a in out_429.analyzed] == ["0"]
    assert "1" not in out_429.dropped_item_ids


def test_analyzer_handles_null_content_and_list_summary_cleanly():
    calls = {"n": 0}

    def handler(req: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] == 1:
            return httpx.Response(200, json={"choices": [{"message": {"content": None}}]})
        return _chat_response(
            json.dumps(
                {
                    "results": [
                        {
                            "index": 0,
                            "should_push": True,
                            "grade": "A",
                            "categories": ["crypto"],
                            "title_zh": "比特币现货ETF大幅净流入",
                            "summary_zh": ["• 单日净流入超 5 亿美元", "• 贝莱德 IBIT 领跑"],
                            "affected_assets": "BTC, ETH, COIN",
                            "sentiment": "偏利多",
                            "logic_zh": "机构增量资金推动买盘情绪。",
                            "event_key": "btc-etf-inflow-2026-12",
                        }
                    ]
                }
            )
        )

    analyzer = DeepSeekAnalyzer(
        Settings(llm_api_key="sk-test"),
        client=httpx.Client(transport=httpx.MockTransport(handler)),
    )
    out = analyzer.analyze_candidates([_raw("0", "Bitcoin spot ETF sees $500M inflow", category_hint="crypto")])
    assert calls["n"] == 2
    assert out.used_fallback is False and out.llm_error is None
    assert len(out.analyzed) == 1
    assert out.analyzed[0].categories == ["币圈"]
    assert "5 亿美元" in out.analyzed[0].summary_zh
    assert out.analyzed[0].affected_assets == ["BTC", "ETH", "COIN"]


def test_analyzer_scrubs_api_key_from_error_messages():
    secret_key = "sk-deepseek-ultra-secret-987654"

    def handler_401(req: httpx.Request) -> httpx.Response:
        return httpx.Response(
            401,
            text=f"Unauthorized: invalid api key {secret_key} supplied",
        )

    analyzer_401 = DeepSeekAnalyzer(
        Settings(llm_api_key=secret_key),
        client=httpx.Client(transport=httpx.MockTransport(handler_401)),
    )
    out_401 = analyzer_401.analyze_candidates([_raw("0", "Minor headline")])
    assert out_401.llm_error is not None
    assert secret_key not in str(out_401.llm_error)
    assert "[REDACTED]" in str(out_401.llm_error)

    def handler_conn(req: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError(f"Connection failed with bearer {secret_key}")

    analyzer_conn = DeepSeekAnalyzer(
        Settings(llm_api_key=secret_key),
        client=httpx.Client(transport=httpx.MockTransport(handler_conn)),
    )
    out_conn = analyzer_conn.analyze_candidates([_raw("0", "Minor headline")])
    assert out_conn.llm_error is not None
    assert secret_key not in str(out_conn.llm_error)
    assert "[REDACTED]" in str(out_conn.llm_error)


def test_analyzer_clamps_fields_defaults_published_at_and_merges_corroboration():
    long_title = "美" * 55
    long_summary = "事" * 200
    long_logic = "逻" * 95
    body = {
        "results": [
            {
                "index": 0,
                "should_push": True,
                "grade": "S",
                "categories": ["宏观", "币圈", "无效分类"],
                "title_zh": long_title,
                "summary_zh": long_summary,
                "affected_assets": ["BTC", "ETH", "SOL", "QQQ", "SPY", "NVDA"],
                "sentiment": "偏利多",
                "logic_zh": long_logic,
                "event_key": "Fed Cut 2026 12",
                "corroborating_sources": ["CNBC"],  # own source should be stripped
            },
            {
                "index": 1,
                "should_push": False,
                "grade": "C",
                "categories": ["币圈"],
                "title_zh": "重复报导",
                "summary_zh": "",
                "affected_assets": ["BTC"],
                "sentiment": "中性观望",
                "logic_zh": "",
                "event_key": "fed-cut-2026-12",
                "duplicate_of_index": 0,
            },
        ]
    }
    analyzer = DeepSeekAnalyzer(
        Settings(llm_api_key="sk-test"),
        client=httpx.Client(
            transport=httpx.MockTransport(lambda req: _chat_response(json.dumps(body)))
        ),
    )
    before = datetime.now(timezone.utc)
    out = analyzer.analyze_candidates(
        [
            _raw("0", "Fed cuts rate", "CNBC", published_at=None, is_flash=True),
            _raw("1", "Fed cuts rate mirror", "CoinDesk", published_at=None, is_flash=True),
        ]
    )
    after = datetime.now(timezone.utc)

    assert len(out.analyzed) == 1
    item = out.analyzed[0]
    assert len(item.title_zh) == 38
    assert len(item.summary_zh) == 140
    assert len(item.logic_zh) == 60
    assert item.affected_assets == ["BTC", "ETH", "SOL", "QQQ"]
    assert item.categories == ["宏观", "币圈"]
    assert item.corroborating_sources == ["CoinDesk"]
    assert item.published_at.tzinfo is not None
    assert before <= item.published_at <= after
    assert out.dropped_item_ids == ["1"]


def test_analyzer_blank_api_key_uses_fallback_directly_without_http():
    called = {"n": 0}

    def handler(req: httpx.Request) -> httpx.Response:
        called["n"] += 1
        return httpx.Response(500)

    analyzer = DeepSeekAnalyzer(
        Settings(llm_api_key="   "),
        client=httpx.Client(transport=httpx.MockTransport(handler)),
    )
    out = analyzer.analyze_candidates(
        [
            _raw("0", "Binance Will Delist BADCOIN"),
            _raw("1", "Random commentary"),
        ]
    )
    assert called["n"] == 0
    assert out.used_fallback is True
    assert out.llm_error is None
    assert [a.raw_id for a in out.analyzed] == ["0"]
    assert out.dropped_item_ids == []


def test_analyzer_partial_batch_success_preserves_batch1_when_batch2_fails():
    base_time = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc)
    items = [
        _raw(
            f"b1-{i}",
            f"Batch1 story {i}",
            published_at=base_time - timedelta(minutes=i),
        )
        for i in range(15)
    ] + [
        _raw(
            "b2-0",
            "Binance Will List SURGE Token",
            published_at=base_time - timedelta(minutes=20),
        ),
        _raw(
            "b2-1",
            "Routine minor news in batch 2",
            published_at=base_time - timedelta(minutes=21),
        ),
    ]

    calls = {"n": 0}

    def handler(req: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] == 1:
            results = [
                {
                    "index": 0,
                    "should_push": True,
                    "grade": "A",
                    "categories": ["美股"],
                    "title_zh": "第一批高价值新闻",
                    "summary_zh": "核心事实摘要",
                    "affected_assets": ["NVDA"],
                    "sentiment": "偏利多",
                    "logic_zh": "需求强于预期",
                    "event_key": "batch1-key-0",
                }
            ] + [
                {
                    "index": idx,
                    "should_push": False,
                    "grade": "B",
                    "categories": ["宏观"],
                    "title_zh": f"一般新闻{idx}",
                    "summary_zh": "一般动态",
                    "affected_assets": ["SPY"],
                    "sentiment": "中性观望",
                    "logic_zh": "无催化",
                    "event_key": f"batch1-key-{idx}",
                }
                for idx in range(1, 15)
            ]
            return _chat_response(json.dumps({"results": results}))
        return httpx.Response(402, json={"error": {"message": "Insufficient Balance"}})

    analyzer = DeepSeekAnalyzer(
        Settings(llm_api_key="sk-test"),
        client=httpx.Client(transport=httpx.MockTransport(handler)),
    )
    out = analyzer.analyze_candidates(items)

    assert calls["n"] == 2
    assert out.used_fallback is True
    assert out.llm_error is not None
    assert out.llm_error.kind == LLMErrorKind.PERMANENT_AUTH_OR_QUOTA
    assert [a.raw_id for a in out.analyzed] == ["b1-0", "b2-0"]
    assert len(out.dropped_item_ids) == 14
    assert "b1-1" in out.dropped_item_ids
    assert "b2-1" not in out.dropped_item_ids


def test_analyzer_empty_items_returns_empty_outcome_without_http():
    called = {"n": 0}

    def handler(req: httpx.Request) -> httpx.Response:
        called["n"] += 1
        return httpx.Response(500)

    analyzer = DeepSeekAnalyzer(
        Settings(llm_api_key="sk-test"),
        client=httpx.Client(transport=httpx.MockTransport(handler)),
    )
    out = analyzer.analyze_candidates([])
    assert called["n"] == 0
    assert out == AnalysisOutcome(
        analyzed=[],
        dropped_item_ids=[],
        used_fallback=False,
        llm_error=None,
    )


def test_analyzer_omits_deepseek_thinking_flag_for_non_deepseek_providers():
    captured_body: dict[str, object] = {}

    def handler(req: httpx.Request) -> httpx.Response:
        captured_body.update(json.loads(req.content.decode("utf-8")))
        return _chat_response(
            json.dumps(
                {
                    "results": [
                        {
                            "index": 0,
                            "should_push": False,
                            "grade": "B",
                            "categories": ["宏观"],
                            "title_zh": "常规动态",
                            "summary_zh": "一般动态",
                            "affected_assets": ["SPY"],
                            "sentiment": "中性观望",
                            "logic_zh": "影响有限",
                            "event_key": "routine-openai",
                        }
                    ]
                }
            )
        )

    analyzer = DeepSeekAnalyzer(
        Settings(
            llm_api_key="sk-openai",
            llm_base_url="https://api.openai.com/v1",
            llm_model="gpt-4o-mini",
        ),
        client=httpx.Client(transport=httpx.MockTransport(handler)),
    )
    out = analyzer.analyze_candidates([_raw("0", "Routine market news")])
    assert out.used_fallback is False
    assert "thinking" not in captured_body

