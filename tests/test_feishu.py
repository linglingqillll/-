import base64
import hashlib
import hmac
import json
from datetime import datetime, timedelta, timezone

import httpx
import pytest

from market_news_radar.feishu import (
    DISCLAIMER,
    FeishuClient,
    FeishuDeliveryError,
    build_digest_card,
    build_news_card,
    build_ops_alert_card,
    generate_sign,
)
from market_news_radar.models import AnalyzedNewsItem
from market_news_radar.security import SecretRedactor


def _item(
    grade: str = "S",
    *,
    corroborating_sources: list[str] | None = None,
    published_at: datetime | None = None,
    url: str = "https://cnbc.com/1",
) -> AnalyzedNewsItem:
    return AnalyzedNewsItem(
        raw_id="1",
        should_push=True,
        grade=grade,
        categories=["宏观", "币圈"],
        title_zh="美联储推迟降息",
        summary_zh="• 鲍威尔称通胀黏性仍高",
        affected_assets=["BTC", "QQQ"],
        sentiment="偏利空",
        logic_zh="流动性预期收紧",
        event_key="fed-delay",
        source_name="CNBC",
        corroborating_sources=(
            ["BlockBeats"] if corroborating_sources is None else corroborating_sources
        ),
        url=url,
        published_at=published_at or datetime(2026, 12, 24, 13, 5, tzinfo=timezone.utc),
    )


def test_generate_sign_matches_feishu_hmac_sha256_spec():
    ts, secret = 1700000000, "test-secret"
    expected = base64.b64encode(
        hmac.new(f"{ts}\n{secret}".encode("utf-8"), digestmod=hashlib.sha256).digest()
    ).decode("utf-8")
    assert generate_sign(secret, ts) == expected


def test_card_builders_templates_beijing_time_and_disclaimer():
    s_card = build_news_card(_item("S"))
    a_card = build_news_card(_item("A"))
    fb_card = build_news_card(_item("S"), is_fallback=True)
    dg_card = build_digest_card([_item("A"), _item("A", url="https://cnbc.com/2")])
    op_card = build_ops_alert_card(
        "DeepSeek 余额不足",
        ["HTTP 402", "已自动切换至 S 级规则兜底"],
        datetime(2026, 12, 24, 13, 5, tzinfo=timezone.utc),
    )

    assert s_card["config"]["wide_screen_mode"] is True
    assert s_card["header"]["template"] == "red"
    assert a_card["header"]["template"] == "orange"
    assert fb_card["header"]["template"] == "blue"
    assert dg_card["header"]["template"] == "turquoise"
    assert op_card["header"]["template"] == "grey"

    assert "S级突发" in s_card["header"]["title"]["content"]
    assert "A级催化" in a_card["header"]["title"]["content"]
    assert "规则兜底" in fb_card["header"]["title"]["content"]
    assert "2 条" in dg_card["header"]["title"]["content"]
    assert "DeepSeek 余额不足" in op_card["header"]["title"]["content"]

    s_blob = json.dumps(s_card, ensure_ascii=False)
    assert "21:05" in s_blob
    assert DISCLAIMER in s_blob
    assert "BlockBeats" in s_blob
    assert "🎯 影响标的" in s_blob
    assert "🧭 方向参考" in s_blob
    assert "📌 核心事实" in s_blob
    assert "查看原文" in s_blob
    assert "https://cnbc.com/1" in s_blob

    action_elements = [e for e in s_card["elements"] if e.get("tag") == "action"]
    assert len(action_elements) == 1
    btn = action_elements[0]["actions"][0]
    assert btn["tag"] == "button"
    assert btn["url"] == "https://cnbc.com/1"
    assert "查看原文" in btn["text"]["content"]

    dg_blob = json.dumps(dg_card, ensure_ascii=False)
    assert DISCLAIMER in dg_blob
    assert "21:05" in dg_blob
    assert "https://cnbc.com/1" in dg_blob
    assert "https://cnbc.com/2" in dg_blob

    op_blob = json.dumps(op_card, ensure_ascii=False)
    assert "2026-12-24 21:05" in op_blob
    assert "HTTP 402" in op_blob


def test_build_news_card_handles_naive_datetime_and_source_dedup():
    naive_item = _item(
        "A",
        corroborating_sources=["CNBC", "The Block", "The Block", ""],
        published_at=datetime(2026, 12, 24, 13, 5),
    )
    card = build_news_card(naive_item)
    blob = json.dumps(card, ensure_ascii=False)
    assert "21:05" in blob
    assert "CNBC（The Block 印证）" in blob

    solo_card = build_news_card(_item("S", corroborating_sources=[]))
    solo_blob = json.dumps(solo_card, ensure_ascii=False)
    assert "来源：CNBC · 北京时间 21:05" in solo_blob
    assert "印证" not in solo_blob


def test_send_card_attaches_string_timestamp_and_sign_only_when_secret_nonempty():
    captured: list[dict] = []

    def handler(req: httpx.Request) -> httpx.Response:
        captured.append(json.loads(req.content.decode("utf-8")))
        return httpx.Response(200, json={"code": 0, "msg": "success"})

    card = build_news_card(_item("S"))
    signed_client = FeishuClient(
        "https://open.feishu.cn/open-apis/bot/v2/hook/tok123456",
        secret="my-secret",
        http_client=httpx.Client(transport=httpx.MockTransport(handler)),
        sleep_fn=lambda _: None,
    )
    signed_client.send_card(card, now_ts=1700000000)

    unsigned_client = FeishuClient(
        "https://open.feishu.cn/open-apis/bot/v2/hook/tok123456",
        secret="",
        http_client=httpx.Client(transport=httpx.MockTransport(handler)),
        sleep_fn=lambda _: None,
    )
    unsigned_client.send_card(card, now_ts=1700000000)

    assert len(captured) == 2
    signed_body, unsigned_body = captured
    assert signed_body["msg_type"] == "interactive"
    assert signed_body["card"] == card
    assert signed_body["timestamp"] == "1700000000"
    assert isinstance(signed_body["timestamp"], str)
    assert signed_body["sign"] == generate_sign("my-secret", 1700000000)

    assert unsigned_body["msg_type"] == "interactive"
    assert unsigned_body["card"] == card
    assert "timestamp" not in unsigned_body
    assert "sign" not in unsigned_body


def test_send_card_raises_on_http_200_nonzero_feishu_code_and_retries_11232():
    calls = {"n": 0}
    sleeps: list[float] = []

    def handler(req: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] == 1:
            return httpx.Response(200, json={"code": 11232, "msg": "rate limit"})
        return httpx.Response(200, json={"code": 0, "msg": "success"})

    client = FeishuClient(
        "https://open.feishu.cn/open-apis/bot/v2/hook/secret123",
        secret="sec-token-999",
        http_client=httpx.Client(transport=httpx.MockTransport(handler)),
        sleep_fn=sleeps.append,
    )
    client.send_card(build_news_card(_item()), now_ts=1700000000)
    assert calls["n"] == 2
    assert len(sleeps) == 1 and sleeps[0] > 0

    bad_transport = httpx.MockTransport(
        lambda req: httpx.Response(
            200,
            json={"code": 19021, "msg": "sign match fail for secret123 / sec-token-999"},
        )
    )
    bad_client = FeishuClient(
        "https://open.feishu.cn/open-apis/bot/v2/hook/secret123",
        secret="sec-token-999",
        redactor=SecretRedactor(
            ["https://open.feishu.cn/open-apis/bot/v2/hook/secret123", "sec-token-999"]
        ),
        http_client=httpx.Client(transport=bad_transport),
        sleep_fn=lambda _: None,
    )
    with pytest.raises(FeishuDeliveryError) as exc:
        bad_client.send_card(build_news_card(_item()), now_ts=1700000000)
    assert exc.value.code == 19021
    assert exc.value.retryable is False
    assert "secret123" not in str(exc.value)
    assert "sec-token-999" not in str(exc.value)


def test_send_card_checks_status_code_field_and_missing_code():
    ok_client = FeishuClient(
        "https://open.feishu.cn/open-apis/bot/v2/hook/tok-ok-999",
        http_client=httpx.Client(
            transport=httpx.MockTransport(
                lambda req: httpx.Response(200, json={"StatusCode": 0, "StatusMessage": "success"})
            )
        ),
        sleep_fn=lambda _: None,
    )
    ok_client.send_card(build_news_card(_item()))

    err_client = FeishuClient(
        "https://open.feishu.cn/open-apis/bot/v2/hook/tok-err-999",
        http_client=httpx.Client(
            transport=httpx.MockTransport(
                lambda req: httpx.Response(
                    200, json={"StatusCode": 19024, "StatusMessage": "key words not in content"}
                )
            )
        ),
        sleep_fn=lambda _: None,
    )
    with pytest.raises(FeishuDeliveryError) as exc:
        err_client.send_card(build_news_card(_item()))
    assert exc.value.code == 19024
    assert exc.value.retryable is False

    missing_client = FeishuClient(
        "https://open.feishu.cn/open-apis/bot/v2/hook/tok-miss-999",
        http_client=httpx.Client(
            transport=httpx.MockTransport(lambda req: httpx.Response(200, json={"ok": True}))
        ),
        sleep_fn=lambda _: None,
    )
    with pytest.raises(FeishuDeliveryError):
        missing_client.send_card(build_news_card(_item()))


def test_send_card_retries_max_two_times_with_backoff_on_11232_429_5xx_and_timeout():
    # 1. Persistent 11232 -> 1 initial + 2 retries = 3 calls, 2 increasing backoff sleeps
    calls_11232 = {"n": 0}
    sleeps_11232: list[float] = []

    def rate_limit_handler(req: httpx.Request) -> httpx.Response:
        calls_11232["n"] += 1
        return httpx.Response(200, json={"code": 11232, "msg": "frequency limited"})

    c1 = FeishuClient(
        "https://open.feishu.cn/open-apis/bot/v2/hook/tok-rl-999",
        http_client=httpx.Client(transport=httpx.MockTransport(rate_limit_handler)),
        sleep_fn=sleeps_11232.append,
    )
    with pytest.raises(FeishuDeliveryError) as exc1:
        c1.send_card(build_news_card(_item()))
    assert exc1.value.code == 11232
    assert exc1.value.retryable is True
    assert calls_11232["n"] == 3
    assert len(sleeps_11232) == 2 and sleeps_11232[1] > sleeps_11232[0] > 0

    # 2. HTTP 429 then 503 then 200 -> succeeds on 3rd attempt
    responses = [
        httpx.Response(429, text="too many requests"),
        httpx.Response(503, text="service unavailable"),
        httpx.Response(200, json={"code": 0, "msg": "ok"}),
    ]
    sleeps_http: list[float] = []
    c2 = FeishuClient(
        "https://open.feishu.cn/open-apis/bot/v2/hook/tok-http-999",
        http_client=httpx.Client(transport=httpx.MockTransport(lambda req: responses.pop(0))),
        sleep_fn=sleeps_http.append,
    )
    c2.send_card(build_news_card(_item()))
    assert len(sleeps_http) == 2

    # 3. Timeout exhausts retries AND scrubs webhook token even without explicit redactor
    webhook = "https://open.feishu.cn/open-apis/bot/v2/hook/super-secret-hook-token"
    calls_to = {"n": 0}
    sleeps_to: list[float] = []

    def timeout_handler(req: httpx.Request) -> httpx.Response:
        calls_to["n"] += 1
        raise httpx.ReadTimeout(f"Timed out POST {webhook}", request=req)

    c3 = FeishuClient(
        webhook,
        secret="signing-secret-xyz",
        http_client=httpx.Client(transport=httpx.MockTransport(timeout_handler)),
        sleep_fn=sleeps_to.append,
    )
    with pytest.raises(FeishuDeliveryError) as exc3:
        c3.send_card(build_news_card(_item()))
    assert calls_to["n"] == 3
    assert len(sleeps_to) == 2
    assert exc3.value.retryable is True
    assert "super-secret-hook-token" not in str(exc3.value)
    assert "[REDACTED]" in str(exc3.value)
    assert exc3.value.__cause__ is None

    # 4. Non-retryable HTTP 400 fails immediately without retry
    calls_400 = {"n": 0}
    sleeps_400: list[float] = []

    def bad_req_handler(req: httpx.Request) -> httpx.Response:
        calls_400["n"] += 1
        return httpx.Response(400, text=f"bad payload for {webhook}")

    c4 = FeishuClient(
        webhook,
        http_client=httpx.Client(transport=httpx.MockTransport(bad_req_handler)),
        sleep_fn=sleeps_400.append,
    )
    with pytest.raises(FeishuDeliveryError) as exc4:
        c4.send_card(build_news_card(_item()))
    assert calls_400["n"] == 1
    assert sleeps_400 == []
    assert exc4.value.code == 400
    assert exc4.value.retryable is False
    assert "super-secret-hook-token" not in str(exc4.value)


def test_send_card_rejects_empty_webhook_url():
    client = FeishuClient("", sleep_fn=lambda _: None)
    with pytest.raises(FeishuDeliveryError) as exc:
        client.send_card(build_news_card(_item()))
    assert exc.value.retryable is False


def test_build_news_card_converts_non_utc_offset_to_beijing_time():
    # 08:05 UTC-5 == 13:05 UTC == 21:05 UTC+8
    est = timezone(timedelta(hours=-5))
    card = build_news_card(_item("S", published_at=datetime(2026, 12, 24, 8, 5, tzinfo=est)))
    blob = json.dumps(card, ensure_ascii=False)
    assert "21:05" in blob


def test_send_card_scrubs_invalid_json_and_external_redactor_secrets():
    webhook = "https://open.feishu.cn/open-apis/bot/v2/hook/tok-json-secret"
    redactor = SecretRedactor(["sk-deepseek-leaked"])
    client = FeishuClient(
        webhook,
        secret="sign-secret-json",
        redactor=redactor,
        http_client=httpx.Client(
            transport=httpx.MockTransport(
                lambda req: httpx.Response(
                    200,
                    text=f"<html>error {webhook} sign-secret-json sk-deepseek-leaked</html>",
                )
            )
        ),
        sleep_fn=lambda _: None,
    )
    with pytest.raises(FeishuDeliveryError) as exc:
        client.send_card(build_news_card(_item()))
    err_text = str(exc.value)
    assert "tok-json-secret" not in err_text
    assert "sign-secret-json" not in err_text
    assert "sk-deepseek-leaked" not in err_text
    assert "[REDACTED]" in err_text

