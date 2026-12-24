"""Feishu interactive card builders, HMAC-SHA256 signing, and resilient webhook client."""

from __future__ import annotations

import base64
import hashlib
import hmac
import logging
import time
from collections.abc import Callable, Sequence
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx

from market_news_radar.models import AnalyzedNewsItem
from market_news_radar.security import SecretRedactor

logger = logging.getLogger(__name__)

BEIJING_TZ = timezone(timedelta(hours=8))
DISCLAIMER = "仅供参考，不构成投资建议"
FEISHU_RATE_LIMIT_CODE = 11232


class FeishuDeliveryError(Exception):
    """Raised when Feishu webhook delivery fails or is logically rejected."""

    def __init__(
        self,
        message: str,
        code: int | None = None,
        retryable: bool = False,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.retryable = retryable


def _to_beijing(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(BEIJING_TZ)


def _format_sources(source_name: str, corroborating_sources: Sequence[str]) -> str:
    primary = source_name.strip()
    corroborating = list(
        dict.fromkeys(
            src.strip()
            for src in corroborating_sources
            if src and src.strip() and src.strip() != primary
        )
    )
    if corroborating:
        return f"{primary}（{' / '.join(corroborating)} 印证）"
    return primary


def _escape_md_link_label(text: str) -> str:
    return text.replace("[", "【").replace("]", "】")


def _coerce_int_code(value: Any) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        try:
            return int(value.strip())
        except ValueError:
            return None
    return None


def _extract_feishu_result(data: Any) -> tuple[bool, int | None, str]:
    """Validate Feishu webhook JSON status fields (`code` and/or `StatusCode`)."""
    if not isinstance(data, dict):
        return False, None, "response JSON is not an object"

    has_code = "code" in data and data["code"] is not None
    has_status_code = "StatusCode" in data and data["StatusCode"] is not None
    if not has_code and not has_status_code:
        return False, None, "response missing code/StatusCode"

    if has_code:
        code = _coerce_int_code(data["code"])
        if code is None:
            return False, None, f"invalid code={data['code']!r}"
        if code != 0:
            msg = str(data.get("msg") or data.get("StatusMessage") or "")
            return False, code, msg

    if has_status_code:
        status_code = _coerce_int_code(data["StatusCode"])
        if status_code is None:
            return False, None, f"invalid StatusCode={data['StatusCode']!r}"
        if status_code != 0:
            msg = str(data.get("StatusMessage") or data.get("msg") or "")
            return False, status_code, msg

    return True, 0, ""


def generate_sign(secret: str, timestamp: int) -> str:
    """Compute Feishu custom bot HMAC-SHA256 Base64 signature."""
    string_to_sign = f"{timestamp}\n{secret}"
    hmac_code = hmac.new(
        string_to_sign.encode("utf-8"),
        b"",
        digestmod=hashlib.sha256,
    ).digest()
    return base64.b64encode(hmac_code).decode("utf-8")


def build_news_card(item: AnalyzedNewsItem, is_fallback: bool = False) -> dict[str, Any]:
    """Build an S-grade (red), A-grade (orange), or rule-fallback (blue) interactive card."""
    cat_label = "/".join(item.categories) if item.categories else "市场"
    if is_fallback:
        template = "blue"
        header_title = f"🔵 [规则兜底 · 突发] {item.title_zh}"
    elif item.grade == "S":
        template = "red"
        header_title = f"🔴 [S级突发 · {cat_label}] {item.title_zh}"
    else:
        template = "orange"
        header_title = f"🟠 [A级催化 · {cat_label}] {item.title_zh}"

    assets_text = " · ".join(item.affected_assets) if item.affected_assets else "待观察"
    logic_text = item.logic_zh.strip()
    direction_text = f"{item.sentiment} — {logic_text}" if logic_text else item.sentiment

    body_lines = [
        f"**🎯 影响标的：**{assets_text}",
        f"**🧭 方向参考：**{direction_text}",
    ]
    summary_text = item.summary_zh.strip()
    if summary_text:
        body_lines.extend(["", "**📌 核心事实：**", summary_text])

    bj_time = _to_beijing(item.published_at).strftime("%H:%M")
    source_text = _format_sources(item.source_name, item.corroborating_sources)

    elements: list[dict[str, Any]] = [
        {"tag": "markdown", "content": "\n".join(body_lines)},
        {"tag": "hr"},
        {
            "tag": "note",
            "elements": [
                {
                    "tag": "plain_text",
                    "content": f"来源：{source_text} · 北京时间 {bj_time} · {DISCLAIMER}",
                }
            ],
        },
    ]

    if item.url.strip():
        elements.append(
            {
                "tag": "action",
                "actions": [
                    {
                        "tag": "button",
                        "text": {"tag": "plain_text", "content": "查看原文 ↗"},
                        "type": "default",
                        "url": item.url,
                    }
                ],
            }
        )

    return {
        "config": {"wide_screen_mode": True},
        "header": {
            "template": template,
            "title": {"tag": "plain_text", "content": header_title},
        },
        "elements": elements,
    }


def build_digest_card(items: Sequence[AnalyzedNewsItem]) -> dict[str, Any]:
    """Build a turquoise A-grade digest interactive card for overflow items."""
    lines: list[str] = []
    for idx, item in enumerate(items, start=1):
        safe_title = _escape_md_link_label(item.title_zh)
        title_part = f"[{safe_title}]({item.url})" if item.url.strip() else item.title_zh
        assets_part = " / ".join(item.affected_assets) if item.affected_assets else "综合"
        bj_time = _to_beijing(item.published_at).strftime("%H:%M")
        source_part = _format_sources(item.source_name, item.corroborating_sources)
        entry = (
            f"{idx}. **{title_part}**\n"
            f"   🎯 {assets_part} · 🧭 {item.sentiment} · {source_part} ({bj_time})"
        )
        logic_text = item.logic_zh.strip()
        if logic_text:
            entry += f"\n   💡 {logic_text}"
        lines.append(entry)

    body_content = "\n\n".join(lines) if lines else "暂无汇总条目"
    if items:
        latest_bj = max(_to_beijing(i.published_at) for i in items).strftime("%H:%M")
    else:
        latest_bj = _to_beijing(datetime.now(timezone.utc)).strftime("%H:%M")

    return {
        "config": {"wide_screen_mode": True},
        "header": {
            "template": "turquoise",
            "title": {
                "tag": "plain_text",
                "content": f"📋 [本轮 A 级汇总 · {len(items)} 条]",
            },
        },
        "elements": [
            {"tag": "markdown", "content": body_content},
            {"tag": "hr"},
            {
                "tag": "note",
                "elements": [
                    {
                        "tag": "plain_text",
                        "content": f"北京时间 {latest_bj} · {DISCLAIMER}",
                    }
                ],
            },
        ],
    }


def build_ops_alert_card(
    title: str,
    lines: Sequence[str],
    now: datetime,
) -> dict[str, Any]:
    """Build a grey ops-alert interactive card with Beijing timestamp."""
    cleaned_lines = [line.strip() for line in lines if line and line.strip()]
    body_content = "\n".join(f"• {line}" for line in cleaned_lines) if cleaned_lines else "• 无详细信息"
    bj_timestamp = _to_beijing(now).strftime("%Y-%m-%d %H:%M")

    return {
        "config": {"wide_screen_mode": True},
        "header": {
            "template": "grey",
            "title": {"tag": "plain_text", "content": f"⚠️ [系统运维提醒] {title}"},
        },
        "elements": [
            {"tag": "markdown", "content": body_content},
            {"tag": "hr"},
            {
                "tag": "note",
                "elements": [
                    {
                        "tag": "plain_text",
                        "content": f"Market News Radar · 北京时间 {bj_timestamp}",
                    }
                ],
            },
        ],
    }


class FeishuClient:
    """Resilient Feishu custom bot Webhook client with HMAC signing and secret scrubbing."""

    def __init__(
        self,
        webhook_url: str,
        secret: str = "",
        redactor: SecretRedactor | None = None,
        http_client: httpx.Client | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
        timeout_seconds: float = 10.0,
        max_retries: int = 2,
        backoff_base_seconds: float = 1.0,
    ) -> None:
        self._webhook_url = webhook_url.strip()
        self._secret = secret.strip()
        self._own_redactor = SecretRedactor([self._webhook_url, self._secret])
        self._external_redactor = redactor
        self._http_client = http_client
        self._sleep_fn = sleep_fn
        self._timeout_seconds = timeout_seconds
        self._max_retries = max_retries
        self._backoff_base_seconds = backoff_base_seconds

    def _scrub(self, text: str) -> str:
        cleaned = self._own_redactor.redact(text)
        if self._external_redactor is not None:
            cleaned = self._external_redactor.redact(cleaned)
        return cleaned

    def _build_payload(
        self,
        card: dict[str, Any],
        now_ts: int | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "msg_type": "interactive",
            "card": card,
        }
        if self._secret:
            ts = int(time.time()) if now_ts is None else int(now_ts)
            payload["timestamp"] = str(ts)
            payload["sign"] = generate_sign(self._secret, ts)
        return payload

    def _post_json(self, payload: dict[str, Any]) -> httpx.Response:
        if self._http_client is not None:
            return self._http_client.post(self._webhook_url, json=payload)
        with httpx.Client(timeout=self._timeout_seconds) as client:
            return client.post(self._webhook_url, json=payload)

    def send_card(self, card: dict[str, Any], now_ts: int | None = None) -> None:
        """Send an interactive card to Feishu, raising FeishuDeliveryError on failure."""
        if not self._webhook_url.strip():
            raise FeishuDeliveryError(
                "Feishu webhook URL is not configured",
                code=None,
                retryable=False,
            )

        for attempt in range(self._max_retries + 1):
            payload = self._build_payload(card, now_ts=now_ts)
            try:
                resp = self._post_json(payload)
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                msg = self._scrub(f"Feishu webhook transport error: {exc}")
                if attempt < self._max_retries:
                    delay = self._backoff_base_seconds * (2**attempt)
                    logger.warning("%s (retrying in %.1fs)", msg, delay)
                    self._sleep_fn(delay)
                    continue
                raise FeishuDeliveryError(msg, code=None, retryable=True) from None
            except httpx.HTTPError as exc:
                msg = self._scrub(f"Feishu webhook HTTP error: {exc}")
                raise FeishuDeliveryError(msg, code=None, retryable=False) from None

            if resp.status_code == 429 or 500 <= resp.status_code < 600:
                msg = self._scrub(
                    f"Feishu webhook HTTP {resp.status_code}: {resp.text[:300]}"
                )
                if attempt < self._max_retries:
                    delay = self._backoff_base_seconds * (2**attempt)
                    logger.warning("%s (retrying in %.1fs)", msg, delay)
                    self._sleep_fn(delay)
                    continue
                raise FeishuDeliveryError(msg, code=resp.status_code, retryable=True)

            if not (200 <= resp.status_code < 300):
                msg = self._scrub(
                    f"Feishu webhook HTTP {resp.status_code}: {resp.text[:300]}"
                )
                raise FeishuDeliveryError(msg, code=resp.status_code, retryable=False)

            try:
                data = resp.json()
            except ValueError:
                msg = self._scrub(
                    f"Feishu webhook returned invalid JSON: {resp.text[:300]}"
                )
                raise FeishuDeliveryError(msg, code=None, retryable=False) from None

            ok, err_code, err_msg = _extract_feishu_result(data)
            if ok:
                return

            retryable = err_code == FEISHU_RATE_LIMIT_CODE
            detail = err_msg or resp.text[:300]
            msg = self._scrub(
                f"Feishu webhook rejected message (code={err_code}): {detail}"
            )
            if retryable and attempt < self._max_retries:
                delay = self._backoff_base_seconds * (2**attempt)
                logger.warning("%s (retrying in %.1fs)", msg, delay)
                self._sleep_fn(delay)
                continue
            raise FeishuDeliveryError(msg, code=err_code, retryable=retryable)
