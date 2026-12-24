"""DeepSeek batched news analyzer with cross-source clustering, JSON repair, and fallback."""

from __future__ import annotations

import hashlib
import json
import logging
import re
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any

import httpx

from market_news_radar.filters import fallback_evaluate
from market_news_radar.models import (
    AnalyzedNewsItem,
    CategoryHint,
    DisplayCategory,
    Grade,
    RawNewsItem,
    Sentiment,
    Settings,
)
from market_news_radar.security import SecretRedactor

logger = logging.getLogger(__name__)

LLM_BATCH_SIZE = 15
LLM_MAX_BATCHES = 2
LLM_MAX_ITEMS = LLM_BATCH_SIZE * LLM_MAX_BATCHES
LLM_TEMPERATURE = 0.1
LLM_MAX_TOKENS = 4096

MAX_TITLE_ZH_CHARS = 38
MAX_SUMMARY_ZH_CHARS = 140
MAX_LOGIC_ZH_CHARS = 60
MAX_AFFECTED_ASSETS = 4
MAX_RECENT_EVENT_KEYS = 50

_FENCE_RE = re.compile(r"```(?:json)?\s*([\s\S]*?)\s*```", re.IGNORECASE)
_EVENT_KEY_CLEAN_RE = re.compile(r"[^a-z0-9\u4e00-\u9fff-]+")
_MULTI_DASH_RE = re.compile(r"-{2,}")

_VALID_GRADES: frozenset[str] = frozenset({"S", "A", "B", "C"})
_VALID_CATEGORIES: frozenset[str] = frozenset({"宏观", "币圈", "美股"})
_CATEGORY_ALIASES: dict[str, DisplayCategory] = {
    "宏观": "宏观",
    "macro": "宏观",
    "币圈": "币圈",
    "加密": "币圈",
    "crypto": "币圈",
    "美股": "美股",
    "us_stock": "美股",
    "us_stocks": "美股",
    "us stock": "美股",
    "stocks": "美股",
    "equity": "美股",
}
_CATEGORY_HINT_MAP: dict[CategoryHint, DisplayCategory] = {
    "macro": "宏观",
    "crypto": "币圈",
    "us_stock": "美股",
}
_SENTIMENT_ALIASES: dict[str, Sentiment] = {
    "偏利多": "偏利多",
    "利多": "偏利多",
    "看多": "偏利多",
    "bullish": "偏利多",
    "positive": "偏利多",
    "偏利空": "偏利空",
    "利空": "偏利空",
    "看空": "偏利空",
    "bearish": "偏利空",
    "negative": "偏利空",
    "中性观望": "中性观望",
    "中性": "中性观望",
    "观望": "中性观望",
    "neutral": "中性观望",
}

SYSTEM_PROMPT = """你是一名服务于宏观、币圈与美股交易员（开仓前判断市场未来走向）的实时突发新闻研判引擎。
请严格仅输出合法的 json 对象（JSON format），不要输出任何额外说明文字。

【分级标准（必须严格遵守）】
- S 级（重磅突发，should_push=true）：美联储利率/鲍威尔核心表态、CPI/PCE/非农重大超预期、重大关税/地缘冲突、SEC/现货 ETF 关键批复、主流交易所上币/下架/暂停充提、重大黑客攻击/稳定币脱锚、美股七巨头重磅财报或指引冲击。
- A 级（高价值催化，should_push=true）：大额 ETF 净流入/流出、重要美股财报/并购/监管、知名机构大额增减持、头部公链/协议关键升级或异动、具明确方向参考价值的行业动态。
- B 级（一般参考，should_push=false）：常规动态、缺乏明确盘面催化。
- C 级（噪音/重复，should_push=false）：水文、行情复盘、主观喊单、同批次重复报导，或与输入 `recent_event_keys` 属于同一事件且无实质新增进展的跟进通稿。

【翻译与字段规范（面向交易员）】
1. 将英文一手快讯翻译为地道中文金融/美股/币圈交易员术语（如 FOMC/美联储、鹰派/鸽派、现货ETF、业绩指引、脱锚、上币/下架、做市/流动性）。
2. `categories`：从 `["宏观", "币圈", "美股"]` 中选择 1-3 个最相关分类。
3. `title_zh`：精炼中文标题，不超过 38 字，直击核心催化与关键主体。
4. `summary_zh`：提炼 2-3 条核心事实要点（可用 `• ` 分点），总计不超过 140 字，保留关键数字与硬事实。
5. `affected_assets`：1-4 个具体标的或板块代码（如 `["BTC", "ETH", "QQQ", "NVDA"]`）。
6. `sentiment`：严格取 `"偏利多"`、`"偏利空"` 或 `"中性观望"` 之一。
7. `logic_zh`：一句话盘面多空传导逻辑，不超过 60 字，客观克制，不做收益承诺。
8. `event_key`：简短规范化英文短横线事件标识（如 `fomc-rate-hold-2026-12`、`nvda-q4-guidance-2026-12`）。

【跨源事件聚类与跨轮去重规则】
- 若本批次有多条新闻报导同一事件，仅保留信息源层级更高（Tier 1 优于 Tier 2）或事实最完整的一条作为主条目；将其余重复条目设为 `grade: "C"`、`should_push: false`、并在 `duplicate_of_index` 填入主条目的整数 `index`，同时在主条目的 `corroborating_sources` 列表中填入所有辅助印证媒体名称（不含主条目自身媒体名）。
- 若新闻与用户提供的 `recent_event_keys` 中近 24 小时已推送事件相同且无实质新进展，请复用对应 `event_key` 并判定 `grade: "C"`、`should_push: false`。

【输出 json 结构】
{
  "results": [
    {
      "index": 0,
      "should_push": true,
      "grade": "S",
      "categories": ["宏观", "币圈"],
      "title_zh": "精炼中文标题（<=38字）",
      "summary_zh": "• 核心事实1\n• 核心事实2",
      "affected_assets": ["BTC", "QQQ"],
      "sentiment": "偏利空",
      "logic_zh": "一句话盘面多空传导逻辑（<=60字）",
      "event_key": "fomc-rate-hold-2026-12",
      "duplicate_of_index": null,
      "corroborating_sources": ["BlockBeats"]
    }
  ]
}"""


class LLMErrorKind(str, Enum):
    """Error taxonomy separating permanent auth/billing failures from transient issues."""

    PERMANENT_AUTH_OR_QUOTA = "permanent_auth_or_quota"
    TRANSIENT = "transient"


class LLMCallError(Exception):
    """Structured error raised when an LLM API call fails."""

    def __init__(
        self,
        message: str,
        kind: LLMErrorKind = LLMErrorKind.TRANSIENT,
        status_code: int | None = None,
    ) -> None:
        super().__init__(message)
        self.kind = kind
        self.status_code = status_code


@dataclass
class AnalysisOutcome:
    """Result of analyzing a batch of candidate news items."""

    analyzed: list[AnalyzedNewsItem] = field(default_factory=list)
    dropped_item_ids: list[str] = field(default_factory=list)
    used_fallback: bool = False
    llm_error: LLMCallError | None = None


class _MalformedJSONError(ValueError):
    """Internal exception signaling empty, unparseable, or structurally invalid LLM JSON."""


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _prioritize_candidates(items: Sequence[RawNewsItem]) -> list[RawNewsItem]:
    """Sort by (source_tier asc, published_at desc) and cap at LLM_MAX_ITEMS (30)."""

    def _sort_key(item: RawNewsItem) -> tuple[int, float]:
        neg_ts = (
            -_ensure_utc(item.published_at).timestamp()
            if item.published_at is not None
            else float("inf")
        )
        return (int(item.source_tier), neg_ts)

    return sorted(items, key=_sort_key)[:LLM_MAX_ITEMS]


def _extract_and_parse_json(raw_content: str) -> dict[str, Any]:
    """Strip markdown fences / surrounding prose and validate JSON object with results list."""
    if not isinstance(raw_content, str):
        raise _MalformedJSONError("LLM content is not a string")
    stripped = raw_content.strip()
    if not stripped:
        raise _MalformedJSONError("LLM returned empty or whitespace-only content")

    candidates: list[str] = []
    for match in _FENCE_RE.finditer(stripped):
        inner = match.group(1).strip()
        if inner:
            candidates.append(inner)
    candidates.append(stripped)

    first_brace = stripped.find("{")
    last_brace = stripped.rfind("}")
    if first_brace != -1 and last_brace > first_brace:
        sliced = stripped[first_brace : last_brace + 1].strip()
        if sliced not in candidates:
            candidates.append(sliced)

    parsed: Any = None
    last_err: Exception | None = None
    for candidate in candidates:
        try:
            parsed = json.loads(candidate)
            break
        except json.JSONDecodeError as exc:
            last_err = exc

    if parsed is None:
        raise _MalformedJSONError(f"Invalid JSON from LLM: {last_err}")

    if not isinstance(parsed, dict):
        raise _MalformedJSONError("LLM JSON root must be an object")

    results = parsed.get("results")
    if not isinstance(results, list) or len(results) == 0:
        raise _MalformedJSONError("LLM JSON missing non-empty 'results' array")

    return parsed


def _coerce_int(value: Any) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        cleaned = value.strip()
        if cleaned.lstrip("-").isdigit():
            try:
                return int(cleaned)
            except ValueError:
                return None
    return None


def _coerce_bool(value: Any, default: bool = False) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        lowered = value.strip().lower()
        if lowered in {"true", "1", "yes"}:
            return True
        if lowered in {"false", "0", "no"}:
            return False
    if isinstance(value, (int, float)):
        return bool(value)
    return default


def _normalize_categories(
    raw_categories: Any,
    fallback_hint: CategoryHint,
) -> list[DisplayCategory]:
    items = (
        raw_categories
        if isinstance(raw_categories, list)
        else ([raw_categories] if isinstance(raw_categories, str) else [])
    )
    resolved: list[DisplayCategory] = []
    for entry in items:
        if not isinstance(entry, str):
            continue
        cleaned = entry.strip()
        mapped = _CATEGORY_ALIASES.get(cleaned) or _CATEGORY_ALIASES.get(cleaned.lower())
        if mapped and mapped not in resolved:
            resolved.append(mapped)
    if not resolved:
        resolved.append(_CATEGORY_HINT_MAP[fallback_hint])
    return resolved


def _normalize_sentiment(value: Any) -> Sentiment:
    if isinstance(value, str):
        cleaned = value.strip()
        mapped = _SENTIMENT_ALIASES.get(cleaned) or _SENTIMENT_ALIASES.get(cleaned.lower())
        if mapped:
            return mapped
    return "中性观望"


def _normalize_assets(raw_assets: Any) -> list[str]:
    if isinstance(raw_assets, str):
        pieces = re.split(r"[,，、/|]+", raw_assets)
    elif isinstance(raw_assets, list):
        pieces = [str(x) for x in raw_assets if x is not None]
    else:
        pieces = []

    assets: list[str] = []
    seen_lower: set[str] = set()
    for piece in pieces:
        cleaned = piece.strip()
        if not cleaned:
            continue
        key = cleaned.lower()
        if key not in seen_lower:
            seen_lower.add(key)
            assets.append(cleaned)
            if len(assets) >= MAX_AFFECTED_ASSETS:
                break
    return assets


def _normalize_summary(raw_summary: Any, fallback_text: str) -> str:
    if isinstance(raw_summary, list):
        lines = [str(part).strip() for part in raw_summary if str(part).strip()]
        text = "\n".join(lines)
    elif isinstance(raw_summary, str):
        text = raw_summary.strip()
    else:
        text = ""
    if not text:
        text = fallback_text.strip()
    return text[:MAX_SUMMARY_ZH_CHARS]


def _normalize_event_key(raw_key: Any, raw_item: RawNewsItem) -> str:
    if isinstance(raw_key, str) and raw_key.strip():
        cleaned = raw_key.strip().lower().replace("_", "-").replace(" ", "-")
        cleaned = _EVENT_KEY_CLEAN_RE.sub("-", cleaned)
        cleaned = _MULTI_DASH_RE.sub("-", cleaned).strip("-")
        if cleaned:
            return cleaned[:80]
    seed = f"{raw_item.source_id}:{raw_item.title or raw_item.id}"
    digest = hashlib.sha256(seed.encode("utf-8")).hexdigest()[:12]
    return f"evt-{digest}"


def _dedup_sources(sources: Sequence[str], primary_source: str) -> list[str]:
    primary_lower = primary_source.strip().lower()
    result: list[str] = []
    seen: set[str] = set()
    for src in sources:
        cleaned = src.strip()
        if not cleaned:
            continue
        lowered = cleaned.lower()
        if lowered == primary_lower or lowered in seen:
            continue
        seen.add(lowered)
        result.append(cleaned)
    return result


def _parse_batch_results(
    payload: dict[str, Any],
    batch: Sequence[RawNewsItem],
    now_utc: datetime,
) -> tuple[list[AnalyzedNewsItem], list[str]]:
    """Validate, reconcile cross-source duplicates, and clamp parsed LLM batch entries."""
    raw_results = payload["results"]
    entries_by_index: dict[int, dict[str, Any]] = {}
    for entry in raw_results:
        if not isinstance(entry, dict):
            continue
        idx = _coerce_int(entry.get("index"))
        if idx is None or not (0 <= idx < len(batch)):
            continue
        if idx not in entries_by_index:
            entries_by_index[idx] = entry

    if not entries_by_index:
        raise _MalformedJSONError("LLM results contained no valid batch indices")

    # Resolve cross-source duplicate chains (avoid self-links and cycles).
    raw_dup_map: dict[int, int] = {}
    for idx, entry in entries_by_index.items():
        dup_of = _coerce_int(entry.get("duplicate_of_index"))
        if dup_of is not None and 0 <= dup_of < len(batch) and dup_of != idx:
            raw_dup_map[idx] = dup_of

    duplicate_indices: set[int] = set()
    extra_corroboration: dict[int, list[str]] = {}
    for idx in sorted(raw_dup_map):
        visited = [idx]
        curr = raw_dup_map[idx]
        cycle = False
        while curr in raw_dup_map:
            if curr in visited:
                cycle = True
                break
            visited.append(curr)
            curr = raw_dup_map[curr]
        if cycle:
            root = min(visited)
            if idx == root:
                continue
        else:
            root = curr
        duplicate_indices.add(idx)
        extra_corroboration.setdefault(root, []).append(batch[idx].source_name)

    analyzed: list[AnalyzedNewsItem] = []
    dropped_item_ids: list[str] = []

    for idx in sorted(entries_by_index):
        raw_item = batch[idx]
        entry = entries_by_index[idx]

        if idx in duplicate_indices:
            dropped_item_ids.append(raw_item.id)
            continue

        raw_grade = str(entry.get("grade", "")).strip().upper()
        grade: Grade = raw_grade if raw_grade in _VALID_GRADES else "C"  # type: ignore[assignment]
        should_push = _coerce_bool(entry.get("should_push"), default=grade in {"S", "A"})

        if grade in {"B", "C"} or not should_push:
            dropped_item_ids.append(raw_item.id)
            continue

        raw_title_zh = entry.get("title_zh")
        title_zh = (
            raw_title_zh.strip()
            if isinstance(raw_title_zh, str) and raw_title_zh.strip()
            else raw_item.title.strip()
        )[:MAX_TITLE_ZH_CHARS]

        summary_zh = _normalize_summary(
            entry.get("summary_zh"),
            fallback_text=raw_item.summary or raw_item.title,
        )

        raw_logic_zh = entry.get("logic_zh")
        logic_zh = (
            raw_logic_zh.strip() if isinstance(raw_logic_zh, str) else ""
        )[:MAX_LOGIC_ZH_CHARS]

        raw_corrob = entry.get("corroborating_sources")
        llm_corrob: list[str] = []
        if isinstance(raw_corrob, list):
            llm_corrob = [str(s) for s in raw_corrob if isinstance(s, str)]
        elif isinstance(raw_corrob, str) and raw_corrob.strip():
            llm_corrob = [raw_corrob]

        corroborating = _dedup_sources(
            [*llm_corrob, *extra_corroboration.get(idx, [])],
            primary_source=raw_item.source_name,
        )

        pub_utc = (
            _ensure_utc(raw_item.published_at)
            if raw_item.published_at is not None
            else now_utc
        )

        analyzed.append(
            AnalyzedNewsItem(
                raw_id=raw_item.id,
                should_push=True,
                grade=grade,
                categories=_normalize_categories(
                    entry.get("categories"),
                    fallback_hint=raw_item.category_hint,
                ),
                title_zh=title_zh,
                summary_zh=summary_zh,
                affected_assets=_normalize_assets(entry.get("affected_assets")),
                sentiment=_normalize_sentiment(entry.get("sentiment")),
                logic_zh=logic_zh,
                event_key=_normalize_event_key(entry.get("event_key"), raw_item),
                source_name=raw_item.source_name,
                corroborating_sources=corroborating,
                url=raw_item.url,
                published_at=pub_utc,
            )
        )

    return analyzed, dropped_item_ids


def _build_user_prompt(
    batch: Sequence[RawNewsItem],
    recent_event_keys: Sequence[str],
) -> str:
    dedup_keys: list[str] = []
    seen_keys: set[str] = set()
    for key in recent_event_keys:
        cleaned = key.strip().lower()
        if cleaned and cleaned not in seen_keys:
            seen_keys.add(cleaned)
            dedup_keys.append(cleaned)
            if len(dedup_keys) >= MAX_RECENT_EVENT_KEYS:
                break

    serialized_items = [
        {
            "index": idx,
            "source_name": item.source_name,
            "source_tier": item.source_tier,
            "category_hint": item.category_hint,
            "language": item.language,
            "published_at": (
                _ensure_utc(item.published_at).isoformat()
                if item.published_at is not None
                else None
            ),
            "title": item.title.strip()[:300],
            "summary": item.summary.strip()[:500],
        }
        for idx, item in enumerate(batch)
    ]

    return json.dumps(
        {
            "recent_event_keys": dedup_keys,
            "items": serialized_items,
        },
        ensure_ascii=False,
    )


class DeepSeekAnalyzer:
    """Batched OpenAI-compatible DeepSeek analyzer with deterministic S-tier fallback."""

    def __init__(
        self,
        settings: Settings,
        client: httpx.Client | None = None,
        redactor: SecretRedactor | None = None,
    ) -> None:
        self._settings = settings
        self._client = client
        self._key_redactor = SecretRedactor([settings.llm_api_key])
        self._extra_redactor = redactor

    def _redact(self, text: str) -> str:
        cleaned = self._key_redactor.redact(text)
        if self._extra_redactor is not None:
            cleaned = self._extra_redactor.redact(cleaned)
        return cleaned

    def _extract_error_detail(self, response: httpx.Response) -> str:
        detail = ""
        try:
            body = response.json()
            if isinstance(body, dict):
                err_obj = body.get("error")
                if isinstance(err_obj, dict) and err_obj.get("message"):
                    detail = str(err_obj["message"])
                elif body.get("message"):
                    detail = str(body["message"])
        except Exception:
            detail = ""
        if not detail:
            detail = response.text.strip()[:300]
        return self._redact(detail or f"HTTP {response.status_code}")

    def _is_deepseek_target(self) -> bool:
        return (
            "deepseek" in self._settings.llm_base_url.lower()
            or self._settings.llm_model.lower().startswith("deepseek")
        )

    def _call_batch_with_retry(
        self,
        client: httpx.Client,
        batch: Sequence[RawNewsItem],
        recent_event_keys: Sequence[str],
        now_utc: datetime,
    ) -> tuple[list[AnalyzedNewsItem], list[str]]:
        endpoint = f"{self._settings.llm_base_url.rstrip('/')}/chat/completions"
        headers = {
            "Authorization": f"Bearer {self._settings.llm_api_key.strip()}",
            "Content-Type": "application/json",
        }
        request_body: dict[str, Any] = {
            "model": self._settings.llm_model,
            "temperature": LLM_TEMPERATURE,
            "max_tokens": LLM_MAX_TOKENS,
            "response_format": {"type": "json_object"},
            "messages": [
                {"role": "system", "content": SYSTEM_PROMPT},
                {
                    "role": "user",
                    "content": _build_user_prompt(batch, recent_event_keys),
                },
            ],
        }
        if self._is_deepseek_target():
            # DeepSeek-V4/Flash enables thinking by default; disable it so
            # reasoning_content never consumes max_tokens and leaves content empty.
            request_body["thinking"] = {"type": "disabled"}

        last_error: LLMCallError | None = None
        for attempt in range(2):
            try:
                response = client.post(
                    endpoint,
                    headers=headers,
                    json=request_body,
                    timeout=self._settings.llm_timeout_seconds,
                )
            except httpx.HTTPError as exc:
                safe_msg = self._redact(f"DeepSeek request error: {exc}")
                last_error = LLMCallError(
                    safe_msg,
                    kind=LLMErrorKind.TRANSIENT,
                    status_code=None,
                )
                if attempt == 0:
                    logger.warning("%s (retrying once)", safe_msg)
                    continue
                raise last_error from exc

            status = response.status_code
            if status in {401, 402}:
                detail = self._extract_error_detail(response)
                raise LLMCallError(
                    f"DeepSeek HTTP {status}: {detail}",
                    kind=LLMErrorKind.PERMANENT_AUTH_OR_QUOTA,
                    status_code=status,
                )

            if status == 429 or status >= 500:
                detail = self._extract_error_detail(response)
                last_error = LLMCallError(
                    f"DeepSeek HTTP {status}: {detail}",
                    kind=LLMErrorKind.TRANSIENT,
                    status_code=status,
                )
                if attempt == 0:
                    logger.warning("%s (retrying once)", last_error)
                    continue
                raise last_error

            if status >= 400:
                detail = self._extract_error_detail(response)
                raise LLMCallError(
                    f"DeepSeek HTTP {status}: {detail}",
                    kind=LLMErrorKind.TRANSIENT,
                    status_code=status,
                )

            try:
                envelope = response.json()
                choices = envelope["choices"]
                choice0 = choices[0]
                finish_reason = choice0.get("finish_reason")
                content = choice0["message"]["content"]
                parsed = _extract_and_parse_json(content)
                return _parse_batch_results(parsed, batch, now_utc=now_utc)
            except (
                _MalformedJSONError,
                ValueError,
                KeyError,
                IndexError,
                TypeError,
            ) as exc:
                finish_hint = (
                    f" (finish_reason={finish_reason})"
                    if "finish_reason" in locals() and finish_reason
                    else ""
                )
                safe_msg = self._redact(
                    f"Malformed DeepSeek JSON response{finish_hint}: {exc}"
                )
                last_error = LLMCallError(
                    safe_msg,
                    kind=LLMErrorKind.TRANSIENT,
                    status_code=None,
                )
                if attempt == 0:
                    logger.warning("%s (retrying once)", safe_msg)
                    continue
                raise last_error from exc

        assert last_error is not None
        raise last_error

    def analyze_candidates(
        self,
        items: Sequence[RawNewsItem],
        recent_event_keys: Sequence[str] = (),
    ) -> AnalysisOutcome:
        """Analyze up to 30 prioritized candidates in batches of 15 with safe S-tier fallback."""
        if not items:
            return AnalysisOutcome(
                analyzed=[],
                dropped_item_ids=[],
                used_fallback=False,
                llm_error=None,
            )

        now_utc = datetime.now(timezone.utc)
        prioritized = _prioritize_candidates(items)

        if not self._settings.llm_api_key.strip():
            return AnalysisOutcome(
                analyzed=fallback_evaluate(prioritized, now=now_utc),
                dropped_item_ids=[],
                used_fallback=True,
                llm_error=None,
            )

        batches = [
            prioritized[i : i + LLM_BATCH_SIZE]
            for i in range(0, len(prioritized), LLM_BATCH_SIZE)
        ][:LLM_MAX_BATCHES]

        analyzed: list[AnalyzedNewsItem] = []
        dropped_item_ids: list[str] = []
        running_event_keys: list[str] = list(recent_event_keys)

        owns_client = self._client is None
        client = (
            self._client
            if self._client is not None
            else httpx.Client(timeout=self._settings.llm_timeout_seconds)
        )

        try:
            for batch_idx, batch in enumerate(batches):
                try:
                    batch_analyzed, batch_dropped = self._call_batch_with_retry(
                        client=client,
                        batch=batch,
                        recent_event_keys=running_event_keys,
                        now_utc=now_utc,
                    )
                except LLMCallError as exc:
                    logger.warning(
                        "DeepSeek analysis failed (%s); falling back to S-tier rules: %s",
                        exc.kind.value,
                        self._redact(str(exc)),
                    )
                    remaining = [
                        raw_item
                        for rem_batch in batches[batch_idx:]
                        for raw_item in rem_batch
                    ]
                    analyzed.extend(fallback_evaluate(remaining, now=now_utc))
                    return AnalysisOutcome(
                        analyzed=analyzed,
                        dropped_item_ids=dropped_item_ids,
                        used_fallback=True,
                        llm_error=exc,
                    )

                analyzed.extend(batch_analyzed)
                dropped_item_ids.extend(batch_dropped)
                for result_item in batch_analyzed:
                    if result_item.event_key:
                        running_event_keys.append(result_item.event_key)
        finally:
            if owns_client:
                client.close()

        return AnalysisOutcome(
            analyzed=analyzed,
            dropped_item_ids=dropped_item_ids,
            used_fallback=False,
            llm_error=None,
        )
