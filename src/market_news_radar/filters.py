"""Freshness gate, rule noise blocklist, and deterministic S-tier fallback evaluator."""

from __future__ import annotations

import hashlib
import re
from collections.abc import Sequence
from datetime import datetime, timedelta, timezone

from market_news_radar.models import (
    AnalyzedNewsItem,
    DisplayCategory,
    RawNewsItem,
)
from market_news_radar.state import canonicalize_url, normalize_title

MAX_AGE_MINUTES = 90
MAX_FUTURE_SKEW_MINUTES = 15
FALLBACK_LOGIC_ZH = "规则兜底：命中 S 级突发关键词（未经过 AI 深度分析）"

_NOISE_PATTERNS: tuple[re.Pattern[str], ...] = tuple(
    re.compile(pattern, re.IGNORECASE)
    for pattern in (
        r"\bsponsored\b",
        r"\bpress\s+release\b",
        r"\bprice\s+prediction\b",
        r"\bprice\s+analysis\b",
        r"\bweekly\s+recap\b",
        r"\bdaily\s+recap\b",
        r"\bmarket\s+recap\b",
        r"\btop\s+\d+\s+(?:altcoins?|coins?|cryptos?|tokens?|stocks?)\s+to\s+buy\b",
        r"\bpodcast\b",
        r"\bwebinar\b",
        r"\badvertorial\b",
        r"\bpartner\s+content\b",
        r"\bpaid\s+post\b",
        r"推广软文|赞助内容|广告推广|周报复盘|行情周报",
    )
)

_MACRO_S_PATTERNS: tuple[re.Pattern[str], ...] = tuple(
    re.compile(pattern, re.IGNORECASE)
    for pattern in (
        r"\bfomc\b",
        r"\bfederal\s+reserve\b",
        r"\bpowell\b",
        r"\bcpi\b",
        r"\bpce\b",
        r"\bnon[\s-]?farm\s+payrolls?\b",
        r"\binterest\s+rates?\b",
        r"\brate\s+(?:cuts?|hikes?|decision|hold)\b",
        r"\btariffs?\b",
        r"美联储|鲍威尔|降息|加息|非农|关税",
    )
)

_CRYPTO_S_PATTERNS: tuple[re.Pattern[str], ...] = tuple(
    re.compile(pattern, re.IGNORECASE)
    for pattern in (
        r"\bsec\b.{0,40}\b(?:approves?|approved|approval|rejects?|rejected|rejection)\b",
        r"\bspot\s+(?:[a-z]+\s+){0,2}etf\b",
        r"\bbinance\s+(?:will\s+)?(?:list|delist|lists|delists)\b",
        r"\b(?:hack|hacked|hacks|exploit|exploited|exploits|depeg|depegged|depegs|de-peg|de-pegged)\b",
        r"上币|下架|被盗|脱锚|现货\s*etf",
    )
)

_US_STOCK_S_PATTERNS: tuple[re.Pattern[str], ...] = tuple(
    re.compile(pattern, re.IGNORECASE)
    for pattern in (
        r"\bearnings\s+(?:beat|beats|miss|misses|missed)\b",
        r"\b(?:beats?|misses?|missed)\s+(?:q[1-4]\s+)?earnings\b",
        r"\bguidance\b",
        r"\b(?:nvda|aapl|msft|tsla|meta|amzn|googl)\b",
        r"\bantitrust\b",
        r"\bexport\s+controls?\b",
        r"财报超预期|财报不及预期|业绩指引|反垄断|出口管制",
    )
)

_ASSET_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("BTC", re.compile(r"\b(?:btc|bitcoin)\b|比特币", re.IGNORECASE)),
    ("ETH", re.compile(r"\b(?:eth|ethereum|ether)\b|以太坊", re.IGNORECASE)),
    ("SOL", re.compile(r"\b(?:sol|solana)\b", re.IGNORECASE)),
    ("BNB", re.compile(r"\b(?:bnb|binance)\b|币安", re.IGNORECASE)),
    ("USDT", re.compile(r"\busdt\b|\btether\b", re.IGNORECASE)),
    ("USDC", re.compile(r"\busdc\b", re.IGNORECASE)),
    ("NVDA", re.compile(r"\b(?:nvda|nvidia)\b|英伟达", re.IGNORECASE)),
    ("AAPL", re.compile(r"\b(?:aapl|apple)\b", re.IGNORECASE)),
    ("MSFT", re.compile(r"\b(?:msft|microsoft)\b", re.IGNORECASE)),
    ("TSLA", re.compile(r"\b(?:tsla|tesla)\b|特斯拉", re.IGNORECASE)),
    ("META", re.compile(r"\bmeta\b", re.IGNORECASE)),
    ("AMZN", re.compile(r"\b(?:amzn|amazon)\b", re.IGNORECASE)),
    ("GOOGL", re.compile(r"\b(?:googl|alphabet)\b", re.IGNORECASE)),
    ("QQQ", re.compile(r"\b(?:qqq|nasdaq)\b|纳指|纳斯达克", re.IGNORECASE)),
    ("SPY", re.compile(r"\b(?:spy|s&p\s*500)\b|标普", re.IGNORECASE)),
)


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def filter_fresh(
    items: Sequence[RawNewsItem],
    now: datetime,
    max_age_minutes: int = MAX_AGE_MINUTES,
    max_future_skew_minutes: int = MAX_FUTURE_SKEW_MINUTES,
) -> list[RawNewsItem]:
    """Keep items published within [now - max_age_minutes, now + max_future_skew_minutes].

    Naive timestamps are treated as UTC. Items with missing published_at are kept only
    when item.is_flash is True.
    """
    now_utc = _ensure_utc(now)
    max_age = timedelta(minutes=max_age_minutes)
    max_future = now_utc + timedelta(minutes=max_future_skew_minutes)
    fresh: list[RawNewsItem] = []

    for item in items:
        if item.published_at is None:
            if item.is_flash:
                fresh.append(item)
            continue

        pub_utc = _ensure_utc(item.published_at)
        if pub_utc > max_future:
            continue
        if (now_utc - pub_utc) > max_age:
            continue
        fresh.append(item)

    return fresh


def is_noise_item(item: RawNewsItem) -> bool:
    """Return True if the item title matches promotional, recap, or low-signal templates."""
    title = item.title.strip()
    if not title:
        return False
    return any(pattern.search(title) for pattern in _NOISE_PATTERNS)


def _extract_assets(text: str, categories: list[DisplayCategory]) -> list[str]:
    assets: list[str] = []
    for symbol, pattern in _ASSET_PATTERNS:
        if pattern.search(text):
            assets.append(symbol)
            if len(assets) >= 4:
                return assets
    if not assets:
        fallback_map: dict[DisplayCategory, str] = {
            "宏观": "宏观大盘",
            "币圈": "加密市场",
            "美股": "美股大盘",
        }
        assets = [fallback_map[cat] for cat in categories[:4]]
    return assets


def fallback_evaluate(
    items: Sequence[RawNewsItem],
    now: datetime | None = None,
) -> list[AnalyzedNewsItem]:
    """Deterministically promote high-confidence S-tier breaking catalysts when LLM is unavailable."""
    fallback_now = _ensure_utc(now) if now is not None else datetime.now(timezone.utc)
    analyzed: list[AnalyzedNewsItem] = []

    for item in items:
        if is_noise_item(item):
            continue

        text = item.title.strip() or item.summary.strip()
        if not text:
            continue

        matched_categories: list[DisplayCategory] = []
        if any(p.search(text) for p in _MACRO_S_PATTERNS):
            matched_categories.append("宏观")
        if any(p.search(text) for p in _CRYPTO_S_PATTERNS):
            matched_categories.append("币圈")
        if any(p.search(text) for p in _US_STOCK_S_PATTERNS):
            matched_categories.append("美股")

        if not matched_categories:
            continue

        pub_utc = (
            _ensure_utc(item.published_at)
            if item.published_at is not None
            else fallback_now
        )
        norm_title = normalize_title(item.title) or item.id
        event_digest = hashlib.sha256(norm_title.encode("utf-8")).hexdigest()[:12]
        summary_text = (item.summary.strip() or item.title.strip())[:140]
        clean_url = canonicalize_url(item.url) if item.url.strip() else item.url

        analyzed.append(
            AnalyzedNewsItem(
                raw_id=item.id,
                should_push=True,
                grade="S",
                categories=matched_categories,
                title_zh=item.title.strip()[:120],
                summary_zh=summary_text,
                affected_assets=_extract_assets(text, matched_categories),
                sentiment="中性观望",
                logic_zh=FALLBACK_LOGIC_ZH,
                event_key=f"fallback-{event_digest}",
                source_name=item.source_name,
                corroborating_sources=[],
                url=clean_url,
                published_at=pub_utc,
            )
        )

    return analyzed
