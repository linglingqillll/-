"""Optional Finnhub market news JSON adapter."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import httpx

from market_news_radar.fetchers.rss import (
    DEFAULT_USER_AGENT,
    SUMMARY_MAX_CHARS,
    clean_html_text,
    truncate_summary,
)
from market_news_radar.models import RawNewsItem, SourceConfig
from market_news_radar.state import canonicalize_url, url_hash


def _parse_unix_seconds(value: Any) -> datetime | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        ts = float(value)
    except (TypeError, ValueError):
        return None
    if ts <= 0:
        return None
    try:
        return datetime.fromtimestamp(ts, tz=timezone.utc)
    except (ValueError, OverflowError, OSError):
        return None


def fetch_finnhub_news(
    source: SourceConfig, client: httpx.Client, api_key: str
) -> list[RawNewsItem]:
    """Fetch market news from Finnhub using category query param and token header."""
    category = str(source.params.get("category") or "general").strip() or "general"
    headers = {
        "User-Agent": DEFAULT_USER_AGENT,
        "Accept": "application/json",
        "X-Finnhub-Token": api_key.strip(),
    }
    resp = client.get(
        source.url,
        params={"category": category},
        headers=headers,
        follow_redirects=True,
    )
    resp.raise_for_status()

    payload = resp.json()
    if not isinstance(payload, list):
        raise ValueError("Finnhub news response must be a JSON list")

    items: list[RawNewsItem] = []
    for entry in payload:
        if not isinstance(entry, dict):
            continue
        title = clean_html_text(
            str(entry.get("headline") or entry.get("title") or "")
        )
        raw_url = str(entry.get("url") or "").strip()
        if not title or not raw_url:
            continue

        clean_url = canonicalize_url(raw_url)
        raw_native = entry.get("id")
        native_id = (
            str(raw_native).strip() if raw_native is not None else clean_url
        ) or clean_url
        summary = truncate_summary(
            clean_html_text(str(entry.get("summary") or "")),
            SUMMARY_MAX_CHARS,
        )

        items.append(
            RawNewsItem(
                id=url_hash(clean_url),
                native_id=native_id,
                source_id=source.id,
                source_name=source.name,
                source_tier=source.tier,
                category_hint=source.category,
                title=title,
                summary=summary,
                url=clean_url,
                published_at=_parse_unix_seconds(entry.get("datetime")),
                language=source.language,
                is_flash=source.is_flash,
            )
        )

    return items
