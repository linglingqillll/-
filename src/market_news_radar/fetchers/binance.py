"""Binance CMS announcements JSON adapter."""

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

DEFAULT_CATALOG_IDS: tuple[int, ...] = (48, 49, 161)
BINANCE_ANNOUNCEMENT_URL_PREFIX = "https://www.binance.com/en/support/announcement"


def _parse_ms_timestamp(value: Any) -> datetime | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        ms = float(value)
    except (TypeError, ValueError):
        return None
    if ms <= 0:
        return None
    try:
        return datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc)
    except (ValueError, OverflowError, OSError):
        return None


def _resolve_catalog_ids(source: SourceConfig) -> set[int]:
    raw_ids = source.params.get("catalog_ids")
    if raw_ids is None:
        return set(DEFAULT_CATALOG_IDS)
    resolved: set[int] = set()
    for cid in raw_ids:
        if isinstance(cid, bool):
            continue
        try:
            resolved.add(int(cid))
        except (TypeError, ValueError):
            continue
    return resolved


def fetch_binance_announcements(
    source: SourceConfig, client: httpx.Client
) -> list[RawNewsItem]:
    """Fetch Binance CMS announcements filtered by configured catalog IDs."""
    headers = {
        "User-Agent": DEFAULT_USER_AGENT,
        "Accept": "application/json, text/plain, */*",
    }
    resp = client.get(source.url, headers=headers, follow_redirects=True)
    resp.raise_for_status()

    payload = resp.json()
    if not isinstance(payload, dict):
        raise ValueError("Binance CMS response must be a JSON object")

    api_code = payload.get("code")
    if api_code is not None and str(api_code) not in {"000000", "0"}:
        detail = payload.get("message") or payload.get("msg") or ""
        raise ValueError(f"Binance CMS API error code={api_code!r}: {detail}")

    data = payload.get("data")
    catalogs = data.get("catalogs") if isinstance(data, dict) else None
    if not isinstance(catalogs, list):
        raise ValueError("Binance CMS response missing data.catalogs list")

    allowed_catalog_ids = _resolve_catalog_ids(source)
    items: list[RawNewsItem] = []

    for catalog in catalogs:
        if not isinstance(catalog, dict):
            continue
        raw_catalog_id = catalog.get("catalogId")
        if isinstance(raw_catalog_id, bool) or raw_catalog_id is None:
            continue
        try:
            catalog_id = int(raw_catalog_id)
        except (TypeError, ValueError):
            continue
        if catalog_id not in allowed_catalog_ids:
            continue

        catalog_name = clean_html_text(str(catalog.get("catalogName") or ""))
        articles = catalog.get("articles")
        if not isinstance(articles, list):
            continue

        for article in articles:
            if not isinstance(article, dict):
                continue
            code = str(article.get("code") or "").strip()
            title = clean_html_text(str(article.get("title") or ""))
            if not code or not title:
                continue

            clean_url = canonicalize_url(f"{BINANCE_ANNOUNCEMENT_URL_PREFIX}/{code}")
            raw_native = article.get("id")
            native_id = (
                str(raw_native).strip() if raw_native is not None else code
            ) or code
            raw_summary = article.get("summary") or article.get("body") or catalog_name
            summary = truncate_summary(
                clean_html_text(str(raw_summary or "")),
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
                    published_at=_parse_ms_timestamp(article.get("releaseDate")),
                    language=source.language,
                    is_flash=source.is_flash,
                )
            )

    return items
