"""RSS/Atom news source adapter with HTML sanitization and UTC timestamp normalization."""

from __future__ import annotations

import html
import re
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from html.parser import HTMLParser
from typing import Any

import feedparser
import httpx

from market_news_radar.models import RawNewsItem, SourceConfig
from market_news_radar.state import canonicalize_url, url_hash

SUMMARY_MAX_CHARS = 500
DEFAULT_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/131.0.0.0 Safari/537.36"
)

_WHITESPACE_RE = re.compile(r"\s+")
_TRAILING_TZ_RE = re.compile(r"\s+([A-Za-z]{1,5})$")
_TZ_ABBREV_OFFSETS: dict[str, str] = {
    "GMT": "+0000",
    "UTC": "+0000",
    "UT": "+0000",
    "Z": "+0000",
    "EST": "-0500",
    "EDT": "-0400",
    "CST": "-0600",
    "CDT": "-0500",
    "MST": "-0700",
    "MDT": "-0600",
    "PST": "-0800",
    "PDT": "-0700",
    "BST": "+0100",
    "CET": "+0100",
    "CEST": "+0200",
    "EET": "+0200",
    "EEST": "+0300",
    "JST": "+0900",
    "HKT": "+0800",
    "SGT": "+0800",
}


class _HTMLTextExtractor(HTMLParser):
    """Strip HTML tags while preserving spacing across block boundaries and skipping scripts."""

    _BLOCK_TAGS = frozenset(
        {
            "p",
            "div",
            "br",
            "li",
            "tr",
            "td",
            "th",
            "h1",
            "h2",
            "h3",
            "h4",
            "h5",
            "h6",
            "blockquote",
            "hr",
            "section",
            "article",
            "header",
            "footer",
            "dd",
            "dt",
        }
    )
    _SKIP_TAGS = frozenset({"script", "style"})

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._parts: list[str] = []
        self._skip_depth = 0

    def handle_starttag(
        self, tag: str, attrs: list[tuple[str, str | None]]
    ) -> None:
        lower = tag.lower()
        if lower in self._SKIP_TAGS:
            self._skip_depth += 1
            return
        if self._skip_depth == 0 and lower in self._BLOCK_TAGS:
            self._parts.append(" ")

    def handle_startendtag(
        self, tag: str, attrs: list[tuple[str, str | None]]
    ) -> None:
        lower = tag.lower()
        if self._skip_depth == 0 and lower in self._BLOCK_TAGS:
            self._parts.append(" ")

    def handle_endtag(self, tag: str) -> None:
        lower = tag.lower()
        if lower in self._SKIP_TAGS:
            if self._skip_depth > 0:
                self._skip_depth -= 1
            return
        if self._skip_depth == 0 and lower in self._BLOCK_TAGS:
            self._parts.append(" ")

    def handle_data(self, data: str) -> None:
        if self._skip_depth == 0:
            self._parts.append(data)

    def get_text(self) -> str:
        return "".join(self._parts)


def clean_html_text(raw: str) -> str:
    """Strip HTML markup, decode HTML entities, and collapse whitespace."""
    if not raw:
        return ""
    extractor = _HTMLTextExtractor()
    extractor.feed(raw)
    extractor.close()
    text = html.unescape(extractor.get_text())
    return _WHITESPACE_RE.sub(" ", text).strip()


def truncate_summary(text: str, max_chars: int = SUMMARY_MAX_CHARS) -> str:
    """Truncate text to at most max_chars characters."""
    if len(text) <= max_chars:
        return text
    return text[:max_chars].rstrip()


def _parse_datetime_string(raw: str) -> datetime | None:
    text = raw.strip()
    if not text:
        return None

    # 1) Try ISO-8601 (supports Z, +HH:MM, +HHMM, fractional seconds, and naive ISO).
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        dt = None

    if dt is not None:
        if dt.tzinfo is None:
            return dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)

    # 2) Try RFC-2822 (mapping common named timezones such as EST/EDT before parsing).
    candidate = text
    tz_match = _TRAILING_TZ_RE.search(candidate)
    if tz_match:
        offset = _TZ_ABBREV_OFFSETS.get(tz_match.group(1).upper())
        if offset is not None:
            candidate = f"{candidate[: tz_match.start()]} {offset}"

    try:
        dt = parsedate_to_datetime(candidate)
    except (TypeError, ValueError, IndexError, OverflowError):
        dt = None

    if dt is not None:
        if dt.tzinfo is None:
            return dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)

    return None


def _struct_time_to_utc(value: Any) -> datetime | None:
    if not isinstance(value, time.struct_time):
        return None
    try:
        return datetime(
            value.tm_year,
            value.tm_mon,
            value.tm_mday,
            value.tm_hour,
            value.tm_min,
            min(value.tm_sec, 59),
            tzinfo=timezone.utc,
        )
    except (ValueError, TypeError, OverflowError):
        return None


def _entry_raw_get(entry: Any, key: str) -> Any:
    """Read key directly from a FeedParserDict without deprecated alias warnings."""
    if isinstance(entry, dict):
        return dict.get(entry, key)
    return entry.get(key)


def _extract_published_at(entry: Any) -> datetime | None:
    for raw_key, parsed_key in (
        ("published", "published_parsed"),
        ("pubDate", None),
        ("updated", "updated_parsed"),
        ("created", "created_parsed"),
        ("dc_date", None),
    ):
        raw_val = _entry_raw_get(entry, raw_key)
        if isinstance(raw_val, str) and raw_val.strip():
            dt = _parse_datetime_string(raw_val)
            if dt is not None:
                return dt
        if parsed_key is not None:
            dt = _struct_time_to_utc(_entry_raw_get(entry, parsed_key))
            if dt is not None:
                return dt
    return None


def _extract_link(entry: Any) -> str:
    raw_link = _entry_raw_get(entry, "link")
    if isinstance(raw_link, str) and raw_link.strip():
        return raw_link.strip()

    links = _entry_raw_get(entry, "links")
    if isinstance(links, list):
        for link_obj in links:
            if isinstance(link_obj, dict):
                href = link_obj.get("href")
                if isinstance(href, str) and href.strip():
                    return href.strip()

    raw_id = _entry_raw_get(entry, "id") or _entry_raw_get(entry, "guid")
    if isinstance(raw_id, str) and raw_id.strip().startswith(("http://", "https://")):
        return raw_id.strip()
    return ""


def _extract_summary(entry: Any) -> str:
    raw = _entry_raw_get(entry, "summary") or _entry_raw_get(entry, "description") or ""
    if not raw:
        content = _entry_raw_get(entry, "content")
        if isinstance(content, list) and content:
            first = content[0]
            if isinstance(first, dict):
                raw = first.get("value") or ""
    if not isinstance(raw, str):
        raw = str(raw)
    return truncate_summary(clean_html_text(raw), SUMMARY_MAX_CHARS)


def fetch_rss_source(source: SourceConfig, client: httpx.Client) -> list[RawNewsItem]:
    """Fetch and normalize an RSS/Atom feed into canonical RawNewsItem objects."""
    custom_ua = source.params.get("user_agent")
    user_agent = (
        str(custom_ua).strip()
        if isinstance(custom_ua, str) and custom_ua.strip()
        else DEFAULT_USER_AGENT
    )
    headers = {
        "User-Agent": user_agent,
        "Accept": "application/rss+xml, application/atom+xml, application/xml, text/xml;q=0.9, */*;q=0.8",
    }
    resp = client.get(source.url, headers=headers, follow_redirects=True)
    resp.raise_for_status()

    parsed = feedparser.parse(resp.text)
    entries = parsed.entries or []
    if not entries and (parsed.bozo or not parsed.get("version")):
        reason = parsed.get("bozo_exception") or "unrecognized feed format"
        raise ValueError(f"Invalid RSS/Atom feed for {source.id}: {reason}")

    items: list[RawNewsItem] = []
    for entry in entries:
        title = clean_html_text(str(_entry_raw_get(entry, "title") or ""))
        if not title:
            continue

        raw_link = _extract_link(entry)
        clean_url = canonicalize_url(raw_link) if raw_link else ""
        raw_native_id = (
            _entry_raw_get(entry, "id")
            or _entry_raw_get(entry, "guid")
            or clean_url
            or title
        )
        native_id = str(raw_native_id).strip()
        item_id = (
            url_hash(clean_url)
            if clean_url
            else url_hash(f"{source.id}:{native_id}:{title}")
        )

        items.append(
            RawNewsItem(
                id=item_id,
                native_id=native_id,
                source_id=source.id,
                source_name=source.name,
                source_tier=source.tier,
                category_hint=source.category,
                title=title,
                summary=_extract_summary(entry),
                url=clean_url,
                published_at=_extract_published_at(entry),
                language=source.language,
                is_flash=source.is_flash,
            )
        )

    return items
