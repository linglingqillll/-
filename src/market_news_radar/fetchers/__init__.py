"""Concurrent multi-source news fetcher dispatcher with retry and fault isolation."""

from __future__ import annotations

import logging
from collections.abc import Callable, Sequence
from concurrent.futures import Future, ThreadPoolExecutor

import httpx

from market_news_radar.fetchers.binance import fetch_binance_announcements
from market_news_radar.fetchers.finnhub import fetch_finnhub_news
from market_news_radar.fetchers.rss import DEFAULT_USER_AGENT, fetch_rss_source
from market_news_radar.models import FetchResult, RawNewsItem, Settings, SourceConfig
from market_news_radar.security import SecretRedactor

logger = logging.getLogger(__name__)

MAX_WORKERS = 8
MAX_RETRIES = 1

__all__ = [
    "fetch_all_sources",
    "fetch_binance_announcements",
    "fetch_finnhub_news",
    "fetch_rss_source",
]


def _build_default_client(settings: Settings) -> httpx.Client:
    return httpx.Client(
        timeout=settings.fetch_timeout_seconds,
        follow_redirects=True,
        headers={"User-Agent": DEFAULT_USER_AGENT},
    )


def _is_retryable_error(exc: Exception) -> bool:
    if isinstance(exc, (httpx.TimeoutException, httpx.TransportError)):
        return True
    if isinstance(exc, httpx.HTTPStatusError):
        return 500 <= exc.response.status_code < 600
    return False


def _dispatch_source(
    source: SourceConfig,
    client: httpx.Client,
    settings: Settings,
) -> list[RawNewsItem]:
    if source.adapter == "rss":
        return fetch_rss_source(source, client)
    if source.adapter == "binance_cms":
        return fetch_binance_announcements(source, client)
    if source.adapter == "finnhub":
        return fetch_finnhub_news(source, client, settings.finnhub_api_key.strip())
    raise ValueError(f"Unsupported source adapter: {source.adapter!r}")


def _fetch_single_source(
    source: SourceConfig,
    settings: Settings,
    factory: Callable[[], httpx.Client],
    redactor: SecretRedactor,
) -> tuple[list[RawNewsItem] | None, str | None]:
    last_exc: Exception | None = None
    try:
        with factory() as client:
            for attempt in range(MAX_RETRIES + 1):
                try:
                    return _dispatch_source(source, client, settings), None
                except Exception as exc:
                    last_exc = exc
                    if attempt < MAX_RETRIES and _is_retryable_error(exc):
                        redacted = redactor.redact(f"{type(exc).__name__}: {exc}")
                        logger.warning(
                            "Source %s transient failure (attempt %d/%d): %s; retrying once.",
                            source.id,
                            attempt + 1,
                            MAX_RETRIES + 1,
                            redacted,
                        )
                        continue
                    break
    except Exception as exc:
        last_exc = exc

    err_msg = redactor.redact(f"{type(last_exc).__name__}: {last_exc}")
    logger.warning("Source %s failed: %s", source.id, err_msg)
    return None, err_msg


def fetch_all_sources(
    sources: Sequence[SourceConfig],
    settings: Settings,
    client_factory: Callable[[], httpx.Client] | None = None,
) -> FetchResult:
    """Fetch all enabled sources concurrently with retry and per-source fault isolation."""
    active_sources: list[SourceConfig] = []
    skipped_sources: list[str] = []

    for source in sources:
        if not source.enabled:
            skipped_sources.append(source.id)
            continue
        if source.adapter == "finnhub" and not settings.finnhub_api_key.strip():
            skipped_sources.append(source.id)
            continue
        active_sources.append(source)

    if not active_sources:
        return FetchResult(skipped_sources=skipped_sources)

    redactor = SecretRedactor(
        [
            settings.finnhub_api_key,
            settings.llm_api_key,
            settings.feishu_webhook_url,
            settings.feishu_webhook_secret,
        ]
    )
    factory = (
        client_factory
        if client_factory is not None
        else (lambda: _build_default_client(settings))
    )

    futures: list[tuple[SourceConfig, Future[tuple[list[RawNewsItem] | None, str | None]]]] = []
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        for source in active_sources:
            fut = executor.submit(
                _fetch_single_source,
                source,
                settings,
                factory,
                redactor,
            )
            futures.append((source, fut))

        all_items: list[RawNewsItem] = []
        succeeded_sources: list[str] = []
        failed_sources: dict[str, str] = {}

        for source, fut in futures:
            try:
                items, err = fut.result()
            except Exception as exc:
                items = None
                err = redactor.redact(f"{type(exc).__name__}: {exc}")

            if err is not None or items is None:
                failed_sources[source.id] = err or "Unknown fetch error"
            else:
                succeeded_sources.append(source.id)
                all_items.extend(items)

    return FetchResult(
        items=all_items,
        succeeded_sources=succeeded_sources,
        failed_sources=failed_sources,
        skipped_sources=skipped_sources,
    )
