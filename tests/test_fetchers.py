"""Unit tests for RSS, Binance CMS, Finnhub, and concurrent isolation fetchers."""

from __future__ import annotations

import threading
import time
from datetime import datetime, timezone

import httpx
import pytest

from market_news_radar.fetchers import (
    _build_default_client,
    fetch_all_sources,
)
from market_news_radar.fetchers.binance import fetch_binance_announcements
from market_news_radar.fetchers.finnhub import fetch_finnhub_news
from market_news_radar.fetchers.rss import fetch_rss_source
from market_news_radar.models import Settings, SourceConfig
from market_news_radar.state import canonicalize_url, url_hash


def test_rss_adapter_normalizes_mixed_and_missing_dates_and_strips_html() -> None:
    xml = """<?xml version="1.0"?><rss version="2.0"><channel>
      <item>
        <title>Fed Holds Rates</title>
        <link>https://cnbc.com/1?utm_source=rss&amp;utm_medium=feed#top</link>
        <guid>g1</guid>
        <pubDate>Thu, 24 Dec 2026 11:50:00 GMT</pubDate>
        <description><![CDATA[<p>Core <b>CPI</b> cooled.</p>]]></description>
      </item>
      <item>
        <title>No Date Entry</title>
        <link>https://cnbc.com/2</link>
        <guid>g2</guid>
        <description>Plain text</description>
      </item>
    </channel></rss>"""
    transport = httpx.MockTransport(lambda req: httpx.Response(200, text=xml))
    src = SourceConfig(
        id="cnbc",
        name="CNBC",
        adapter="rss",
        url="https://cnbc.com/rss",
        category="macro",
        language="en",
        tier=1,
    )
    items = fetch_rss_source(src, httpx.Client(transport=transport))
    assert len(items) == 2
    assert items[0].url == "https://cnbc.com/1"
    assert items[0].id == url_hash("https://cnbc.com/1")
    assert items[0].native_id == "g1"
    assert items[0].summary == "Core CPI cooled."
    assert items[0].published_at == datetime(2026, 12, 24, 11, 50, tzinfo=timezone.utc)
    assert items[1].published_at is None
    assert items[1].id == url_hash("https://cnbc.com/2")


def test_rss_adapter_handles_iso8601_naive_tz_abbreviations_and_malformed_dates() -> None:
    atom_and_rss = """<?xml version="1.0" encoding="UTF-8"?>
    <rss version="2.0" xmlns:dc="http://purl.org/dc/elements/1.1/">
      <channel>
        <item>
          <title>ISO Zulu</title>
          <link>https://example.com/iso-z</link>
          <pubDate>2026-12-24T11:50:00Z</pubDate>
        </item>
        <item>
          <title>ISO Plus 8</title>
          <link>https://example.com/iso-plus8</link>
          <pubDate>2026-12-24T19:50:00+08:00</pubDate>
        </item>
        <item>
          <title>ISO Naive</title>
          <link>https://example.com/iso-naive</link>
          <pubDate>2026-12-24T11:50:00</pubDate>
        </item>
        <item>
          <title>RFC2822 EST</title>
          <link>https://example.com/rfc-est</link>
          <pubDate>Thu, 24 Dec 2026 06:50:00 EST</pubDate>
        </item>
        <item>
          <title>RFC2822 Numeric Offset</title>
          <link>https://example.com/rfc-offset</link>
          <pubDate>Thu, 24 Dec 2026 06:50:00 -0500</pubDate>
        </item>
        <item>
          <title>RFC2822 Naive</title>
          <link>https://example.com/rfc-naive</link>
          <pubDate>Thu, 24 Dec 2026 11:50:00</pubDate>
        </item>
        <item>
          <title>Malformed Date</title>
          <link>https://example.com/malformed</link>
          <pubDate>not-a-real-timestamp</pubDate>
        </item>
      </channel>
    </rss>"""
    transport = httpx.MockTransport(lambda req: httpx.Response(200, text=atom_and_rss))
    src = SourceConfig(
        id="mixed",
        name="Mixed",
        adapter="rss",
        url="https://example.com/rss",
        category="macro",
        language="en",
        tier=1,
    )
    items = fetch_rss_source(src, httpx.Client(transport=transport))
    by_title = {item.title: item for item in items}
    expected = datetime(2026, 12, 24, 11, 50, tzinfo=timezone.utc)

    for key in (
        "ISO Zulu",
        "ISO Plus 8",
        "ISO Naive",
        "RFC2822 EST",
        "RFC2822 Numeric Offset",
        "RFC2822 Naive",
    ):
        dt = by_title[key].published_at
        assert dt is not None, f"{key} should parse to datetime"
        assert dt.tzinfo == timezone.utc, f"{key} should be UTC-aware"
        assert dt == expected, f"{key} mismatch: {dt}"

    assert by_title["Malformed Date"].published_at is None


def test_rss_adapter_truncates_summary_to_500_chars_and_unescapes_entities() -> None:
    long_text = "A" * 650
    xml = f"""<?xml version="1.0"?><rss version="2.0"><channel>
      <item>
        <title>AT&amp;T &amp; Fed &mdash; Q4 &#39;Beat&#39;</title>
        <link>https://example.com/a</link>
        <description><![CDATA[<script>alert(1)</script><p>First line.</p><p>Second &amp; third &mdash; {long_text}</p>]]></description>
      </item>
    </channel></rss>"""
    transport = httpx.MockTransport(lambda req: httpx.Response(200, text=xml))
    src = SourceConfig(
        id="s",
        name="S",
        adapter="rss",
        url="https://example.com/rss",
        category="us_stock",
        language="en",
        tier=1,
    )
    items = fetch_rss_source(src, httpx.Client(transport=transport))
    assert len(items) == 1
    assert items[0].title == "AT&T & Fed — Q4 'Beat'"
    assert "alert(1)" not in items[0].summary
    assert items[0].summary.startswith("First line. Second & third — ")
    assert len(items[0].summary) == 500


def test_rss_adapter_follows_redirects_and_sends_browser_user_agent() -> None:
    seen_headers: list[dict[str, str]] = []

    def handler(req: httpx.Request) -> httpx.Response:
        seen_headers.append(dict(req.headers))
        if str(req.url) == "https://old.example.com/rss":
            return httpx.Response(302, headers={"Location": "https://new.example.com/rss"})
        return httpx.Response(
            200,
            text="<rss><channel><item><title>Redirected</title><link>https://new.example.com/1</link></item></channel></rss>",
        )

    src = SourceConfig(
        id="redir",
        name="Redir",
        adapter="rss",
        url="https://old.example.com/rss",
        category="crypto",
        language="en",
        tier=1,
    )
    # Explicitly construct client with follow_redirects=False to prove adapter passes follow_redirects=True
    items = fetch_rss_source(
        src,
        httpx.Client(transport=httpx.MockTransport(handler), follow_redirects=False),
    )
    assert len(items) == 1
    assert items[0].title == "Redirected"
    assert len(seen_headers) == 2
    ua = seen_headers[0].get("user-agent", "")
    assert "Mozilla/5.0" in ua
    assert "python-httpx" not in ua.lower()


def test_rss_adapter_supports_custom_user_agent_param() -> None:
    seen_ua: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        seen_ua.append(req.headers.get("user-agent", ""))
        return httpx.Response(
            200,
            text="<rss><channel><item><title>CoinDesk Story</title><link>https://coindesk.com/1</link></item></channel></rss>",
        )

    src = SourceConfig(
        id="coindesk",
        name="CoinDesk",
        adapter="rss",
        url="https://coindesk.com/rss",
        category="crypto",
        language="en",
        tier=1,
        params={"user_agent": "MarketNewsRadar/0.1 (+https://github.com/market-news-radar)"},
    )
    items = fetch_rss_source(src, httpx.Client(transport=httpx.MockTransport(handler)))
    assert len(items) == 1
    assert seen_ua == ["MarketNewsRadar/0.1 (+https://github.com/market-news-radar)"]


def test_rss_adapter_raises_on_invalid_non_feed_html_body() -> None:
    transport = httpx.MockTransport(
        lambda req: httpx.Response(200, text="<html><body>Blocked by WAF</body></html>")
    )
    src = SourceConfig(
        id="waf",
        name="WAF",
        adapter="rss",
        url="https://waf.example.com/rss",
        category="crypto",
        language="en",
        tier=1,
    )
    with pytest.raises(ValueError):
        fetch_rss_source(src, httpx.Client(transport=transport))


def test_rss_adapter_accepts_valid_empty_feed_and_atom_updated() -> None:
    empty_xml = '<?xml version="1.0"?><rss version="2.0"><channel><title>Empty</title></channel></rss>'
    src = SourceConfig(
        id="empty",
        name="Empty",
        adapter="rss",
        url="https://empty.example.com/rss",
        category="macro",
        language="en",
        tier=1,
    )
    assert (
        fetch_rss_source(
            src,
            httpx.Client(
                transport=httpx.MockTransport(lambda req: httpx.Response(200, text=empty_xml))
            ),
        )
        == []
    )

    atom_xml = """<?xml version="1.0" encoding="utf-8"?>
    <feed xmlns="http://www.w3.org/2005/Atom">
      <title>Fed Atom</title>
      <entry>
        <title>FOMC Minutes Released</title>
        <id>urn:uuid:1234</id>
        <link href="https://federalreserve.gov/fomc?utm_source=atom"/>
        <updated>2026-12-24T11:50:00Z</updated>
        <content type="html">&lt;p&gt;Key &lt;b&gt;takeaways&lt;/b&gt;.&lt;/p&gt;</content>
      </entry>
    </feed>"""
    atom_items = fetch_rss_source(
        src,
        httpx.Client(
            transport=httpx.MockTransport(lambda req: httpx.Response(200, text=atom_xml))
        ),
    )
    assert len(atom_items) == 1
    assert atom_items[0].url == "https://federalreserve.gov/fomc"
    assert atom_items[0].summary == "Key takeaways."
    assert atom_items[0].published_at == datetime(2026, 12, 24, 11, 50, tzinfo=timezone.utc)


def test_binance_cms_adapter_filters_listing_delisting_catalogs() -> None:
    payload = {
        "code": "000000",
        "data": {
            "catalogs": [
                {
                    "catalogId": 48,
                    "catalogName": "New Cryptocurrency Listing",
                    "articles": [
                        {
                            "id": 101,
                            "code": "abc101",
                            "title": "Binance Will List FOOCOIN",
                            "releaseDate": 1798113000000,
                        }
                    ],
                },
                {
                    "catalogId": 161,
                    "catalogName": "Delisting",
                    "articles": [
                        {
                            "id": 103,
                            "code": "def103",
                            "title": "Notice of Removal of BARCOIN",
                            "releaseDate": 1798113600000,
                        }
                    ],
                },
                {
                    "catalogId": 999,
                    "catalogName": "Promotions",
                    "articles": [
                        {
                            "id": 102,
                            "code": "abc102",
                            "title": "Win 10 USDT",
                            "releaseDate": 1798113000000,
                        }
                    ],
                },
            ]
        },
    }
    transport = httpx.MockTransport(lambda req: httpx.Response(200, json=payload))
    src = SourceConfig(
        id="binance_announcements",
        name="Binance",
        adapter="binance_cms",
        url="https://www.binance.com/bapi/composite/v1/public/cms/article/list/query?type=1&pageNo=1&pageSize=20",
        category="crypto",
        language="en",
        tier=1,
        is_flash=True,
        params={"catalog_ids": [48, 49]},
    )
    items = fetch_binance_announcements(src, httpx.Client(transport=transport))
    assert len(items) == 1
    assert "FOOCOIN" in items[0].title
    assert items[0].url == "https://www.binance.com/en/support/announcement/abc101"
    assert items[0].id == url_hash(items[0].url)
    assert items[0].native_id == "101"
    assert items[0].published_at == datetime.fromtimestamp(1798113000, tz=timezone.utc)
    assert items[0].published_at.tzinfo == timezone.utc

    # When catalog_ids is omitted, default [48, 49, 161] is used
    src_default = src.model_copy(update={"params": {}})
    items_default = fetch_binance_announcements(
        src_default, httpx.Client(transport=transport)
    )
    assert len(items_default) == 2
    assert {item.native_id for item in items_default} == {"101", "103"}


def test_binance_cms_adapter_raises_on_api_error_code() -> None:
    transport = httpx.MockTransport(
        lambda req: httpx.Response(200, json={"code": "100001", "message": "rate limited"})
    )
    src = SourceConfig(
        id="binance_announcements",
        name="Binance",
        adapter="binance_cms",
        url="https://www.binance.com/bapi/composite/v1/public/cms/article/list/query",
        category="crypto",
        language="en",
        tier=1,
    )
    with pytest.raises(ValueError, match="100001"):
        fetch_binance_announcements(src, httpx.Client(transport=transport))


def test_finnhub_adapter_sends_category_and_token_header_and_maps_unix_seconds() -> None:
    captured: dict[str, object] = {}

    def handler(req: httpx.Request) -> httpx.Response:
        captured["url"] = str(req.url)
        captured["params"] = dict(req.url.params)
        captured["token"] = req.headers.get("x-finnhub-token")
        return httpx.Response(
            200,
            json=[
                {
                    "category": "general",
                    "datetime": 1798113000,
                    "headline": "NVDA Beats Revenue Estimates",
                    "id": 99001,
                    "summary": "<p>Data center revenue surges <b>40%</b>.</p>",
                    "url": "https://finnhub.io/news/nvda?utm_source=api",
                },
                {
                    "category": "general",
                    "datetime": None,
                    "headline": "No Timestamp News",
                    "id": 99002,
                    "summary": "Plain summary",
                    "url": "https://finnhub.io/news/notime",
                },
            ],
        )

    src = SourceConfig(
        id="finnhub_general",
        name="Finnhub Market News",
        adapter="finnhub",
        url="https://finnhub.io/api/v1/news",
        category="us_stock",
        language="en",
        tier=2,
        params={"category": "crypto"},
    )
    items = fetch_finnhub_news(
        src,
        httpx.Client(transport=httpx.MockTransport(handler)),
        api_key="fh-secret-key-123",
    )
    assert captured["token"] == "fh-secret-key-123"
    assert captured["params"] == {"category": "crypto"}
    assert len(items) == 2
    assert items[0].url == canonicalize_url("https://finnhub.io/news/nvda?utm_source=api")
    assert items[0].id == url_hash(items[0].url)
    assert items[0].native_id == "99001"
    assert items[0].summary == "Data center revenue surges 40%."
    assert items[0].published_at == datetime.fromtimestamp(1798113000, tz=timezone.utc)
    assert items[1].published_at is None


def test_fetch_all_sources_isolates_failures_retries_5xx_and_skips_optional_finnhub() -> None:
    calls = {"bad": 0}

    def handler(req: httpx.Request) -> httpx.Response:
        if "bad" in str(req.url):
            calls["bad"] += 1
            return httpx.Response(503, text="unavailable")
        return httpx.Response(
            200,
            text="<rss><channel><item><title>OK</title><link>https://ok.com/1</link><pubDate>Thu, 24 Dec 2026 11:55:00 GMT</pubDate></item></channel></rss>",
        )

    sources = [
        SourceConfig(
            id="bad",
            name="Bad",
            adapter="rss",
            url="https://bad.test/rss",
            category="macro",
            language="en",
            tier=1,
        ),
        SourceConfig(
            id="ok",
            name="OK",
            adapter="rss",
            url="https://ok.test/rss",
            category="crypto",
            language="en",
            tier=1,
        ),
        SourceConfig(
            id="fh",
            name="Finnhub",
            adapter="finnhub",
            url="https://finnhub.io/api/v1/news",
            category="us_stock",
            language="en",
            tier=2,
        ),
        SourceConfig(
            id="disabled_src",
            name="Disabled",
            adapter="rss",
            url="https://disabled.test/rss",
            category="macro",
            language="en",
            tier=2,
            enabled=False,
        ),
    ]
    res = fetch_all_sources(
        sources,
        Settings(),
        client_factory=lambda: httpx.Client(transport=httpx.MockTransport(handler)),
    )
    assert calls["bad"] == 2  # initial attempt + 1 retry
    assert "bad" in res.failed_sources
    assert res.succeeded_sources == ["ok"]
    assert set(res.skipped_sources) == {"fh", "disabled_src"}
    assert len(res.items) == 1
    assert res.items[0].title == "OK"


def test_fetch_all_sources_retries_timeout_and_transport_but_not_4xx() -> None:
    counts = {"timeout_ok": 0, "transport_fail": 0, "not_found": 0}

    def handler(req: httpx.Request) -> httpx.Response:
        url = str(req.url)
        if "timeout-ok" in url:
            counts["timeout_ok"] += 1
            if counts["timeout_ok"] == 1:
                raise httpx.ReadTimeout("timed out", request=req)
            return httpx.Response(
                200,
                text="<rss><channel><item><title>Recovered</title><link>https://t.test/1</link></item></channel></rss>",
            )
        if "transport-fail" in url:
            counts["transport_fail"] += 1
            raise httpx.ConnectError("connection refused", request=req)
        counts["not_found"] += 1
        return httpx.Response(404, text="not found")

    sources = [
        SourceConfig(
            id="timeout_ok",
            name="Timeout OK",
            adapter="rss",
            url="https://timeout-ok.test/rss",
            category="macro",
            language="en",
            tier=1,
        ),
        SourceConfig(
            id="transport_fail",
            name="Transport Fail",
            adapter="rss",
            url="https://transport-fail.test/rss",
            category="macro",
            language="en",
            tier=1,
        ),
        SourceConfig(
            id="not_found",
            name="Not Found",
            adapter="rss",
            url="https://not-found.test/rss",
            category="macro",
            language="en",
            tier=1,
        ),
    ]
    res = fetch_all_sources(
        sources,
        Settings(),
        client_factory=lambda: httpx.Client(transport=httpx.MockTransport(handler)),
    )
    assert counts["timeout_ok"] == 2
    assert counts["transport_fail"] == 2
    assert counts["not_found"] == 1  # HTTP 4xx is NOT retried
    assert res.succeeded_sources == ["timeout_ok"]
    assert set(res.failed_sources.keys()) == {"transport_fail", "not_found"}
    assert len(res.items) == 1 and res.items[0].title == "Recovered"


def test_fetch_all_sources_runs_finnhub_when_key_set_and_redacts_secrets() -> None:
    secret_key = "finnhub-super-secret-token-9876"

    def handler(req: httpx.Request) -> httpx.Response:
        if "fail-fh" in str(req.url):
            raise httpx.ConnectError(f"failed auth with {secret_key}", request=req)
        return httpx.Response(
            200,
            json=[
                {
                    "datetime": 1798113000,
                    "headline": "Apple Unveils New Chip",
                    "id": 55,
                    "summary": "Details inside.",
                    "url": "https://finnhub.io/news/aapl",
                }
            ],
        )

    sources = [
        SourceConfig(
            id="fh_ok",
            name="Finnhub OK",
            adapter="finnhub",
            url="https://finnhub.io/api/v1/news",
            category="us_stock",
            language="en",
            tier=2,
            params={"category": "general"},
        ),
        SourceConfig(
            id="fh_fail",
            name="Finnhub Fail",
            adapter="finnhub",
            url="https://fail-fh.test/api/v1/news",
            category="us_stock",
            language="en",
            tier=2,
        ),
    ]
    res = fetch_all_sources(
        sources,
        Settings(finnhub_api_key=secret_key),
        client_factory=lambda: httpx.Client(transport=httpx.MockTransport(handler)),
    )
    assert res.succeeded_sources == ["fh_ok"]
    assert "fh_fail" in res.failed_sources
    assert secret_key not in res.failed_sources["fh_fail"]
    assert "[REDACTED]" in res.failed_sources["fh_fail"]
    assert res.skipped_sources == []
    assert len(res.items) == 1


def test_fetch_all_sources_runs_concurrently_and_configures_timeout() -> None:
    barrier = threading.Barrier(2, timeout=2.0)

    def handler(req: httpx.Request) -> httpx.Response:
        # Both worker threads must enter concurrently or Barrier raises BrokenBarrierError
        barrier.wait()
        return httpx.Response(
            200,
            text=f"<rss><channel><item><title>{req.url.host}</title><link>https://{req.url.host}/1</link></item></channel></rss>",
        )

    sources = [
        SourceConfig(
            id="s1",
            name="S1",
            adapter="rss",
            url="https://s1.test/rss",
            category="macro",
            language="en",
            tier=1,
        ),
        SourceConfig(
            id="s2",
            name="S2",
            adapter="rss",
            url="https://s2.test/rss",
            category="crypto",
            language="en",
            tier=1,
        ),
    ]
    start = time.monotonic()
    res = fetch_all_sources(
        sources,
        Settings(fetch_timeout_seconds=7.5),
        client_factory=lambda: httpx.Client(transport=httpx.MockTransport(handler)),
    )
    assert time.monotonic() - start < 2.0
    assert res.succeeded_sources == ["s1", "s2"]
    assert [item.source_id for item in res.items] == ["s1", "s2"]

    with _build_default_client(Settings(fetch_timeout_seconds=7.5)) as default_client:
        assert default_client.timeout.read == 7.5
        assert default_client.follow_redirects is True
