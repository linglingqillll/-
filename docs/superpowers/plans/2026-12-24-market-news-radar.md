# Market News Radar Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a zero-server-cost, 24/7 Macro / Crypto / US-Stock real-time breaking news pipeline in Python (`D:\market-news-radar`) with 3-layer deduplication, DeepSeek batched scoring/translation + rule fallback, Feishu signed interactive cards, and a public-repo GitHub Actions workflow with orphan state persistence and 45-day keepalive.

**Architecture:** A modular `src/market_news_radar/` Python 3.11+ package executes a deterministic pipeline per run: concurrent source adapters (`RSS` / `Binance CMS` / optional `Finnhub`) → freshness gate (`<= 90m`) & 3-layer deduplication → rule noise blocklist → batched DeepSeek OpenAI-compatible JSON analysis (with deterministic S-tier fallback) → rate-limited Feishu Webhook interactive card delivery → atomic state & health-counter persistence to local JSON or GitHub orphan `state` branch.

**Tech Stack:** Python 3.11+, `httpx`, `feedparser`, `pyyaml`, `pydantic` v2, `pytest`, GitHub Actions (`ubuntu-latest`).

**Spec:** [market-news-radar-design.md](file:///C:/Users/llllrk/.gemini/antigravity/brain/3b9dd0a6-2668-4805-8c9b-19eb672ade7f/market-news-radar-design.md) (copied into `D:\market-news-radar\docs\superpowers\specs\2026-12-24-market-news-radar-design.md` in Task 1).

## Global Constraints

- **Project location & disk discipline:** Create the entire project, Git repo, and Python virtual environment under `D:\market-news-radar` (`D:\market-news-radar\.venv`). Install dependencies with `pip install --no-cache-dir` so Drive C is not consumed.
- **Python version floor:** Python 3.11+ (`requires-python = ">=3.11"`).
- **Zero leaked secrets:** Never commit `.env`, `data/`, or real credentials; mask `FEISHU_WEBHOOK_URL`, `FEISHU_WEBHOOK_SECRET`, `LLM_API_KEY`, and `FINNHUB_API_KEY` in all logs and exception text.
- **Pinned behavioral constants from spec:** `MAX_AGE_MINUTES = 90`, `COLD_START_MAX_PUSH = 3` (within last 60 minutes), `TITLE_SIMILARITY_THRESHOLD = 0.78` (24h window), `STATE_RETENTION_DAYS = 7`, `STATE_MAX_ENTRIES = 5000`, `FETCH_TIMEOUT_SECONDS = 10`, `SUMMARY_MAX_CHARS = 500`, `LLM_BATCH_SIZE = 15`, `LLM_MAX_BATCHES = 2`, `LLM_TIMEOUT_SECONDS = 30`, `LLM_TEMPERATURE = 0.1`, `LLM_BASE_URL = "https://api.deepseek.com"`, `LLM_MODEL = "deepseek-flash"`, `MIN_PUSH_GRADE = "A"`, `MAX_A_CARDS_PER_RUN = 5`, `CARD_SEND_INTERVAL_SECONDS = 0.5`, `ALERT_COOLDOWN_HOURS = 24`, `LLM_TRANSIENT_ALERT_STREAK = 6`, `TIER1_SOURCE_ALERT_STREAK = 36`, `MAJORITY_SOURCE_ALERT_STREAK = 3`, `MAIN_KEEPALIVE_DAYS = 45`.
- **Card copy & timezone:** All timestamps rendered on Feishu cards use Beijing Time (`UTC+8`), and every news/digest card includes the disclaimer `仅供参考，不构成投资建议`.
- **Delivery order:** Build and verify local fetching, live source connectivity, and `--dry-run` preview first; user configures DeepSeek, Feishu Webhook, and GitHub Secrets afterward.

## Review Focus

1. **HTTP 200 with non-zero Feishu JSON `code` (`19021` invalid sign / `11232` rate limit):** Feishu Webhook returns HTTP 200 on logical rejection; the client must inspect `code` / `StatusCode` and raise `FeishuDeliveryError` so rejected items are retried/unmarked rather than silently lost. *(Pinned in Task 5 & Task 6)*
2. **DeepSeek `json_object` empty/whitespace or markdown-fenced responses:** DeepSeek docs warn `json_object` mode can emit whitespace-only or malformed strings; the analyzer must strip fences, validate strictly, retry once, and fall back cleanly without crashing. *(Pinned in Task 4)*
3. **Malformed, timezone-naive, future, or missing `published_at` timestamps in real RSS feeds:** Naive `datetime` math raises `TypeError` and missing dates on non-flash feeds can leak stale articles; normalization and freshness checks must handle all four safely. *(Pinned in Task 2 & Task 3)*
4. **Secret leakage via `httpx` error strings in public GitHub Actions logs:** `httpx.HTTPError` embeds the full Feishu webhook URL token; `SecretRedactor` must scrub secrets from both log records and formatted error messages before printing. *(Pinned in Task 1 & Task 5)*
5. **Cold-start or corrupted/truncated `radar_state.json`:** First run or invalid JSON on the `state` branch must recover cleanly as a cold start, record all fetched items as seen, and cap pushes to at most 3 recent items (<= 60m) instead of crashing or flooding the group. *(Pinned in Task 2 & Task 6)*

## File Structure Map

- `pyproject.toml`, `.gitignore`, `.env.example` — packaging, D-drive editable install, env documentation.
- `config/sources.yaml` — declarative Macro / US Stocks / Crypto source catalog.
- `src/market_news_radar/models.py` — canonical Pydantic v2 data models (`RawNewsItem`, `AnalyzedNewsItem`, `SourceConfig`, `Settings`, `RadarState`, `FetchResult`, `RunSummary`).
- `src/market_news_radar/security.py` — `SecretRedactor` and `RedactingLogFilter`.
- `src/market_news_radar/config.py` — `.env` + environment loader (`load_settings`) and `sources.yaml` loader (`load_sources`).
- `src/market_news_radar/state.py` — URL canonicalization, title similarity, `RadarState` load/save/prune, 3-layer dedup queries, health counters.
- `src/market_news_radar/filters.py` — freshness gate, noise regex blocklist, deterministic S-tier fallback evaluator.
- `src/market_news_radar/fetchers/rss.py`, `binance.py`, `finnhub.py`, `__init__.py` — isolated source adapters + concurrent dispatcher with timeout & retry.
- `src/market_news_radar/analyzer.py` — DeepSeek OpenAI-compatible batched analyzer, JSON repair, 401/402 vs transient classification.
- `src/market_news_radar/feishu.py` — HMAC-SHA256 signing, 5 card builders (S/A/fallback/digest/ops-alert), rate-limited HTTP delivery with `code == 0` check.
- `src/market_news_radar/pipeline.py` — full orchestration: cold-start cap, S/A throttling + digest bundling, state-consistency commit semantics, 24h-cooldown ops alerts, exit-code tiers (`0` vs `1`).
- `src/market_news_radar/cli.py`, `__main__.py` — `run` (`--dry-run`, `--init-state`, `--state-file`), `check-sources`, `test-feishu`.
- `.github/workflows/news-radar.yml`, `README.md` — 10-min cron, `workflow_dispatch(dry_run)`, `if: always()` single-commit orphan `state` push, 45-day `main` keepalive, user onboarding guide.

---

### Task 1: Project Scaffold, Data Models, Config Loader, and Secret Redaction

**Files:**
- Create: `D:\market-news-radar\pyproject.toml`
- Create: `D:\market-news-radar\.gitignore`
- Create: `D:\market-news-radar\.env.example`
- Create: `D:\market-news-radar\config\sources.yaml`
- Create: `D:\market-news-radar\docs\superpowers\specs\2026-12-24-market-news-radar-design.md`
- Create: `D:\market-news-radar\docs\superpowers\plans\2026-12-24-market-news-radar.md`
- Create: `D:\market-news-radar\src\market_news_radar\__init__.py`
- Create: `D:\market-news-radar\src\market_news_radar\models.py`
- Create: `D:\market-news-radar\src\market_news_radar\security.py`
- Create: `D:\market-news-radar\src\market_news_radar\config.py`
- Test: `D:\market-news-radar\tests\test_models_config_security.py`

**Interfaces:**
- Consumes: none (foundation task)
- Produces:
  - `models.py`: `RawNewsItem`, `AnalyzedNewsItem`, `SourceConfig`, `Settings`, `SeenEntry`, `SourceHealth`, `LLMHealth`, `HealthState`, `RadarState`, `FetchResult`, `RunSummary`
  - `security.py`: `SecretRedactor(secrets: Iterable[str])` with `.redact(text: str) -> str`; `RedactingLogFilter(redactor: SecretRedactor)`
  - `config.py`: `load_settings(env: Mapping[str, str] | None = None, dotenv_path: Path | None = None) -> Settings`; `load_sources(path: Path) -> list[SourceConfig]`

- [ ] **Step 1: Initialize repository and D-drive virtualenv**

Initialize git repo at `D:\market-news-radar`, copy the approved spec & plan into `docs/superpowers/`, create `.gitignore` (excluding `.env`, `data/`, `.venv/`, `__pycache__/`, `.pytest_cache/`), create `pyproject.toml` (`requires-python = ">=3.11"`, dependencies `httpx>=0.27`, `feedparser>=6.0`, `pyyaml>=6.0`, `pydantic>=2.7`, dev dependency `pytest>=8.0`), create `.env.example`, create `D:\market-news-radar\.venv`, and install editable package with `D:\market-news-radar\.venv\Scripts\pip.exe install --no-cache-dir -e ".[dev]"`.

- [ ] **Step 2: Write the failing tests in `tests/test_models_config_security.py`**

```python
from pathlib import Path
from market_news_radar.config import load_settings, load_sources
from market_news_radar.security import SecretRedactor

def test_load_settings_defaults_match_spec():
    s = load_settings(env={})
    assert s.llm_base_url == "https://api.deepseek.com"
    assert s.llm_model == "deepseek-flash"
    assert s.min_push_grade == "A"
    assert s.max_age_minutes == 90
    assert s.cold_start_max_push == 3

def test_load_sources_parses_curated_catalog():
    sources = load_sources(Path("config/sources.yaml"))
    ids = {src.id for src in sources}
    assert {"fed_speeches", "cnbc_economy", "cnbc_top", "marketwatch_realtime", "blockbeats_flash", "binance_announcements", "coindesk", "the_block"}.issubset(ids)
    assert all(src.category in {"macro", "us_stock", "crypto"} for src in sources)
    assert all(src.tier in {1, 2} for src in sources)

def test_redact_secrets_masks_webhook_url_secret_and_api_key_in_tracebacks():
    webhook = "https://open.feishu.cn/open-apis/bot/v2/hook/abc123-secret-token"
    redactor = SecretRedactor([webhook, "my-sign-secret", "sk-deepseek-99999"])
    raw = f"httpx.ConnectTimeout: POST {webhook} failed with sign=my-sign-secret key=sk-deepseek-99999"
    cleaned = redactor.redact(raw)
    assert "abc123-secret-token" not in cleaned
    assert "my-sign-secret" not in cleaned
    assert "sk-deepseek-99999" not in cleaned
    assert "[REDACTED]" in cleaned
```

- [ ] **Step 3: Run test to verify it fails**

Run: `D:\market-news-radar\.venv\Scripts\pytest.exe tests/test_models_config_security.py -v`
Expected: FAIL with `ModuleNotFoundError` / `ImportError`.

- [ ] **Step 4: Implement `models.py`, `security.py`, `config.py`, and `config/sources.yaml`**

- `models.py`: Define Pydantic v2 models:
  - `SourceConfig(id: str, name: str, adapter: Literal["rss", "binance_cms", "finnhub"], url: str, category: Literal["macro", "us_stock", "crypto"], language: Literal["zh", "en"], tier: Literal[1, 2], is_flash: bool = False, enabled: bool = True, params: dict[str, Any] = Field(default_factory=dict))`
  - `RawNewsItem(id: str, native_id: str, source_id: str, source_name: str, source_tier: Literal[1, 2], category_hint: Literal["macro", "us_stock", "crypto"], title: str, summary: str, url: str, published_at: datetime | None, language: Literal["zh", "en"], is_flash: bool = False)`
  - `AnalyzedNewsItem(raw_id: str, should_push: bool, grade: Literal["S", "A", "B", "C"], categories: list[Literal["宏观", "币圈", "美股"]], title_zh: str, summary_zh: str, affected_assets: list[str], sentiment: Literal["偏利多", "偏利空", "中性观望"], logic_zh: str, event_key: str, source_name: str, corroborating_sources: list[str] = Field(default_factory=list), url: str, published_at: datetime)`
  - `Settings` with env fields (`llm_api_key`, `llm_base_url="https://api.deepseek.com"`, `llm_model="deepseek-flash"`, `feishu_webhook_url`, `feishu_webhook_secret`, `finnhub_api_key`, `min_push_grade="A"`, `max_age_minutes=90`, `cold_start_max_push=3`, `fetch_timeout_seconds=10.0`, `llm_timeout_seconds=30.0`, `max_a_cards_per_run=5`, `card_send_interval_seconds=0.5`, `state_retention_days=7`, `state_max_entries=5000`).
  - `SeenEntry(url_hash: str, native_key: str, norm_title: str, event_key: str | None, seen_at: datetime)`, `SourceHealth(consecutive_failures: int = 0, last_error: str | None = None, last_alert_at: datetime | None = None)`, `LLMHealth(consecutive_failures: int = 0, last_error_code: int | None = None, last_error: str | None = None, last_alert_at: datetime | None = None)`, `HealthState(sources: dict[str, SourceHealth] = Field(default_factory=dict), llm: LLMHealth = Field(default_factory=LLMHealth), majority_failure_streak: int = 0, majority_last_alert_at: datetime | None = None)`, `RadarState(version: int = 1, seen: list[SeenEntry] = Field(default_factory=list), health: HealthState = Field(default_factory=HealthState))`, `FetchResult`, `RunSummary`.
- `security.py`: Implement `SecretRedactor` (also extracts and redacts webhook path token after `/hook/` if a full Feishu URL is passed, ignores empty/short `< 4` char strings) and `RedactingLogFilter`.
- `config.py`: Implement simple `.env` parser (no extra dependency needed) merged with `os.environ` (explicit env overrides `.env`) and `load_sources(path: Path) -> list[SourceConfig]`.
- `config/sources.yaml`: Populate the 10 curated Tier-1/Tier-2 feeds from Spec Section 3 plus optional `finnhub_news` (`adapter: finnhub`, `enabled: true`, auto-skipped by fetcher when key empty).

- [ ] **Step 5: Run test to verify it passes**

Run: `D:\market-news-radar\.venv\Scripts\pytest.exe tests/test_models_config_security.py -v`
Expected: PASS (3 passed).

- [ ] **Step 6: Commit**

```bash
git add pyproject.toml .gitignore .env.example config/sources.yaml docs/ src/ tests/test_models_config_security.py
git commit -m "feat: scaffold project, core models, config loader, and secret redactor"
```

---

### Task 2: State Persistence, Three-Layer Deduplication, Freshness Gate, and Rule Filters

**Files:**
- Create: `D:\market-news-radar\src\market_news_radar\state.py`
- Create: `D:\market-news-radar\src\market_news_radar\filters.py`
- Test: `D:\market-news-radar\tests\test_state_and_filters.py`

**Interfaces:**
- Consumes: `RawNewsItem`, `AnalyzedNewsItem`, `RadarState`, `SeenEntry` from `models.py`
- Produces:
  - `state.py`: `canonicalize_url(url: str) -> str`; `url_hash(url: str) -> str`; `normalize_title(title: str) -> str`; `title_similarity(a: str, b: str) -> float`; `load_state(path: Path) -> tuple[RadarState, bool]`; `save_state(state: RadarState, path: Path, now: datetime | None = None) -> None`; `prune_state(state: RadarState, now: datetime, max_age_days: int = 7, max_entries: int = 5000) -> None`; `is_duplicate(item: RawNewsItem, state: RadarState, now: datetime, title_threshold: float = 0.78) -> bool`; `is_event_seen(event_key: str, state: RadarState, now: datetime) -> bool`; `mark_seen(state: RadarState, item: RawNewsItem, now: datetime, event_key: str | None = None) -> None`
  - `filters.py`: `filter_fresh(items: Sequence[RawNewsItem], now: datetime, max_age_minutes: int = 90) -> list[RawNewsItem]`; `is_noise_item(item: RawNewsItem) -> bool`; `fallback_evaluate(items: Sequence[RawNewsItem]) -> list[AnalyzedNewsItem]`

- [ ] **Step 1: Write the failing tests in `tests/test_state_and_filters.py`**

```python
from datetime import datetime, timedelta, timezone
from pathlib import Path
from market_news_radar.filters import fallback_evaluate, filter_fresh, is_noise_item
from market_news_radar.models import RawNewsItem
from market_news_radar.state import canonicalize_url, is_duplicate, is_event_seen, load_state, mark_seen, prune_state, save_state

def test_canonicalize_url_strips_utm_and_fragment():
    u = "https://www.cnbc.com/2026/12/24/fed.html?utm_source=rss&ref=1&utm_medium=feed#top"
    assert canonicalize_url(u) == "https://www.cnbc.com/2026/12/24/fed.html?ref=1"

def test_load_state_recovers_from_missing_or_corrupt_json(tmp_path: Path):
    missing = tmp_path / "missing.json"
    state, cold = load_state(missing)
    assert cold is True and state.seen == []
    corrupt = tmp_path / "corrupt.json"
    corrupt.write_text("{broken json", encoding="utf-8")
    state2, cold2 = load_state(corrupt)
    assert cold2 is True and state2.seen == []

def test_three_layer_dedup_and_7day_5000_prune(tmp_path: Path):
    now = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc)
    state, _ = load_state(tmp_path / "s.json")
    item1 = RawNewsItem(id="1", native_id="n1", source_id="cnbc", source_name="CNBC", source_tier=1, category_hint="macro", title="Federal Reserve holds interest rates steady at December meeting", summary="...", url="https://cnbc.com/a?utm_source=x", published_at=now - timedelta(minutes=5), language="en")
    mark_seen(state, item1, now=now, event_key="fomc-rate-hold-2026-12")
    same_url = item1.model_copy(update={"id": "2", "native_id": "n2", "url": "https://cnbc.com/a"})
    near_title = item1.model_copy(update={"id": "3", "native_id": "n3", "source_id": "mw", "url": "https://mw.com/b", "title": "Federal Reserve holds interest rates steady at December FOMC meeting"})
    assert is_duplicate(same_url, state, now) is True
    assert is_duplicate(near_title, state, now) is True
    assert is_event_seen("fomc-rate-hold-2026-12", state, now) is True
    prune_state(state, now=now + timedelta(days=8), max_age_days=7, max_entries=5000)
    assert state.seen == []

def test_freshness_gate_handles_naive_missing_and_future_timestamps():
    now = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc)
    base = dict(native_id="x", source_id="s", source_name="S", source_tier=1, category_hint="crypto", title="T", summary="", url="https://x.com/1", language="en")
    fresh_naive = RawNewsItem(id="1", published_at=datetime(2026, 12, 24, 11, 30), **base)
    stale = RawNewsItem(id="2", published_at=now - timedelta(minutes=120), **base)
    missing_non_flash = RawNewsItem(id="3", published_at=None, is_flash=False, **base)
    missing_flash = RawNewsItem(id="4", published_at=None, is_flash=True, **base)
    slight_future = RawNewsItem(id="5", published_at=now + timedelta(minutes=3), **base)
    kept = {i.id for i in filter_fresh([fresh_naive, stale, missing_non_flash, missing_flash, slight_future], now=now, max_age_minutes=90)}
    assert kept == {"1", "4", "5"}

def test_noise_blocklist_and_stier_fallback():
    now = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc)
    base = dict(native_id="x", source_id="ct", source_name="CT", source_tier=2, category_hint="crypto", summary="", url="https://x.com/1", published_at=now, language="en")
    noise = RawNewsItem(id="1", title="Sponsored: Top 5 Altcoins to Buy This Week Price Prediction", **base)
    catalyst = RawNewsItem(id="2", title="Binance Will List XYZ Token on Spot Market", **base)
    fluff = RawNewsItem(id="3", title="Local developer hosts small meetup in Austin", **base)
    assert is_noise_item(noise) is True
    assert is_noise_item(catalyst) is False
    out = fallback_evaluate([catalyst, fluff])
    assert len(out) == 1 and out[0].raw_id == "2" and out[0].grade == "S"
```

- [ ] **Step 2: Run test to verify it fails**

Run: `D:\market-news-radar\.venv\Scripts\pytest.exe tests/test_state_and_filters.py -v`
Expected: FAIL with `ModuleNotFoundError`.

- [ ] **Step 3: Implement `state.py` and `filters.py`**

- `state.py`:
  - `canonicalize_url`: strip `utm_*`, `fbclid`, `gclid`, fragment, normalize host lowercase and trailing slash.
  - `title_similarity`: combine token Jaccard and `difflib.SequenceMatcher` ratio (handles both English words and Chinese characters cleanly) after punctuation/whitespace normalization.
  - `is_duplicate`: checks exact `url_hash`, exact `f"{item.source_id}:{item.native_id}"`, and `title_similarity >= title_threshold` against entries within the last 24 hours.
  - `load_state`: returns `(RadarState(), True)` if file missing, empty, or invalid JSON/schema (logging warning, never raising). `save_state`: prunes then writes atomically via temp file + replace.
- `filters.py`:
  - `filter_fresh`: treats naive datetimes as UTC, allows up to +15m clock skew for future timestamps, drops items older than `max_age_minutes`, drops `published_at is None` unless `item.is_flash` is True (setting effective time at render time to `now`).
  - `is_noise_item`: case-insensitive regex matching `sponsored`, `press release`, `price prediction`, `price analysis`, `weekly recap`, `top \d+ (altcoins|coins|stocks) to buy`, `podcast`, `webinar`, `advertorial`.
  - `fallback_evaluate(items: Sequence[RawNewsItem], now: datetime | None = None)`: deterministic high-confidence S-tier keyword patterns across Macro (`FOMC`, `Federal Reserve`, `Powell`, `CPI`, `PCE`, `nonfarm payroll`, `interest rate`, `tariff`, `美联储`, `降息`, `加息`, `非农`), Crypto (`SEC approves/rejects`, `spot ETF`, `Binance will list/delist`, `hack`, `exploit`, `depeg`, `上币`, `下架`, `被盗`, `脱锚`), and US Stocks (`earnings beat/miss`, `guidance`, `NVDA/AAPL/MSFT/TSLA/META/AMZN/GOOGL`, `antitrust`, `export control`). Marks matching items `grade="S"`, `should_push=True`, `sentiment="中性观望"`, `logic_zh="规则兜底：命中 S 级突发关键词（未经过 AI 深度分析）"`, defaulting `published_at` to `now or datetime.now(timezone.utc)` when `raw.published_at is None`.

- [ ] **Step 4: Run test to verify it passes**

Run: `D:\market-news-radar\.venv\Scripts\pytest.exe tests/test_state_and_filters.py -v`
Expected: PASS (5 passed).

- [ ] **Step 5: Commit**

```bash
git add src/market_news_radar/state.py src/market_news_radar/filters.py tests/test_state_and_filters.py
git commit -m "feat: add state persistence, 3-layer dedup, freshness gate, and fallback rules"
```

---

### Task 3: Multi-Source Fetchers (RSS, Binance CMS JSON, Optional Finnhub) & Concurrent Isolation

**Files:**
- Create: `D:\market-news-radar\src\market_news_radar\fetchers\__init__.py`
- Create: `D:\market-news-radar\src\market_news_radar\fetchers\rss.py`
- Create: `D:\market-news-radar\src\market_news_radar\fetchers\binance.py`
- Create: `D:\market-news-radar\src\market_news_radar\fetchers\finnhub.py`
- Test: `D:\market-news-radar\tests\test_fetchers.py`

**Interfaces:**
- Consumes: `SourceConfig`, `RawNewsItem`, `Settings`, `FetchResult` from `models.py`; `canonicalize_url`, `url_hash` from `state.py`
- Produces:
  - `fetchers/rss.py`: `fetch_rss_source(source: SourceConfig, client: httpx.Client) -> list[RawNewsItem]`
  - `fetchers/binance.py`: `fetch_binance_announcements(source: SourceConfig, client: httpx.Client) -> list[RawNewsItem]`
  - `fetchers/finnhub.py`: `fetch_finnhub_news(source: SourceConfig, client: httpx.Client, api_key: str) -> list[RawNewsItem]`
  - `fetchers/__init__.py`: `fetch_all_sources(sources: Sequence[SourceConfig], settings: Settings, client_factory: Callable[[], httpx.Client] | None = None) -> FetchResult`

- [ ] **Step 1: Write the failing tests in `tests/test_fetchers.py`**

```python
import httpx
from market_news_radar.fetchers import fetch_all_sources
from market_news_radar.fetchers.binance import fetch_binance_announcements
from market_news_radar.fetchers.rss import fetch_rss_source
from market_news_radar.models import Settings, SourceConfig

def test_rss_adapter_normalizes_mixed_and_missing_dates_and_strips_html():
    xml = """<?xml version="1.0"?><rss version="2.0"><channel>
      <item><title>Fed Holds Rates</title><link>https://cnbc.com/1?utm_source=rss</link><guid>g1</guid><pubDate>Thu, 24 Dec 2026 11:50:00 GMT</pubDate><description><![CDATA[<p>Core <b>CPI</b> cooled.</p>]]></description></item>
      <item><title>No Date Entry</title><link>https://cnbc.com/2</link><guid>g2</guid><description>Plain text</description></item>
    </channel></rss>"""
    transport = httpx.MockTransport(lambda req: httpx.Response(200, text=xml))
    src = SourceConfig(id="cnbc", name="CNBC", adapter="rss", url="https://cnbc.com/rss", category="macro", language="en", tier=1)
    items = fetch_rss_source(src, httpx.Client(transport=transport))
    assert len(items) == 2
    assert items[0].url == "https://cnbc.com/1"
    assert items[0].summary == "Core CPI cooled."
    assert items[0].published_at is not None and items[0].published_at.tzinfo is not None
    assert items[1].published_at is None

def test_binance_cms_adapter_filters_listing_delisting_catalogs():
    payload = {"code": "000000", "data": {"catalogs": [
        {"catalogId": 48, "catalogName": "New Cryptocurrency Listing", "articles": [{"id": 101, "code": "abc101", "title": "Binance Will List FOOCOIN", "releaseDate": 1798113000000}]},
        {"catalogId": 999, "catalogName": "Promotions", "articles": [{"id": 102, "code": "abc102", "title": "Win 10 USDT", "releaseDate": 1798113000000}]},
    ]}}
    transport = httpx.MockTransport(lambda req: httpx.Response(200, json=payload))
    src = SourceConfig(id="binance_announcements", name="Binance", adapter="binance_cms", url="https://www.binance.com/bapi/composite/v1/public/cms/article/list/query?type=1&pageNo=1&pageSize=20", category="crypto", language="en", tier=1, is_flash=True, params={"catalog_ids": [48, 49, 161]})
    items = fetch_binance_announcements(src, httpx.Client(transport=transport))
    assert len(items) == 1
    assert "FOOCOIN" in items[0].title
    assert items[0].url.endswith("/abc101")

def test_fetch_all_sources_isolates_failures_retries_5xx_and_skips_optional_finnhub():
    calls = {"bad": 0}
    def handler(req: httpx.Request) -> httpx.Response:
        if "bad" in str(req.url):
            calls["bad"] += 1
            return httpx.Response(503, text="unavailable")
        return httpx.Response(200, text="<rss><channel><item><title>OK</title><link>https://ok.com/1</link><pubDate>Thu, 24 Dec 2026 11:55:00 GMT</pubDate></item></channel></rss>")
    sources = [
        SourceConfig(id="bad", name="Bad", adapter="rss", url="https://bad.test/rss", category="macro", language="en", tier=1),
        SourceConfig(id="ok", name="OK", adapter="rss", url="https://ok.test/rss", category="crypto", language="en", tier=1),
        SourceConfig(id="fh", name="Finnhub", adapter="finnhub", url="https://finnhub.io/api/v1/news", category="us_stock", language="en", tier=2),
    ]
    res = fetch_all_sources(sources, Settings(), client_factory=lambda: httpx.Client(transport=httpx.MockTransport(handler)))
    assert calls["bad"] == 2  # initial attempt + 1 retry
    assert "bad" in res.failed_sources and "ok" in res.succeeded_sources
    assert "fh" in res.skipped_sources
    assert len(res.items) == 1
```

- [ ] **Step 2: Run test to verify it fails**

Run: `D:\market-news-radar\.venv\Scripts\pytest.exe tests/test_fetchers.py -v`
Expected: FAIL with `ModuleNotFoundError`.

- [ ] **Step 3: Implement `fetchers/rss.py`, `fetchers/binance.py`, `fetchers/finnhub.py`, and `fetchers/__init__.py`**

- `rss.py`: Fetch XML via `httpx.Client` (browser-like User-Agent header, `follow_redirects=True`), parse with `feedparser.parse(resp.text)`, strip HTML tags & unescape entities, truncate summary to 500 chars, parse `published_parsed` / `updated_parsed` / ISO-8601 into UTC-aware `datetime` (or `None` if missing/unparseable).
- `binance.py`: Parse `data.catalogs`, keep only configured `catalog_ids` (default `[48, 49, 161]`), construct official URL `https://www.binance.com/en/support/announcement/{code}`, convert millisecond `releaseDate` to UTC `datetime`.
- `finnhub.py`: Query `category` param (`general` / `crypto`) with `X-Finnhub-Token`, map UNIX second `datetime` to UTC `datetime`.
- `__init__.py`: Run enabled sources concurrently via `ThreadPoolExecutor(max_workers=8)`; skip `finnhub` if `settings.finnhub_api_key` is blank (recording in `skipped_sources`); retry once on timeout or HTTP 5xx; catch per-source exceptions into `failed_sources: dict[str, str]` without aborting other sources.

- [ ] **Step 4: Run test to verify it passes**

Run: `D:\market-news-radar\.venv\Scripts\pytest.exe tests/test_fetchers.py -v`
Expected: PASS (3 passed).

- [ ] **Step 5: Commit**

```bash
git add src/market_news_radar/fetchers/ tests/test_fetchers.py
git commit -m "feat: add concurrent RSS, Binance CMS, and optional Finnhub fetchers"
```

---

### Task 4: DeepSeek Batched Analyzer, Event Clustering, JSON Repair, and Error Classification

**Files:**
- Create: `D:\market-news-radar\src\market_news_radar\analyzer.py`
- Test: `D:\market-news-radar\tests\test_analyzer.py`

**Interfaces:**
- Consumes: `RawNewsItem`, `AnalyzedNewsItem`, `Settings` from `models.py`; `fallback_evaluate` from `filters.py`
- Produces:
  - `analyzer.py`: `LLMErrorKind` (`PERMANENT_AUTH_OR_QUOTA`, `TRANSIENT`); `LLMCallError(Exception)` with `.kind`, `.status_code`; `AnalysisOutcome(analyzed: list[AnalyzedNewsItem], dropped_item_ids: list[str], used_fallback: bool, llm_error: LLMCallError | None)`; `DeepSeekAnalyzer(settings: Settings, client: httpx.Client | None = None)` with `.analyze_candidates(items: Sequence[RawNewsItem], recent_event_keys: Sequence[str] = ()) -> AnalysisOutcome`

- [ ] **Step 1: Write the failing tests in `tests/test_analyzer.py`**

```python
import json
from datetime import datetime, timezone
import httpx
from market_news_radar.analyzer import DeepSeekAnalyzer, LLMErrorKind
from market_news_radar.models import RawNewsItem, Settings

def _raw(idx: str, title: str, source: str = "CNBC") -> RawNewsItem:
    return RawNewsItem(id=idx, native_id=idx, source_id=source.lower(), source_name=source, source_tier=1, category_hint="macro", title=title, summary=title, url=f"https://example.com/{idx}", published_at=datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc), language="en")

def test_analyzer_batches_15_max_30_and_parses_structured_json():
    body = {"choices": [{"message": {"content": json.dumps({"results": [
        {"index": 0, "should_push": True, "grade": "S", "categories": ["宏观", "币圈"], "title_zh": "美联储暗示推迟降息", "summary_zh": "鲍威尔称通胀黏性仍高。", "affected_assets": ["BTC", "QQQ"], "sentiment": "偏利空", "logic_zh": "流动性预期收紧压制风险资产。", "event_key": "fed-delay-cut-2026-12", "corroborating_sources": ["BlockBeats"]},
        {"index": 1, "should_push": False, "grade": "C", "categories": ["币圈"], "title_zh": "重复快讯", "summary_zh": "", "affected_assets": ["BTC"], "sentiment": "中性观望", "logic_zh": "", "event_key": "fed-delay-cut-2026-12", "duplicate_of_index": 0}
    ]})}}]}
    transport = httpx.MockTransport(lambda req: httpx.Response(200, json=body))
    analyzer = DeepSeekAnalyzer(Settings(llm_api_key="sk-test"), client=httpx.Client(transport=transport))
    out = analyzer.analyze_candidates([_raw("0", "Fed hints delay"), _raw("1", "Duplicate fed news", "BlockBeats")])
    assert out.used_fallback is False and out.llm_error is None
    assert len(out.analyzed) == 1 and out.analyzed[0].grade == "S"
    assert out.analyzed[0].corroborating_sources == ["BlockBeats"]
    assert "1" in out.dropped_item_ids

def test_analyzer_handles_whitespace_empty_and_fenced_json():
    calls = {"n": 0}
    def handler(req: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] == 1:
            return httpx.Response(200, json={"choices": [{"message": {"content": "    "}}]})
        fenced = '```json\n{"results":[{"index":0,"should_push":true,"grade":"A","categories":["美股"],"title_zh":"英伟达上调营收指引","summary_zh":"Q4指引超市场预期。","affected_assets":["NVDA"],"sentiment":"偏利多","logic_zh":"AI芯片需求强劲支撑科技股估值。","event_key":"nvda-guidance-2026-12"}]}\n```'
        return httpx.Response(200, json={"choices": [{"message": {"content": fenced}}]})
    analyzer = DeepSeekAnalyzer(Settings(llm_api_key="sk-test"), client=httpx.Client(transport=httpx.MockTransport(handler)))
    out = analyzer.analyze_candidates([_raw("0", "Nvidia raises Q4 revenue guidance")])
    assert calls["n"] == 2
    assert len(out.analyzed) == 1 and out.analyzed[0].grade == "A"

def test_analyzer_classifies_402_permanent_error_and_triggers_stier_fallback():
    transport = httpx.MockTransport(lambda req: httpx.Response(402, json={"error": {"message": "Insufficient Balance"}}))
    analyzer = DeepSeekAnalyzer(Settings(llm_api_key="sk-test"), client=httpx.Client(transport=transport))
    out = analyzer.analyze_candidates([_raw("0", "Binance Will List MEGA Token"), _raw("1", "Minor corporate update")])
    assert out.used_fallback is True
    assert out.llm_error is not None and out.llm_error.kind == LLMErrorKind.PERMANENT_AUTH_OR_QUOTA
    assert [a.raw_id for a in out.analyzed] == ["0"]
    assert "1" not in out.dropped_item_ids  # unmarked so next run retries when LLM recovers
```

- [ ] **Step 2: Run test to verify it fails**

Run: `D:\market-news-radar\.venv\Scripts\pytest.exe tests/test_analyzer.py -v`
Expected: FAIL with `ModuleNotFoundError`.

- [ ] **Step 3: Implement `analyzer.py`**

- Sort candidates by `(source_tier, -(published_at timestamp))`, cap at `LLM_BATCH_SIZE * LLM_MAX_BATCHES` (`30`), chunk into batches of `15`.
- POST `{llm_base_url.rstrip("/")}/chat/completions` with `model=settings.llm_model`, `temperature=0.1`, `response_format={"type": "json_object"}`, `max_tokens=3000`, `timeout=30.0`, Bearer auth. System prompt explicitly contains `"json"`, the exact S/A/B/C rubric from Spec Section 4.4, trader-focused Chinese translation rules, cross-source clustering (`duplicate_of_index`, `corroborating_sources`), and `recent_event_keys` context so follow-up reprints are marked `C`.
- Error handling:
  - HTTP `401` / `402` → immediate `LLMCallError(PERMANENT_AUTH_OR_QUOTA)` (no retry) → invoke `fallback_evaluate` on remaining items and return `used_fallback=True`.
  - Timeout / HTTP `429` / `5xx` / whitespace-only or unparseable JSON → retry once; if retry also fails, classify `TRANSIENT` and fall back cleanly.
  - Strip ` ```json ... ``` ` fences before `json.loads`; clamp `title_zh` (38 chars), `summary_zh` (140 chars), `logic_zh` (60 chars), `affected_assets` (max 4); default `published_at` to `datetime.now(timezone.utc)` if source `RawNewsItem.published_at` was `None`.
  - If `settings.llm_api_key` is empty → directly run `fallback_evaluate` with `used_fallback=True, llm_error=None`.

- [ ] **Step 4: Run test to verify it passes**

Run: `D:\market-news-radar\.venv\Scripts\pytest.exe tests/test_analyzer.py -v`
Expected: PASS (3 passed).

- [ ] **Step 5: Commit**

```bash
git add src/market_news_radar/analyzer.py tests/test_analyzer.py
git commit -m "feat: add DeepSeek batched analyzer with JSON repair and fallback classification"
```

---

### Task 5: Feishu Interactive Card Builder, HMAC-SHA256 Signing, and Resilient Webhook Client

**Files:**
- Create: `D:\market-news-radar\src\market_news_radar\feishu.py`
- Test: `D:\market-news-radar\tests\test_feishu.py`

**Interfaces:**
- Consumes: `AnalyzedNewsItem` from `models.py`; `SecretRedactor` from `security.py`
- Produces:
  - `feishu.py`: `FeishuDeliveryError(Exception)` with `.code: int | None`, `.retryable: bool`; `generate_sign(secret: str, timestamp: int) -> str`; `build_news_card(item: AnalyzedNewsItem, is_fallback: bool = False) -> dict[str, Any]`; `build_digest_card(items: Sequence[AnalyzedNewsItem]) -> dict[str, Any]`; `build_ops_alert_card(title: str, lines: Sequence[str], now: datetime) -> dict[str, Any]`; `FeishuClient(webhook_url: str, secret: str = "", redactor: SecretRedactor | None = None, http_client: httpx.Client | None = None, sleep_fn: Callable[[float], None] = time.sleep)` with `.send_card(card: dict[str, Any], now_ts: int | None = None) -> None`

- [ ] **Step 1: Write the failing tests in `tests/test_feishu.py`**

```python
import base64, hashlib, hmac, json
from datetime import datetime, timezone
import httpx, pytest
from market_news_radar.feishu import FeishuClient, FeishuDeliveryError, build_digest_card, build_news_card, build_ops_alert_card, generate_sign
from market_news_radar.models import AnalyzedNewsItem
from market_news_radar.security import SecretRedactor

def _item(grade="S") -> AnalyzedNewsItem:
    return AnalyzedNewsItem(raw_id="1", should_push=True, grade=grade, categories=["宏观", "币圈"], title_zh="美联储推迟降息", summary_zh="• 鲍威尔称通胀黏性仍高", affected_assets=["BTC", "QQQ"], sentiment="偏利空", logic_zh="流动性预期收紧", event_key="fed-delay", source_name="CNBC", corroborating_sources=["BlockBeats"], url="https://cnbc.com/1", published_at=datetime(2026, 12, 24, 13, 5, tzinfo=timezone.utc))

def test_generate_sign_matches_feishu_hmac_sha256_spec():
    ts, secret = 1700000000, "test-secret"
    expected = base64.b64encode(hmac.new(f"{ts}\n{secret}".encode("utf-8"), digestmod=hashlib.sha256).digest()).decode("utf-8")
    assert generate_sign(secret, ts) == expected

def test_card_builders_templates_beijing_time_and_disclaimer():
    s_card = build_news_card(_item("S"))
    a_card = build_news_card(_item("A"))
    fb_card = build_news_card(_item("S"), is_fallback=True)
    dg_card = build_digest_card([_item("A"), _item("A")])
    op_card = build_ops_alert_card("DeepSeek 余额不足", ["HTTP 402"], datetime(2026, 12, 24, 13, 5, tzinfo=timezone.utc))
    assert s_card["header"]["template"] == "red"
    assert a_card["header"]["template"] == "orange"
    assert fb_card["header"]["template"] == "blue"
    assert dg_card["header"]["template"] == "turquoise"
    assert op_card["header"]["template"] == "grey"
    s_blob = json.dumps(s_card, ensure_ascii=False)
    assert "21:05" in s_blob and "仅供参考，不构成投资建议" in s_blob and "BlockBeats" in s_blob

def test_send_card_raises_on_http_200_nonzero_feishu_code_and_retries_11232():
    calls = {"n": 0}
    def handler(req: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] == 1:
            return httpx.Response(200, json={"code": 11232, "msg": "rate limit"})
        return httpx.Response(200, json={"code": 0, "msg": "success"})
    client = FeishuClient("https://open.feishu.cn/open-apis/bot/v2/hook/secret123", secret="sec", http_client=httpx.Client(transport=httpx.MockTransport(handler)), sleep_fn=lambda _: None)
    client.send_card(build_news_card(_item()), now_ts=1700000000)
    assert calls["n"] == 2

    bad_transport = httpx.MockTransport(lambda req: httpx.Response(200, json={"code": 19021, "msg": "sign match fail"}))
    bad_client = FeishuClient("https://open.feishu.cn/open-apis/bot/v2/hook/secret123", secret="sec", redactor=SecretRedactor(["https://open.feishu.cn/open-apis/bot/v2/hook/secret123", "sec"]), http_client=httpx.Client(transport=bad_transport), sleep_fn=lambda _: None)
    with pytest.raises(FeishuDeliveryError) as exc:
        bad_client.send_card(build_news_card(_item()), now_ts=1700000000)
    assert exc.value.code == 19021 and "secret123" not in str(exc.value)
```

- [ ] **Step 2: Run test to verify it fails**

Run: `D:\market-news-radar\.venv\Scripts\pytest.exe tests/test_feishu.py -v`
Expected: FAIL with `ModuleNotFoundError`.

- [ ] **Step 3: Implement `feishu.py`**

- `generate_sign(secret, timestamp)`: HMAC-SHA256 with key `f"{timestamp}\n{secret}".encode("utf-8")` on empty bytes, Base64 encoded.
- Card builders (`msg_type="interactive"`, `config={"wide_screen_mode": True}`):
  - `build_news_card`: color `red` (S) / `orange` (A) / `blue` (fallback); header title `🔴 [S级突发 · 宏观/币圈] ...` / `🟠 [A级催化 · ...]` / `🔵 [规则兜底 · 突发] ...`; markdown body with `🎯 影响标的`, `🧭 方向参考`, `📌 核心事实`, divider, footer with source (+ corroborating sources if present), `北京时间 HH:MM`, disclaimer `仅供参考，不构成投资建议`, and `[查看原文]` link button.
  - `build_digest_card`: `turquoise` header `📋 [本轮 A 级汇总 · N 条]`, compact numbered bullet list with clickable titles, assets, sentiment, and disclaimer footer.
  - `build_ops_alert_card`: `grey` header `⚠️ [系统运维提醒] {title}`, bullet lines + Beijing timestamp.
- `FeishuClient.send_card`: attach `timestamp` (string seconds) and `sign` only when `secret` is non-empty; check HTTP status and JSON `code`/`StatusCode` (both `0` mean success); retry up to 2 times with exponential backoff on HTTP `429`/`5xx`, timeouts, or Feishu code `11232`; always pass exception text through `SecretRedactor`.

- [ ] **Step 4: Run test to verify it passes**

Run: `D:\market-news-radar\.venv\Scripts\pytest.exe tests/test_feishu.py -v`
Expected: PASS (3 passed).

- [ ] **Step 5: Commit**

```bash
git add src/market_news_radar/feishu.py tests/test_feishu.py
git commit -m "feat: add Feishu interactive card builders, HMAC signing, and webhook client"
```

---

### Task 6: End-to-End Pipeline Orchestrator, Ops Alerting, Exit-Code Tiers, and CLI

**Files:**
- Create: `D:\market-news-radar\src\market_news_radar\pipeline.py`
- Create: `D:\market-news-radar\src\market_news_radar\cli.py`
- Create: `D:\market-news-radar\src\market_news_radar\__main__.py`
- Test: `D:\market-news-radar\tests\test_pipeline_and_cli.py`

**Interfaces:**
- Consumes: `models.py`, `security.py`, `config.py`, `state.py`, `filters.py`, `fetchers/__init__.py`, `analyzer.py`, `feishu.py`
- Produces:
  - `pipeline.py`: `run_pipeline(settings: Settings, sources: Sequence[SourceConfig], state_path: Path, *, dry_run: bool = False, init_state: bool = False, now: datetime | None = None, fetch_fn: ... = None, analyzer: ... = None, feishu: ... = None) -> RunSummary`
  - `cli.py`: `main(argv: Sequence[str] | None = None) -> int` supporting `run` (`--dry-run`, `--init-state`, `--state-file`, `--sources`), `check-sources`, `test-feishu`

- [ ] **Step 1: Write the failing tests in `tests/test_pipeline_and_cli.py`**

```python
from datetime import datetime, timedelta, timezone
from pathlib import Path
from market_news_radar.analyzer import AnalysisOutcome, LLMCallError, LLMErrorKind
from market_news_radar.feishu import FeishuDeliveryError
from market_news_radar.models import AnalyzedNewsItem, FetchResult, RawNewsItem, Settings, SourceConfig
from market_news_radar.pipeline import run_pipeline
from market_news_radar.state import load_state

def _mk_raw(i: int, now: datetime, mins_ago: int = 10) -> RawNewsItem:
    return RawNewsItem(id=f"r{i}", native_id=f"n{i}", source_id="s1", source_name="CNBC", source_tier=1, category_hint="macro", title=f"Unique Market Story Number {i}", summary="body", url=f"https://cnbc.com/{i}", published_at=now - timedelta(minutes=mins_ago), language="en")

def _mk_analyzed(i: int, grade: str, now: datetime) -> AnalyzedNewsItem:
    return AnalyzedNewsItem(raw_id=f"r{i}", should_push=grade in {"S", "A"}, grade=grade, categories=["宏观"], title_zh=f"标题{i}", summary_zh="事实", affected_assets=["BTC"], sentiment="偏利多", logic_zh="逻辑", event_key=f"evt-{i}", source_name="CNBC", url=f"https://cnbc.com/{i}", published_at=now - timedelta(minutes=10))

def test_pipeline_cold_start_caps_push_at_3_and_records_all_seen(tmp_path: Path):
    now = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc)
    raws = [_mk_raw(i, now, mins_ago=10) for i in range(6)]
    sent = []
    class FakeAnalyzer:
        def analyze_candidates(self, items, recent_event_keys=()):
            return AnalysisOutcome(analyzed=[_mk_analyzed(i, "A", now) for i in range(6)], dropped_item_ids=[], used_fallback=False, llm_error=None)
    class FakeFeishu:
        def send_card(self, card, now_ts=None): sent.append(card)
    src = [SourceConfig(id="s1", name="CNBC", adapter="rss", url="https://cnbc.com/rss", category="macro", language="en", tier=1)]
    summary = run_pipeline(Settings(feishu_webhook_url="https://hook"), src, tmp_path / "state.json", now=now, fetch_fn=lambda s, cfg: FetchResult(items=raws, succeeded_sources=["s1"], failed_sources={}, skipped_sources=[]), analyzer=FakeAnalyzer(), feishu=FakeFeishu())
    assert summary.exit_code == 0 and summary.cards_sent == 3 and len(sent) == 3
    state, cold = load_state(tmp_path / "state.json")
    assert cold is False and len(state.seen) == 6

def test_pipeline_a_grade_overflow_bundles_6th_plus_into_single_digest(tmp_path: Path):
    now = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc)
    state_path = tmp_path / "state.json"
    state_path.write_text('{"version":1,"seen":[],"health":{}}', encoding="utf-8")
    raws = [_mk_raw(i, now) for i in range(7)]
    sent = []
    class FakeAnalyzer:
        def analyze_candidates(self, items, recent_event_keys=()):
            return AnalysisOutcome(analyzed=[_mk_analyzed(i, "A", now) for i in range(7)], dropped_item_ids=[], used_fallback=False, llm_error=None)
    class FakeFeishu:
        def send_card(self, card, now_ts=None): sent.append(card)
    src = [SourceConfig(id="s1", name="CNBC", adapter="rss", url="https://cnbc.com/rss", category="macro", language="en", tier=1)]
    summary = run_pipeline(Settings(feishu_webhook_url="https://hook"), src, state_path, now=now, fetch_fn=lambda s, cfg: FetchResult(items=raws, succeeded_sources=["s1"], failed_sources={}, skipped_sources=[]), analyzer=FakeAnalyzer(), feishu=FakeFeishu())
    assert summary.cards_sent == 6  # 5 solo A cards + 1 digest card for remaining 2
    assert sent[-1]["header"]["template"] == "turquoise"

def test_pipeline_does_not_mark_seen_when_feishu_fails_and_exits_1(tmp_path: Path):
    now = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc)
    state_path = tmp_path / "state.json"
    state_path.write_text('{"version":1,"seen":[],"health":{}}', encoding="utf-8")
    raws = [_mk_raw(0, now), _mk_raw(1, now)]
    class FakeAnalyzer:
        def analyze_candidates(self, items, recent_event_keys=()):
            return AnalysisOutcome(analyzed=[_mk_analyzed(0, "S", now)], dropped_item_ids=["r1"], used_fallback=False, llm_error=None)
    class FailingFeishu:
        def send_card(self, card, now_ts=None): raise FeishuDeliveryError("rejected", code=19021, retryable=False)
    src = [SourceConfig(id="s1", name="CNBC", adapter="rss", url="https://cnbc.com/rss", category="macro", language="en", tier=1)]
    summary = run_pipeline(Settings(feishu_webhook_url="https://hook"), src, state_path, now=now, fetch_fn=lambda s, cfg: FetchResult(items=raws, succeeded_sources=["s1"], failed_sources={}, skipped_sources=[]), analyzer=FakeAnalyzer(), feishu=FailingFeishu())
    assert summary.exit_code == 1
    state, _ = load_state(state_path)
    seen_keys = {e.native_key for e in state.seen}
    assert "s1:n1" in seen_keys      # rejected B/C item IS marked seen
    assert "s1:n0" not in seen_keys  # failed S item NOT marked seen so next run retries

def test_pipeline_sends_rate_limited_ops_alert_on_llm_402_once_per_24h(tmp_path: Path):
    now = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc)
    state_path = tmp_path / "state.json"
    state_path.write_text('{"version":1,"seen":[],"health":{}}', encoding="utf-8")
    sent = []
    class QuotaAnalyzer:
        def analyze_candidates(self, items, recent_event_keys=()):
            return AnalysisOutcome(analyzed=[], dropped_item_ids=[], used_fallback=True, llm_error=LLMCallError("402", kind=LLMErrorKind.PERMANENT_AUTH_OR_QUOTA, status_code=402))
    class FakeFeishu:
        def send_card(self, card, now_ts=None): sent.append(card)
    src = [SourceConfig(id="s1", name="CNBC", adapter="rss", url="https://cnbc.com/rss", category="macro", language="en", tier=1)]
    raws = [_mk_raw(0, now)]
    run_pipeline(Settings(feishu_webhook_url="https://hook"), src, state_path, now=now, fetch_fn=lambda s, cfg: FetchResult(items=raws, succeeded_sources=["s1"], failed_sources={}, skipped_sources=[]), analyzer=QuotaAnalyzer(), feishu=FakeFeishu())
    run_pipeline(Settings(feishu_webhook_url="https://hook"), src, state_path, now=now + timedelta(hours=1), fetch_fn=lambda s, cfg: FetchResult(items=raws, succeeded_sources=["s1"], failed_sources={}, skipped_sources=[]), analyzer=QuotaAnalyzer(), feishu=FakeFeishu())
    grey_alerts = [c for c in sent if c["header"]["template"] == "grey"]
    assert len(grey_alerts) == 1  # cooled down for 24h
```

- [ ] **Step 2: Run test to verify it fails**

Run: `D:\market-news-radar\.venv\Scripts\pytest.exe tests/test_pipeline_and_cli.py -v`
Expected: FAIL with `ModuleNotFoundError`.

- [ ] **Step 3: Implement `pipeline.py`, `cli.py`, and `__main__.py`**

- `pipeline.py`:
  1. Load `RadarState` (`is_cold_start`), fetch sources, update per-source health counters (reset to 0 on success, increment on failure; track consecutive majority-failure runs when `>= 50%` enabled non-skipped sources fail).
  2. If `100%` of enabled non-skipped sources failed → save state, emit ops alert if cooled down (best-effort), return `RunSummary(exit_code=1)`.
  3. Freshness gate (`90m`, or `60m` window for cold-start push eligibility while still recording all fetched items in state on cold start).
  4. Local dedup (`is_duplicate`) + noise blocklist (`is_noise_item`, marked seen immediately).
  5. If `init_state=True`: mark all fetched items seen, save state, return `exit_code=0` without calling LLM or Feishu.
  6. Run `DeepSeekAnalyzer` with recent 24h `event_key`s. Mark `dropped_item_ids` (B/C/duplicate) as seen immediately; filter out items whose `event_key` is already in `is_event_seen` or below `MIN_PUSH_GRADE`.
  7. Sort deliverable items: `S` before `A`, newest `published_at` first. Apply cold-start cap (`<= 3` items; all other fetched items still marked seen on cold start!). Apply normal throttling: all `S` solo cards, up to `5` solo `A` cards, overflow `A` items bundled into 1 `build_digest_card`.
  8. Deliver via `FeishuClient` (or print readable preview in `dry_run=True` without mutating state unless desired—in `--dry-run`, do NOT mutate persisted state). Mark each delivered item (or all items in a delivered digest card) as seen ONLY after `send_card` returns successfully. Track `feishu_failed` flag.
  9. Evaluate 24h-cooldown ops alerts (DeepSeek 401/402 immediate; DeepSeek transient `>= 6` streak; Tier-1 source `>= 36` streak; `>= 50%` sources `>= 3` streak). Send grey ops alert cards when not `dry_run` and Feishu is configured.
  10. Save state BEFORE returning `exit_code` (`1` if `feishu_failed` or 100% sources failed, else `0`).
- `cli.py` & `__main__.py`:
  - `python -m market_news_radar run [--dry-run] [--init-state] [--state-file PATH] [--sources PATH]`
  - `python -m market_news_radar check-sources [--sources PATH]` (live-tests every enabled source, prints status, latency, item count, newest timestamp)
  - `python -m market_news_radar test-feishu` (sends one clean test card verifying Webhook + HMAC signature)
  - Configures root logger with `RedactingLogFilter` so no secret ever reaches stdout/stderr.

- [ ] **Step 4: Run test to verify it passes**

Run: `D:\market-news-radar\.venv\Scripts\pytest.exe tests/test_pipeline_and_cli.py -v`
Expected: PASS (4 passed).

- [ ] **Step 5: Commit**

```bash
git add src/market_news_radar/pipeline.py src/market_news_radar/cli.py src/market_news_radar/__main__.py tests/test_pipeline_and_cli.py
git commit -m "feat: add pipeline orchestrator, ops alerts, exit-code tiers, and CLI"
```

---

### Task 7: GitHub Actions Workflow, Setup Guide (`README.md`), Live Source Verification, and Dry-Run Preview

**Files:**
- Create: `D:\market-news-radar\.github\workflows\news-radar.yml`
- Create: `D:\market-news-radar\README.md`
- Modify: `D:\market-news-radar\config\sources.yaml` (only if live check finds a dead/blocked URL requiring a verified same-category replacement)
- Test: `D:\market-news-radar\tests\test_workflow_and_docs.py`

**Interfaces:**
- Consumes: `python -m market_news_radar run` and `check-sources` from `cli.py`
- Produces: production-ready GitHub Actions workflow (`*/10 * * * *`, `workflow_dispatch`, orphan single-commit `state` persistence with `if: always()`, 45-day `main` `[skip ci]` keepalive), verified `config/sources.yaml`, and complete Chinese onboarding `README.md`.

- [ ] **Step 1: Write the failing tests in `tests/test_workflow_and_docs.py`**

```python
from pathlib import Path
import yaml

def test_github_workflow_meets_schedule_state_and_keepalive_contract():
    wf = yaml.safe_load(Path(".github/workflows/news-radar.yml").read_text(encoding="utf-8"))
    on_block = wf.get("on") or wf.get(True)  # PyYAML parses unquoted `on:` as True
    assert any(c.get("cron") == "*/10 * * * *" for c in on_block["schedule"])
    assert "dry_run" in on_block["workflow_dispatch"]["inputs"]
    assert wf["concurrency"]["cancel-in-progress"] is False
    assert wf["permissions"]["contents"] == "write"
    steps = wf["jobs"]["radar"]["steps"]
    save_steps = [s for s in steps if "state" in s.get("name", "").lower() and "always()" in str(s.get("if", ""))]
    assert len(save_steps) >= 1
    full_text = Path(".github/workflows/news-radar.yml").read_text(encoding="utf-8")
    assert "git push --force origin state" in full_text
    assert "[skip ci]" in full_text
    assert "45" in full_text

def test_readme_contains_deepseek_feishu_and_github_public_setup_steps():
    text = Path("README.md").read_text(encoding="utf-8")
    for token in ["DeepSeek", "FEISHU_WEBHOOK_URL", "FEISHU_WEBHOOK_SECRET", "LLM_API_KEY", "签名校验", "Public", "--dry-run"]:
        assert token in text
```

- [ ] **Step 2: Run test to verify it fails**

Run: `D:\market-news-radar\.venv\Scripts\pytest.exe tests/test_workflow_and_docs.py -v`
Expected: FAIL with `FileNotFoundError`.

- [ ] **Step 3: Implement `.github/workflows/news-radar.yml` and `README.md`**

- `.github/workflows/news-radar.yml`:
  - Triggers: `schedule: [{cron: "*/10 * * * *"}]` + `workflow_dispatch` with `dry_run` boolean input (default `false`).
  - `concurrency: {group: market-news-radar, cancel-in-progress: false}`, `permissions: {contents: write}`.
  - Steps:
    1. Checkout `main` (`fetch-depth: 1`).
    2. Setup Python 3.11 + `pip install --no-cache-dir .`.
    3. Fetch `state` branch (`git fetch origin state || true`) and extract `radar_state.json` to `data/radar_state.json` (plus save checksum before run).
    4. Run `python -m market_news_radar run --state-file data/radar_state.json` (with `--dry-run` when `inputs.dry_run == 'true'`), capturing exit code (`RADAR_EXIT`) into `GITHUB_ENV` without short-circuiting the state-save step (`continue-on-error: false` using `set +e`).
    5. Step with `if: always() && inputs.dry_run != 'true'`: if `data/radar_state.json` changed, create single-commit orphan `state` branch in a temporary git workdir containing only `radar_state.json` and run `git push --force origin state`.
    6. Step with `if: always()`: check age of `main` HEAD commit (`git log -1 --format=%ct`); if `>= 45` days (`3888000` seconds), write UTC timestamp to `.github/keepalive.txt` and commit+push `[skip ci]` to `main`.
    7. Final step: `exit $RADAR_EXIT` so systemic exit-1 failures still trigger GitHub failure notification AFTER state is safely saved.
- `README.md`: Clear Chinese guide covering local `--dry-run`, `check-sources`, Step 1 DeepSeek API Key, Step 2 Feishu 3-step Custom Bot + Signature setup + `test-feishu`, Step 3 Public GitHub Repo + Secrets + manual test run, and customization of `config/sources.yaml` & `MIN_PUSH_GRADE`.

- [ ] **Step 4: Run full unit test suite**

Run: `D:\market-news-radar\.venv\Scripts\pytest.exe -v`
Expected: PASS (all unit/integration tests pass).

- [ ] **Step 5: Run live source connectivity check & local `--dry-run` preview**

Run: `D:\market-news-radar\.venv\Scripts\python.exe -m market_news_radar check-sources`
Verify every enabled source in `config/sources.yaml` returns valid real-time items. If any feed URL returns 403/404/timeout, replace it with a verified same-category Tier-1/Tier-2 public feed and re-run `check-sources` + `pytest`.
Then run: `D:\market-news-radar\.venv\Scripts\python.exe -m market_news_radar run --dry-run`
Confirm real fetched Macro/Crypto/US-Stock items pass freshness, dedup, rule filter, and preview cleanly.

- [ ] **Step 6: Final commit**

```bash
git add .github/workflows/news-radar.yml README.md config/sources.yaml tests/test_workflow_and_docs.py
git commit -m "feat: add GitHub Actions 24/7 workflow, setup guide, and verified live sources"
```
