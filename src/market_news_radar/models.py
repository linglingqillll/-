"""Canonical Pydantic v2 data models for Market News Radar."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, Field

CategoryHint = Literal["macro", "us_stock", "crypto"]
DisplayCategory = Literal["宏观", "币圈", "美股"]
Grade = Literal["S", "A", "B", "C"]
Sentiment = Literal["偏利多", "偏利空", "中性观望"]
AdapterType = Literal["rss", "binance_cms", "finnhub"]


class SourceConfig(BaseModel):
    id: str
    name: str
    adapter: AdapterType
    url: str
    category: CategoryHint
    language: Literal["zh", "en"]
    tier: Literal[1, 2]
    is_flash: bool = False
    enabled: bool = True
    params: dict[str, Any] = Field(default_factory=dict)


class RawNewsItem(BaseModel):
    id: str
    native_id: str
    source_id: str
    source_name: str
    source_tier: Literal[1, 2]
    category_hint: CategoryHint
    title: str
    summary: str = ""
    url: str
    published_at: datetime | None = None
    language: Literal["zh", "en"]
    is_flash: bool = False


class AnalyzedNewsItem(BaseModel):
    raw_id: str
    should_push: bool
    grade: Grade
    categories: list[DisplayCategory]
    title_zh: str
    summary_zh: str
    affected_assets: list[str] = Field(default_factory=list)
    sentiment: Sentiment = "中性观望"
    logic_zh: str = ""
    event_key: str = ""
    source_name: str
    corroborating_sources: list[str] = Field(default_factory=list)
    url: str
    published_at: datetime


class Settings(BaseModel):
    llm_api_key: str = ""
    llm_base_url: str = "https://api.deepseek.com"
    llm_model: str = "deepseek-flash"
    feishu_webhook_url: str = ""
    feishu_webhook_secret: str = ""
    finnhub_api_key: str = ""
    min_push_grade: Literal["S", "A"] = "A"
    max_age_minutes: int = 90
    cold_start_max_push: int = 3
    fetch_timeout_seconds: float = 10.0
    llm_timeout_seconds: float = 30.0
    max_a_cards_per_run: int = 5
    card_send_interval_seconds: float = 0.5
    state_retention_days: int = 7
    state_max_entries: int = 5000


class SeenEntry(BaseModel):
    url_hash: str
    native_key: str
    norm_title: str
    event_key: str | None = None
    seen_at: datetime


class SourceHealth(BaseModel):
    consecutive_failures: int = 0
    last_error: str | None = None
    last_alert_at: datetime | None = None


class LLMHealth(BaseModel):
    consecutive_failures: int = 0
    last_error_code: int | None = None
    last_error: str | None = None
    last_alert_at: datetime | None = None


class HealthState(BaseModel):
    sources: dict[str, SourceHealth] = Field(default_factory=dict)
    llm: LLMHealth = Field(default_factory=LLMHealth)
    majority_failure_streak: int = 0
    majority_last_alert_at: datetime | None = None


class RadarState(BaseModel):
    version: int = 1
    seen: list[SeenEntry] = Field(default_factory=list)
    health: HealthState = Field(default_factory=HealthState)


class FetchResult(BaseModel):
    items: list[RawNewsItem] = Field(default_factory=list)
    succeeded_sources: list[str] = Field(default_factory=list)
    failed_sources: dict[str, str] = Field(default_factory=dict)
    skipped_sources: list[str] = Field(default_factory=list)


class RunSummary(BaseModel):
    exit_code: int = 0
    fetched_count: int = 0
    fresh_count: int = 0
    candidate_count: int = 0
    analyzed_count: int = 0
    cards_sent: int = 0
    ops_alerts_sent: int = 0
    used_fallback: bool = False
    is_cold_start: bool = False
    dry_run: bool = False
    feishu_failed: bool = False
    succeeded_sources: list[str] = Field(default_factory=list)
    failed_sources: dict[str, str] = Field(default_factory=dict)
    skipped_sources: list[str] = Field(default_factory=list)
    preview_cards: list[dict[str, Any]] = Field(default_factory=list)
