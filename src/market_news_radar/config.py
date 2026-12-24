"""Environment settings loader and declarative sources.yaml parser."""

from __future__ import annotations

import os
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import yaml

from market_news_radar.models import Settings, SourceConfig


def _parse_dotenv(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.exists():
        return values
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        val = val.strip()
        if len(val) >= 2 and val[0] == val[-1] and val[0] in {"'", '"'}:
            val = val[1:-1]
        if key:
            values[key] = val
    return values


def load_settings(
    env: Mapping[str, str] | None = None,
    dotenv_path: Path | None = None,
) -> Settings:
    """Load Settings from optional .env file overridden by process environment."""
    merged: dict[str, str] = {}
    if dotenv_path is not None:
        merged.update(_parse_dotenv(dotenv_path))
    source_env = os.environ if env is None else env
    for key, val in source_env.items():
        if val is not None and val != "":
            merged[key] = val

    field_map: dict[str, str] = {
        "LLM_API_KEY": "llm_api_key",
        "LLM_BASE_URL": "llm_base_url",
        "LLM_MODEL": "llm_model",
        "FEISHU_WEBHOOK_URL": "feishu_webhook_url",
        "FEISHU_WEBHOOK_SECRET": "feishu_webhook_secret",
        "FINNHUB_API_KEY": "finnhub_api_key",
        "MIN_PUSH_GRADE": "min_push_grade",
        "MAX_AGE_MINUTES": "max_age_minutes",
        "COLD_START_MAX_PUSH": "cold_start_max_push",
        "FETCH_TIMEOUT_SECONDS": "fetch_timeout_seconds",
        "LLM_TIMEOUT_SECONDS": "llm_timeout_seconds",
        "MAX_A_CARDS_PER_RUN": "max_a_cards_per_run",
        "CARD_SEND_INTERVAL_SECONDS": "card_send_interval_seconds",
        "STATE_RETENTION_DAYS": "state_retention_days",
        "STATE_MAX_ENTRIES": "state_max_entries",
    }

    kwargs: dict[str, Any] = {}
    for env_key, attr in field_map.items():
        if env_key in merged and merged[env_key] != "":
            val = merged[env_key]
            if attr == "min_push_grade":
                val = val.strip().upper()
            kwargs[attr] = val

    return Settings(**kwargs)


_SECRET_ENV_KEYS: tuple[str, ...] = (
    "LLM_API_KEY",
    "FEISHU_WEBHOOK_URL",
    "FEISHU_WEBHOOK_SECRET",
    "FINNHUB_API_KEY",
)


def extract_raw_secrets(
    env: Mapping[str, str] | None = None,
    dotenv_path: Path | None = None,
) -> list[str]:
    """Best-effort secret extraction for redaction even when Settings validation fails."""
    secrets: list[str] = []
    if dotenv_path is not None:
        try:
            parsed = _parse_dotenv(dotenv_path)
            for key in _SECRET_ENV_KEYS:
                val = parsed.get(key)
                if val:
                    secrets.append(val)
        except Exception:
            pass
    source_env = os.environ if env is None else env
    for key in _SECRET_ENV_KEYS:
        val = source_env.get(key)
        if val:
            secrets.append(val)
    return secrets


def load_sources(path: Path) -> list[SourceConfig]:
    """Load and validate declarative news source definitions from YAML."""
    data = yaml.safe_load(path.read_text(encoding="utf-8"))
    raw_sources = data.get("sources", []) if isinstance(data, dict) else data
    if not isinstance(raw_sources, list):
        raise ValueError(f"Invalid sources YAML format in {path}")
    return [SourceConfig(**entry) for entry in raw_sources]
