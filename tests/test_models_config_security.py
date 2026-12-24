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
    assert s.fetch_timeout_seconds == 10.0
    assert s.llm_timeout_seconds == 30.0
    assert s.max_a_cards_per_run == 5
    assert s.card_send_interval_seconds == 0.5
    assert s.state_retention_days == 7
    assert s.state_max_entries == 5000


def test_load_settings_dotenv_overridden_by_env(tmp_path: Path):
    dotenv = tmp_path / ".env"
    dotenv.write_text(
        'LLM_API_KEY="sk-from-file"\nLLM_MODEL=deepseek-v4-pro\nMAX_AGE_MINUTES=60\n',
        encoding="utf-8",
    )
    s = load_settings(env={"LLM_MODEL": "deepseek-flash"}, dotenv_path=dotenv)
    assert s.llm_api_key == "sk-from-file"
    assert s.llm_model == "deepseek-flash"
    assert s.max_age_minutes == 60


def test_load_sources_parses_curated_catalog():
    sources = load_sources(Path("config/sources.yaml"))
    ids = {src.id for src in sources}
    assert {
        "fed_speeches",
        "cnbc_economy",
        "cnbc_top",
        "marketwatch_realtime",
        "blockbeats_flash",
        "binance_announcements",
        "coindesk",
        "the_block",
    }.issubset(ids)
    assert all(src.category in {"macro", "us_stock", "crypto"} for src in sources)
    assert all(src.tier in {1, 2} for src in sources)


def test_redact_secrets_masks_webhook_url_secret_and_api_key_in_tracebacks():
    webhook = "https://open.feishu.cn/open-apis/bot/v2/hook/abc123-secret-token"
    redactor = SecretRedactor([webhook, "my-sign-secret", "sk-deepseek-99999"])
    raw = (
        f"httpx.ConnectTimeout: POST {webhook} failed "
        "with token=abc123-secret-token sign=my-sign-secret key=sk-deepseek-99999"
    )
    cleaned = redactor.redact(raw)
    assert "abc123-secret-token" not in cleaned
    assert "my-sign-secret" not in cleaned
    assert "sk-deepseek-99999" not in cleaned
    assert "[REDACTED]" in cleaned
