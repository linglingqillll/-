"""Command-line interface for Market News Radar."""

from __future__ import annotations

import argparse
import logging
import sys
import time
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx

from market_news_radar.config import extract_raw_secrets, load_settings, load_sources
from market_news_radar.feishu import (
    BEIJING_TZ,
    DISCLAIMER,
    FeishuClient,
    FeishuDeliveryError,
)
from market_news_radar.fetchers import fetch_all_sources
from market_news_radar.models import Settings, SourceConfig
from market_news_radar.pipeline import run_pipeline
from market_news_radar.security import RedactingLogFilter, SecretRedactor

logger = logging.getLogger(__name__)

DEFAULT_STATE_FILE = Path("data/radar_state.json")
DEFAULT_SOURCES_FILE = Path("config/sources.yaml")
DEFAULT_ENV_FILE = Path(".env")


@dataclass
class _SourceCheckRow:
    source: SourceConfig
    status: str
    latency_ms: int
    item_count: int
    newest_display: str
    error: str


def _configure_console_utf8() -> None:
    """Ensure Windows GBK terminals do not raise UnicodeEncodeError on Chinese/emoji."""
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if callable(reconfigure):
            try:
                reconfigure(encoding="utf-8", errors="replace")
            except Exception:
                pass


def _build_redactor(settings: Settings) -> SecretRedactor:
    return SecretRedactor(
        [
            settings.llm_api_key,
            settings.feishu_webhook_url,
            settings.feishu_webhook_secret,
            settings.finnhub_api_key,
        ]
    )


def _install_redacting_logging(redactor: SecretRedactor) -> None:
    """Attach RedactingLogFilter to root logger and all root handlers."""
    root = logging.getLogger()
    if not root.handlers:
        handler = logging.StreamHandler(sys.stderr)
        handler.setFormatter(
            logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s")
        )
        root.addHandler(handler)
    root.setLevel(logging.INFO)

    log_filter = RedactingLogFilter(redactor)
    root.filters = [f for f in root.filters if not isinstance(f, RedactingLogFilter)]
    root.addFilter(log_filter)
    for handler in root.handlers:
        handler.filters = [
            f for f in handler.filters if not isinstance(f, RedactingLogFilter)
        ]
        handler.addFilter(log_filter)

    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)


def _build_feishu_http_client(timeout_seconds: float) -> httpx.Client:
    return httpx.Client(timeout=timeout_seconds)


def _format_newest_timestamp(items: Sequence[Any]) -> str:
    timestamps: list[datetime] = []
    for item in items:
        pub = getattr(item, "published_at", None)
        if isinstance(pub, datetime):
            if pub.tzinfo is None:
                pub = pub.replace(tzinfo=timezone.utc)
            else:
                pub = pub.astimezone(timezone.utc)
            timestamps.append(pub)
    if not timestamps:
        return "-"
    newest_utc = max(timestamps)
    newest_bj = newest_utc.astimezone(BEIJING_TZ)
    return f"{newest_utc.strftime('%m-%d %H:%M')}Z / {newest_bj.strftime('%H:%M')}+8"


def _check_single_source(
    source: SourceConfig,
    settings: Settings,
    redactor: SecretRedactor,
) -> _SourceCheckRow:
    t0 = time.perf_counter()
    res = fetch_all_sources([source], settings)
    latency_ms = int((time.perf_counter() - t0) * 1000)

    if source.id in res.skipped_sources:
        return _SourceCheckRow(
            source=source,
            status="SKIP",
            latency_ms=latency_ms,
            item_count=0,
            newest_display="-",
            error="missing optional API key or disabled",
        )
    if source.id in res.failed_sources:
        err = " ".join(redactor.redact(str(res.failed_sources[source.id])).splitlines())
        return _SourceCheckRow(
            source=source,
            status="FAIL",
            latency_ms=latency_ms,
            item_count=0,
            newest_display="-",
            error=err[:120],
        )
    return _SourceCheckRow(
        source=source,
        status="OK",
        latency_ms=latency_ms,
        item_count=len(res.items),
        newest_display=_format_newest_timestamp(res.items),
        error="",
    )


def _cmd_run(args: argparse.Namespace) -> int:
    settings = load_settings(dotenv_path=Path(args.env_file))
    redactor = _build_redactor(settings)
    _install_redacting_logging(redactor)

    sources = load_sources(Path(args.sources))
    summary = run_pipeline(
        settings=settings,
        sources=sources,
        state_path=Path(args.state_file),
        dry_run=bool(args.dry_run),
        init_state=bool(args.init_state),
    )

    summary_line = (
        f"[Market News Radar] exit={summary.exit_code} "
        f"sources_ok={len(summary.succeeded_sources)} "
        f"sources_fail={len(summary.failed_sources)} "
        f"sources_skip={len(summary.skipped_sources)} "
        f"fetched={summary.fetched_count} fresh={summary.fresh_count} "
        f"candidates={summary.candidate_count} analyzed={summary.analyzed_count} "
        f"cards_sent={summary.cards_sent} ops_alerts={summary.ops_alerts_sent} "
        f"cold_start={summary.is_cold_start} fallback={summary.used_fallback} "
        f"dry_run={summary.dry_run}"
    )
    print(redactor.redact(summary_line))
    return summary.exit_code


def _cmd_check_sources(args: argparse.Namespace) -> int:
    settings = load_settings(dotenv_path=Path(args.env_file))
    redactor = _build_redactor(settings)
    _install_redacting_logging(redactor)

    sources = load_sources(Path(args.sources))
    enabled_sources = [src for src in sources if src.enabled]
    if not enabled_sources:
        print("没有已启用的信源。")
        return 1

    with ThreadPoolExecutor(max_workers=8) as executor:
        futures = [
            executor.submit(_check_single_source, src, settings, redactor)
            for src in enabled_sources
        ]
        rows = [fut.result() for fut in futures]

    header = (
        f"{'SOURCE_ID':<24} {'TIER':<4} {'STATUS':<6} {'LATENCY':>8} "
        f"{'ITEMS':>6}  {'NEWEST (UTC / BJ)':<22} {'ERROR'}"
    )
    print(header)
    print("-" * len(header))

    ok_count = 0
    fail_count = 0
    skip_count = 0
    for row in rows:
        if row.status == "OK":
            ok_count += 1
        elif row.status == "FAIL":
            fail_count += 1
        else:
            skip_count += 1
        print(
            f"{row.source.id:<24} T{row.source.tier:<3} {row.status:<6} "
            f"{row.latency_ms:>6}ms {row.item_count:>6}  "
            f"{row.newest_display:<22} {row.error}"
        )

    print(
        f"\n汇总：成功 {ok_count} / 失败 {fail_count} / 跳过 {skip_count}（启用总数 {len(enabled_sources)}）"
    )
    return 0 if ok_count >= 1 else 1


def _build_test_feishu_card(now_utc: datetime, has_secret: bool) -> dict[str, Any]:
    bj_ts = now_utc.astimezone(BEIJING_TZ).strftime("%Y-%m-%d %H:%M:%S")
    sign_mode = (
        "已启用 HMAC-SHA256 签名校验" if has_secret else "未配置签名密钥（无签名模式）"
    )
    return {
        "config": {"wide_screen_mode": True},
        "header": {
            "template": "green",
            "title": {
                "tag": "plain_text",
                "content": "✅ [Market News Radar] 飞书推送连通性测试成功",
            },
        },
        "elements": [
            {
                "tag": "markdown",
                "content": (
                    f"**📡 推送通道：**飞书自定义机器人 Webhook\n"
                    f"**🔐 安全模式：**{sign_mode}\n"
                    f"**🕒 测试时间：**北京时间 {bj_ts}\n\n"
                    "收到此卡片说明飞书 Webhook 与签名配置均已验证通过，可以正常接收宏观/币圈/美股实时热点推送。"
                ),
            },
            {"tag": "hr"},
            {
                "tag": "note",
                "elements": [
                    {
                        "tag": "plain_text",
                        "content": f"Market News Radar · {DISCLAIMER}",
                    }
                ],
            },
        ],
    }


def _cmd_test_feishu(args: argparse.Namespace) -> int:
    settings = load_settings(dotenv_path=Path(args.env_file))
    redactor = _build_redactor(settings)
    _install_redacting_logging(redactor)

    if not settings.feishu_webhook_url.strip():
        print(
            "错误：未配置 FEISHU_WEBHOOK_URL，请先在 .env 或环境变量中填写飞书机器人 Webhook 地址。"
        )
        return 1

    now_utc = datetime.now(timezone.utc)
    card = _build_test_feishu_card(
        now_utc,
        has_secret=bool(settings.feishu_webhook_secret.strip()),
    )

    try:
        with _build_feishu_http_client(settings.fetch_timeout_seconds) as http_client:
            client = FeishuClient(
                webhook_url=settings.feishu_webhook_url,
                secret=settings.feishu_webhook_secret,
                redactor=redactor,
                http_client=http_client,
            )
            client.send_card(card, now_ts=int(now_utc.timestamp()))
    except FeishuDeliveryError as exc:
        print(f"飞书测试卡片发送失败：{redactor.redact(str(exc))}")
        return 1

    print("✅ 飞书测试卡片发送成功！请在飞书群中查收。")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="market-news-radar",
        description="Market News Radar — 宏观 / 币圈 / 美股 实时热点飞书推送系统",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    run_parser = subparsers.add_parser("run", help="执行一轮新闻抓取、研判与推送")
    run_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="本地预览卡片输出，不调用飞书推送，也不修改本地状态文件",
    )
    run_parser.add_argument(
        "--init-state",
        action="store_true",
        help="仅抓取并录入去重状态库，不调用 LLM 与飞书推送",
    )
    run_parser.add_argument(
        "--state-file",
        default=str(DEFAULT_STATE_FILE),
        help=f"去重状态 JSON 路径（默认：{DEFAULT_STATE_FILE}）",
    )
    run_parser.add_argument(
        "--sources",
        default=str(DEFAULT_SOURCES_FILE),
        help=f"信源配置文件路径（默认：{DEFAULT_SOURCES_FILE}）",
    )
    run_parser.add_argument(
        "--env-file",
        default=str(DEFAULT_ENV_FILE),
        help=f"环境变量 .env 文件路径（默认：{DEFAULT_ENV_FILE}）",
    )

    check_parser = subparsers.add_parser(
        "check-sources", help="实测所有已启用信源的连通性、延迟与最新时间"
    )
    check_parser.add_argument(
        "--sources",
        default=str(DEFAULT_SOURCES_FILE),
        help=f"信源配置文件路径（默认：{DEFAULT_SOURCES_FILE}）",
    )
    check_parser.add_argument(
        "--env-file",
        default=str(DEFAULT_ENV_FILE),
        help=f"环境变量 .env 文件路径（默认：{DEFAULT_ENV_FILE}）",
    )

    test_parser = subparsers.add_parser(
        "test-feishu", help="发送一张飞书连通性测试卡片（验证 Webhook 与签名校验）"
    )
    test_parser.add_argument(
        "--env-file",
        default=str(DEFAULT_ENV_FILE),
        help=f"环境变量 .env 文件路径（默认：{DEFAULT_ENV_FILE}）",
    )

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    _configure_console_utf8()
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)

    try:
        if args.command == "run":
            return _cmd_run(args)
        if args.command == "check-sources":
            return _cmd_check_sources(args)
        if args.command == "test-feishu":
            return _cmd_test_feishu(args)
        parser.error(f"Unknown command: {args.command}")
        return 2
    except Exception as exc:
        env_path = Path(getattr(args, "env_file", DEFAULT_ENV_FILE))
        try:
            settings = load_settings(dotenv_path=env_path)
            redactor = _build_redactor(settings)
        except Exception:
            redactor = SecretRedactor(extract_raw_secrets(dotenv_path=env_path))
        _install_redacting_logging(redactor)
        logger.error("Unhandled error: %s", redactor.redact(f"{type(exc).__name__}: {exc}"))
        return 1
