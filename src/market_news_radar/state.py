"""State persistence, URL canonicalization, title similarity, and 3-layer deduplication."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import tempfile
import unicodedata
from datetime import datetime, timedelta, timezone
from difflib import SequenceMatcher
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from pydantic import ValidationError

from market_news_radar.models import RadarState, RawNewsItem, SeenEntry

logger = logging.getLogger(__name__)

TITLE_SIMILARITY_THRESHOLD = 0.78
TITLE_DEDUP_WINDOW_HOURS = 24
EVENT_DEDUP_WINDOW_HOURS = 24
STATE_RETENTION_DAYS = 7
STATE_MAX_ENTRIES = 5000

_TRACKING_PARAMS = frozenset(
    {
        "fbclid",
        "gclid",
        "dclid",
        "msclkid",
        "mc_cid",
        "mc_eid",
        "igshid",
    }
)
_DIGIT_COMMA_RE = re.compile(r"(?<=\d),(?=\d)")
_PUNCT_RE = re.compile(r"[^\w\s]|_")
_SPACE_RE = re.compile(r"\s+")
_TOKEN_RE = re.compile(
    r"[\u4e00-\u9fff\u3400-\u4dbf]|[^\W_\u4e00-\u9fff\u3400-\u4dbf]+"
)


def _ensure_utc(dt: datetime) -> datetime:
    """Normalize a naive or timezone-aware datetime to UTC."""
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def canonicalize_url(url: str) -> str:
    """Strip tracking query params & fragments, lowercase host, and trim trailing slash."""
    raw = url.strip()
    if not raw:
        return ""
    parsed = urlsplit(raw)
    scheme = parsed.scheme.lower()

    hostname = (parsed.hostname or "").lower()
    if hostname:
        host_part = f"[{hostname}]" if ":" in hostname else hostname
        try:
            port = parsed.port
        except ValueError:
            port = None
        is_default_port = (scheme == "http" and port == 80) or (
            scheme == "https" and port == 443
        )
        netloc = f"{host_part}:{port}" if (port and not is_default_port) else host_part
        if parsed.username:
            auth = parsed.username
            if parsed.password is not None:
                auth = f"{auth}:{parsed.password}"
            netloc = f"{auth}@{netloc}"
    else:
        netloc = parsed.netloc.lower()

    path = parsed.path.rstrip("/")

    filtered_params = [
        (k, v)
        for k, v in parse_qsl(parsed.query, keep_blank_values=True)
        if not k.lower().startswith("utm_") and k.lower() not in _TRACKING_PARAMS
    ]
    filtered_params.sort()
    query = urlencode(filtered_params, doseq=True)

    return urlunsplit((scheme, netloc, path, query, ""))


def url_hash(url: str) -> str:
    """Return the SHA-256 hex digest of a canonicalized URL."""
    canonical = canonicalize_url(url)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def normalize_title(title: str) -> str:
    """Normalize English/Chinese titles for robust fuzzy comparison."""
    text = unicodedata.normalize("NFKC", title).casefold()
    text = _DIGIT_COMMA_RE.sub("", text)
    text = _PUNCT_RE.sub(" ", text)
    return _SPACE_RE.sub(" ", text).strip()


def _tokenize_normalized(norm_title: str) -> set[str]:
    return set(_TOKEN_RE.findall(norm_title))


def _similarity_normalized(na: str, nb: str) -> float:
    if not na or not nb:
        return 0.0
    if na == nb:
        return 1.0
    tokens_a = _tokenize_normalized(na)
    tokens_b = _tokenize_normalized(nb)
    union = tokens_a | tokens_b
    jaccard = (len(tokens_a & tokens_b) / len(union)) if union else 0.0
    seq_ratio = SequenceMatcher(None, na, nb).ratio()
    return 0.5 * jaccard + 0.5 * seq_ratio


def title_similarity(a: str, b: str) -> float:
    """Compute hybrid token-Jaccard + SequenceMatcher similarity across English and Chinese."""
    return _similarity_normalized(normalize_title(a), normalize_title(b))


def load_state(path: Path) -> tuple[RadarState, bool]:
    """Load persisted RadarState; recover cleanly as cold start on missing or corrupt files."""
    if not path.exists():
        return RadarState(), True
    try:
        raw_text = path.read_text(encoding="utf-8")
    except OSError as exc:
        logger.warning("Failed to read state file %s (%s); starting cold.", path, exc)
        return RadarState(), True

    if not raw_text.strip():
        logger.warning("State file %s is empty; starting cold.", path)
        return RadarState(), True

    try:
        payload = json.loads(raw_text)
        if not isinstance(payload, dict):
            raise ValueError("State JSON root must be an object")
        state = RadarState.model_validate(payload)
    except (json.JSONDecodeError, ValidationError, TypeError, ValueError) as exc:
        logger.warning("State file %s is corrupt (%s); starting cold.", path, exc)
        return RadarState(), True

    return state, False


def prune_state(
    state: RadarState,
    now: datetime,
    max_age_days: int = STATE_RETENTION_DAYS,
    max_entries: int = STATE_MAX_ENTRIES,
) -> None:
    """Drop seen entries older than max_age_days and cap total size to max_entries."""
    now_utc = _ensure_utc(now)
    cutoff = now_utc - timedelta(days=max_age_days)
    kept = [entry for entry in state.seen if _ensure_utc(entry.seen_at) >= cutoff]
    if max_entries <= 0:
        kept = []
    elif len(kept) > max_entries:
        kept.sort(key=lambda entry: _ensure_utc(entry.seen_at))
        kept = kept[-max_entries:]
    state.seen = kept


def save_state(
    state: RadarState,
    path: Path,
    now: datetime | None = None,
    *,
    max_age_days: int = STATE_RETENTION_DAYS,
    max_entries: int = STATE_MAX_ENTRIES,
) -> None:
    """Prune and atomically persist RadarState to disk."""
    effective_now = _ensure_utc(now) if now is not None else datetime.now(timezone.utc)
    prune_state(
        state,
        now=effective_now,
        max_age_days=max_age_days,
        max_entries=max_entries,
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    serialized = state.model_dump_json(indent=2) + "\n"

    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=path.parent,
            prefix=f".{path.name}.",
            suffix=".tmp",
            delete=False,
        ) as handle:
            tmp_path = Path(handle.name)
            handle.write(serialized)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, path)
    except Exception:
        if tmp_path is not None and tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass
        raise


def is_duplicate(
    item: RawNewsItem,
    state: RadarState,
    now: datetime,
    title_threshold: float = TITLE_SIMILARITY_THRESHOLD,
) -> bool:
    """Check URL hash, (source_id, native_id), and 24h fuzzy title similarity."""
    now_utc = _ensure_utc(now)
    item_url_hash = url_hash(item.url) if item.url.strip() else ""
    item_native_key = f"{item.source_id}:{item.native_id}" if item.native_id else ""
    item_norm_title = normalize_title(item.title)
    title_cutoff = now_utc - timedelta(hours=TITLE_DEDUP_WINDOW_HOURS)

    for entry in state.seen:
        if item_url_hash and entry.url_hash == item_url_hash:
            return True
        if item_native_key and entry.native_key == item_native_key:
            return True
        if (
            item_norm_title
            and entry.norm_title
            and _ensure_utc(entry.seen_at) >= title_cutoff
        ):
            entry_norm = normalize_title(entry.norm_title)
            if (
                entry_norm == item_norm_title
                or _similarity_normalized(item_norm_title, entry_norm) >= title_threshold
            ):
                return True

    return False


def is_event_seen(
    event_key: str,
    state: RadarState,
    now: datetime,
    window_hours: int = EVENT_DEDUP_WINDOW_HOURS,
) -> bool:
    """Check whether a normalized cross-run event_key was already recorded within 24h."""
    key = event_key.strip().lower()
    if not key:
        return False
    cutoff = _ensure_utc(now) - timedelta(hours=window_hours)
    for entry in state.seen:
        if (
            entry.event_key
            and entry.event_key.strip().lower() == key
            and _ensure_utc(entry.seen_at) >= cutoff
        ):
            return True
    return False


def mark_seen(
    state: RadarState,
    item: RawNewsItem,
    now: datetime,
    event_key: str | None = None,
) -> None:
    """Record an item as seen in state, updating an existing exact entry if already present."""
    now_utc = _ensure_utc(now)
    item_url_hash = url_hash(item.url) if item.url.strip() else ""
    item_native_key = f"{item.source_id}:{item.native_id}"
    item_norm_title = normalize_title(item.title)
    norm_event_key = (
        event_key.strip().lower() if event_key and event_key.strip() else None
    )

    for entry in state.seen:
        url_match = bool(item_url_hash and entry.url_hash == item_url_hash)
        native_match = bool(item.native_id and entry.native_key == item_native_key)
        if url_match or native_match:
            entry.seen_at = now_utc
            if item_norm_title:
                entry.norm_title = item_norm_title
            if norm_event_key is not None:
                entry.event_key = norm_event_key
            return

    state.seen.append(
        SeenEntry(
            url_hash=item_url_hash,
            native_key=item_native_key,
            norm_title=item_norm_title,
            event_key=norm_event_key,
            seen_at=now_utc,
        )
    )
