"""Secret redaction utilities to prevent credential leaks in public CI logs."""

from __future__ import annotations

import logging
import re
from collections.abc import Iterable

_HOOK_TOKEN_RE = re.compile(r"/hook/([A-Za-z0-9._-]+)")
REDACTED = "[REDACTED]"
_EXC_FORMATTER = logging.Formatter()


class SecretRedactor:
    """Replaces known secret values and Feishu webhook tokens with [REDACTED]."""

    def __init__(self, secrets: Iterable[str]) -> None:
        tokens: set[str] = set()
        for raw in secrets:
            if not raw:
                continue
            cleaned = raw.strip()
            if len(cleaned) < 4:
                continue
            tokens.add(cleaned)
            match = _HOOK_TOKEN_RE.search(cleaned)
            if match and len(match.group(1)) >= 4:
                tokens.add(match.group(1))
        # Longest first so full URLs are replaced before substrings.
        self._tokens = sorted(tokens, key=len, reverse=True)

    def redact(self, text: str) -> str:
        if not text or not self._tokens:
            return text
        result = text
        for token in self._tokens:
            if token in result:
                result = result.replace(token, REDACTED)
        return result


class RedactingLogFilter(logging.Filter):
    """Logging filter that scrubs secrets from log messages and tracebacks."""

    def __init__(self, redactor: SecretRedactor) -> None:
        super().__init__()
        self._redactor = redactor

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            rendered = record.getMessage()
        except Exception:
            rendered = str(record.msg)
        record.msg = self._redactor.redact(rendered)
        record.args = None
        if record.exc_info and not record.exc_text:
            record.exc_text = _EXC_FORMATTER.formatException(record.exc_info)
        if record.exc_text:
            record.exc_text = self._redactor.redact(record.exc_text)
        if record.stack_info:
            record.stack_info = self._redactor.redact(record.stack_info)
        return True
