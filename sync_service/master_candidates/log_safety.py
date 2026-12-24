"""
sync_service/master_candidates/log_safety.py

Keeps candidate contact data out of logs and stored error messages.

Two layers, because either alone has gaps:
  1. httpx/httpcore are raised to WARNING. At INFO they log every request
     URL, and PostgREST filters put emails and phones into the URL.
  2. Every log line is redacted after formatting, so tracebacks, uvicorn
     access lines and messages written by any other module are covered too.
"""
import logging
import re

import httpx

_RULES: list[tuple[re.Pattern, str]] = [
    # Everything after "?" in a URL or request path: filters, search text, tokens.
    (re.compile(r"((?:https?://|/)[^\s?\"'<>]*)\?[^\s\"'<>)]+"), r"\1?(removed)"),
    # Postgres error details quote whole values and rows.
    (re.compile(r"\)=\(.*?\)(?=\s|$|[\"'.,\\}])"), ")=(removed)"),
    (re.compile(r"Failing row contains \(.*", re.S), "Failing row contains (removed)"),
    (re.compile(r"[A-Za-z0-9._%+\-]+(?:@|%40)[A-Za-z0-9\-]+(?:\.[A-Za-z0-9\-]+)+"), "(email)"),
    (re.compile(r"(?i)\bbearer\s+[A-Za-z0-9._\-]+"), "Bearer (removed)"),
    (re.compile(r"\beyJ[A-Za-z0-9_\-]{10,}(?:\.[A-Za-z0-9_\-]+){0,2}"), "(token)"),
    # Phones. The lookarounds keep uuids, dates and ids inside words intact.
    (re.compile(r"(?<![\w.\-])\+\d{1,3}[\s\-]?\d{3,5}[\s\-]?\d{3,6}(?:[\s\-]?\d{2,5})?(?![\w\-])"), "(phone)"),
    (re.compile(r"(?<![\w.\-])\d{10,15}(?![\w\-])"), "(phone)"),
    (re.compile(r"(?<![\w.\-])\d{5}[\s\-]\d{5}(?![\w\-])"), "(phone)"),
]


def redact(text: str) -> str:
    for pattern, replacement in _RULES:
        text = pattern.sub(replacement, text)
    return text


def safe_error(e: BaseException) -> str:
    """A short, stable description of an exception that is safe to store.

    Never uses the message of an HTTP error: it contains the URL. The
    PostgREST error code (23505, 57014, ...) is enough to tell causes apart."""
    if isinstance(e, httpx.HTTPStatusError):
        code = None
        try:
            body = e.response.json()
            code = body.get("code") if isinstance(body, dict) else None
        except Exception:
            pass
        target = e.request.url.path.rstrip("/").rsplit("/", 1)[-1]
        return redact(f"http_{e.response.status_code} {e.request.method} {target}" + (f" ({code})" if code else ""))
    if isinstance(e, httpx.RequestError):
        return type(e).__name__
    return redact(f"{type(e).__name__}: {str(e)[:200]}")


class RedactingFormatter(logging.Formatter):
    """Wraps whatever formatter a handler already has."""

    def __init__(self, inner: logging.Formatter | None):
        super().__init__()
        self._inner = inner or logging.Formatter()

    def format(self, record: logging.LogRecord) -> str:
        return redact(self._inner.format(record))


def install() -> None:
    """Call after logging is configured. Safe to call twice."""
    for name in ("httpx", "httpcore"):
        logging.getLogger(name).setLevel(logging.WARNING)
    for name in (None, "uvicorn", "uvicorn.access", "uvicorn.error"):
        for handler in logging.getLogger(name).handlers:
            if not isinstance(handler.formatter, RedactingFormatter):
                handler.setFormatter(RedactingFormatter(handler.formatter))
