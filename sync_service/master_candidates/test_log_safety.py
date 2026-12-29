"""
sync_service/master_candidates/test_log_safety.py

No candidate contact data in logs or stored errors.
"""
import io
import logging

import httpx
import pytest

from master_candidates import log_safety
from master_candidates.log_safety import redact, safe_error

SECRETS = ["jane.doe@example.com", "jane.doe%40example.com", "+919876543210", "9876543210", "98765 43210",
           "+91 98765 43210"]


@pytest.mark.parametrize("secret", SECRETS)
def test_contacts_are_removed(secret):
    assert secret not in redact(f"match failed for {secret} in batch")


@pytest.mark.parametrize("line", [
    'GET https://x.supabase.co/rest/v1/candidate_identities?identity_value=eq.jane.doe%40example.com "HTTP/1.1 200"',
    '127.0.0.1 - "GET /mc/search_suggestions?q=Jane+Doe&limit=5 HTTP/1.1" 200',
    'duplicate key: Key (full_name, email)=(Jane Doe, jane.doe@example.com) already exists.',
    'Failing row contains (1, Jane Doe, null,\n jane.doe@example.com).',
    'Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.c2ln',
])
def test_whole_lines_carry_nothing_personal(line):
    out = redact(line)
    assert not any(s in out for s in ("Jane", "jane", "example.com", "eyJ"))


@pytest.mark.parametrize("text", [
    "master_id=5f0c1c0e-7d5b-4b7e-9a55-2f6f0c8f3a11 error=400",
    "cursor 2026-10-22T13:58:56.568974+00:00 processed=500 indexed=499",
    "2026-12-24 10:15:00,123 [INFO] sync: 1,234 rows in 81.5s",
    "http_500 PATCH master_candidates (57014)",
])
def test_useful_details_survive(text):
    assert redact(text) == text


def test_http_errors_are_described_without_url_or_body():
    req = httpx.Request("GET", "https://x.supabase.co/rest/v1/candidate_identities?identity_value=eq.jane.doe@example.com")
    resp = httpx.Response(409, request=req, json={"code": "23505", "details": "Key (email)=(jane.doe@example.com)"})
    with pytest.raises(httpx.HTTPStatusError) as e:
        resp.raise_for_status()
    assert "jane.doe" in str(e.value)   # why str(e) must never be stored
    assert safe_error(e.value) == "http_409 GET candidate_identities (23505)"
    assert safe_error(httpx.ReadTimeout("x")) == "ReadTimeout"


def test_tracebacks_and_httpx_requests_are_covered():
    out = io.StringIO()
    handler = logging.StreamHandler(out)
    root = logging.getLogger()
    level = root.level
    root.addHandler(handler)
    root.setLevel(logging.INFO)
    try:
        log_safety.install()
        log_safety.install()   # twice must not wrap twice
        assert not isinstance(handler.formatter._inner, log_safety.RedactingFormatter)
        with httpx.Client(transport=httpx.MockTransport(lambda _r: httpx.Response(200))) as c:
            c.get("https://x.supabase.co/rest/v1/t?email=eq.jane.doe@example.com")
        try:
            raise ValueError("could not parse jane.doe@example.com")
        except ValueError:
            logging.getLogger("anything").exception("row failed for +919876543210")
    finally:
        root.removeHandler(handler)
        root.setLevel(level)
    text = out.getvalue()
    assert "Traceback" in text and "row failed" in text
    assert "jane.doe" not in text and "9876543210" not in text and "HTTP Request" not in text
