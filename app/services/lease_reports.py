"""Read a commercial broker's market report and pull out renovation leads.

Brokers (CBRE, Avison Young, Colliers, Lee & Associates, Cushman & Wakefield) publish
quarterly market reports as public PDFs. They name notable leases, move-outs, sublease
space and repositionings: each one is interior construction for somebody. An admin gives
a report (link, PDF or pasted text); the AI lists the property-level items it names; the
admin reviews the list and adds the ones worth tracking to Commercial renovations.

Nothing is saved here: `extract_leads` only returns candidates.
"""
from __future__ import annotations

import base64
import ipaddress
import json
import logging
import re
import socket
from datetime import date
from typing import Any, Optional
from urllib.parse import urlparse

import anthropic
import httpx

from app.config import get_settings
from app.services.ai_text import response_text

logger = logging.getLogger("sitescan.lease_reports")

MAX_REPORT_BYTES = 25 * 1024 * 1024       # the API takes PDFs up to 32 MB per request
MAX_TEXT_CHARS = 400_000
MAX_TOKENS = 16000
FETCH_TIMEOUT = 40.0
MAX_REDIRECTS = 4
ATTEMPTS = 2
STATUSES = ("Upcoming vacancy", "Space available", "Sublease available", "Lease signed", "Renovation planned", "Sale")


class ReportError(Exception):
    """The report couldn't be fetched or read; the message is shown to the admin."""


SYSTEM_PROMPT = f"""You read commercial real estate market reports for a general contractor in
Charleston, SC who does commercial interior renovations and tenant upfits. From the report, list
every item about a SPECIFIC named property or space that signals construction work ahead:
- a tenant leaving, downsizing, or a block of space coming available (someone will refit it)
- a lease signed or a tenant moving in (a build-out follows)
- sublease space on the market
- a renovation, repositioning or conversion announced
- a building sale where the buyer plans to renovate or re-tenant

Leave out market-wide statistics (vacancy rates, absorption, average rents), new ground-up
construction with no tenant fit-out mentioned, and anything outside the Charleston area
(Charleston, Berkeley and Dorchester counties).

Respond with JSON only, exactly this shape:
{{
  "report": {{"firm": "broker or publisher", "title": "report title", "period": "e.g. Q2 2026"}},
  "jobs": [
    {{
      "title": "building or property name, with suite or floor if given",
      "address": "street address if stated, else empty string",
      "city": "city or submarket as written",
      "square_feet": number or null,
      "status": one of {json.dumps(list(STATUSES))},
      "expected_date": "YYYY-MM-DD" or null,
      "tenant": "tenant named, with (leaving) or (moving in) if clear, else empty string",
      "owner": "owner or landlord if stated, else empty string",
      "broker": "listing or leasing broker if stated, else empty string",
      "notes": "one or two sentences: what the report says and why it means work",
      "quote": "the sentence or table row from the report this comes from"
    }}
  ]
}}
Rules:
- Only what the report states. Use null or an empty string for anything it doesn't say; never
  guess an address, date, size or name.
- expected_date: a date the space becomes available or the tenant moves, only if the report gives
  one. For a quarter or month, use its first day. Otherwise null.
- One entry per property or space. If nothing in the report qualifies, return "jobs": [].
"""


def _is_public_host(host: str) -> bool:
    """False for localhost, private and link-local addresses: the server must not be made to
    fetch from inside its own network."""
    try:
        infos = socket.getaddrinfo(host, 443, type=socket.SOCK_STREAM)
    except socket.gaierror:
        return False
    return bool(infos) and all(ipaddress.ip_address(i[4][0]).is_global for i in infos)


def _html_to_text(html: str) -> str:
    html = re.sub(r"(?is)<(script|style|noscript)[^>]*>.*?</\1>", " ", html)
    text = re.sub(r"(?s)<[^>]+>", " ", html)
    return re.sub(r"[ \t\r\f\v]*\n\s*", "\n", re.sub(r"[ \t]+", " ", text)).strip()


async def fetch_report(url: str, client: Optional[httpx.AsyncClient] = None,
                       public_host=_is_public_host) -> tuple[Optional[bytes], str]:
    """Download a report. Returns (pdf bytes, "") for a PDF or (None, text) for a web page."""
    own = client is None
    client = client or httpx.AsyncClient(timeout=FETCH_TIMEOUT, follow_redirects=False,
                                         headers={"User-Agent": "Mozilla/5.0 (compatible; report reader)"})
    url = url.strip()
    try:
        # Redirects are followed by hand so every hop is checked, not just the first address.
        for _ in range(MAX_REDIRECTS + 1):
            parsed = urlparse(url)
            if parsed.scheme != "https" or not parsed.hostname:
                raise ReportError("Give a full https:// link to the report.")
            if not public_host(parsed.hostname):
                raise ReportError("That address can't be fetched.")
            resp = await client.get(url)
            if resp.status_code in (301, 302, 303, 307, 308) and resp.headers.get("location"):
                url = str(httpx.URL(url).join(resp.headers["location"]))
                continue
            break
        else:
            raise ReportError("The link redirects too many times.")
    except httpx.HTTPError as e:
        raise ReportError(f"Couldn't download the report ({type(e).__name__}). Download the PDF yourself and upload it instead.") from e
    finally:
        if own:
            await client.aclose()
    if resp.status_code != 200:
        raise ReportError(f"The site answered {resp.status_code}. Download the PDF yourself and upload it instead.")
    body = resp.content
    if len(body) > MAX_REPORT_BYTES:
        raise ReportError(f"The report is over {MAX_REPORT_BYTES // (1024 * 1024)} MB.")
    if body[:5].startswith(b"%PDF"):
        return body, ""
    text = _html_to_text(resp.text)
    if len(text) < 200:
        raise ReportError("That page has no readable report text. Download the PDF and upload it instead.")
    return None, text[:MAX_TEXT_CHARS]


def _clean_job(raw: Any) -> Optional[dict]:
    """One candidate in the shape of a hand-added job; None if it has no name."""
    if not isinstance(raw, dict):
        return None
    s = lambda k, n: str(raw.get(k) or "").strip()[:n]     # noqa: E731
    title = s("title", 500)
    if not title:
        return None
    try:
        sf = float(str(raw.get("square_feet")).replace(",", "")) if raw.get("square_feet") not in (None, "") else None
    except ValueError:
        sf = None
    when = s("expected_date", 10)
    try:
        when = date.fromisoformat(when).isoformat() if when else None
    except ValueError:
        when = None
    status = s("status", 80)
    return {
        "title": title, "address": s("address", 500), "city": s("city", 120), "square_feet": sf if sf and sf > 0 else None,
        "status": status if status in STATUSES else (status or "Upcoming vacancy"), "expected_date": when,
        "tenant": s("tenant", 255), "owner": s("owner", 255), "broker": s("broker", 255),
        "notes": s("notes", 2000), "quote": s("quote", 1000),
    }


def _parse(raw: str) -> dict:
    from app.services.parcel_analysis import _parse_json
    return _parse_json(raw)


async def extract_leads(*, pdf: Optional[bytes] = None, text: str = "", client: Optional[Any] = None) -> dict:
    """Ask the AI for the property-level items in a report. Returns
    {"report": {firm, title, period}, "jobs": [...]}. Raises ReportError."""
    from app.services.parcel_analysis import model_name
    if not pdf and not text.strip():
        raise ReportError("Give a link, a PDF or the report's text.")
    if pdf:
        if len(pdf) > MAX_REPORT_BYTES:
            raise ReportError(f"The PDF is over {MAX_REPORT_BYTES // (1024 * 1024)} MB.")
        if not pdf[:5].startswith(b"%PDF"):
            raise ReportError("That file isn't a PDF.")
        # The PDF itself, so tables and callouts keep their layout.
        content: list[dict] = [
            {"type": "document", "source": {"type": "base64", "media_type": "application/pdf",
                                            "data": base64.standard_b64encode(pdf).decode()}},
            {"type": "text", "text": "List the renovation leads in this market report."},
        ]
    else:
        content = [{"type": "text", "text": f"List the renovation leads in this market report.\n\n<report>\n{text[:MAX_TEXT_CHARS]}\n</report>"}]
    if client is None:
        key = get_settings().anthropic_api_key
        if not key:
            raise ReportError("AI isn't configured on this server (no Anthropic API key).")
        client = anthropic.AsyncAnthropic(api_key=key)
    last: Exception | None = None
    for attempt in range(1, ATTEMPTS + 1):
        try:
            message = await client.messages.create(
                model=model_name(), max_tokens=MAX_TOKENS, system=SYSTEM_PROMPT,
                messages=[{"role": "user", "content": content}],
            )
            data = _parse(response_text(message))
            break
        except json.JSONDecodeError as e:
            last = e
            logger.warning(f"Report extraction returned invalid JSON (attempt {attempt})")
        except Exception as e:      # API errors, refusals, truncation
            last = e
            logger.warning(f"Report extraction failed (attempt {attempt}): {type(e).__name__}: {e}")
    else:
        raise ReportError(f"The AI couldn't read the report: {str(last)[:200]}")
    report = data.get("report") if isinstance(data.get("report"), dict) else {}
    jobs = [j for j in (_clean_job(r) for r in (data.get("jobs") or [])) if j]
    return {"report": {k: str(report.get(k) or "").strip()[:200] for k in ("firm", "title", "period")}, "jobs": jobs}


def source_label(report: dict) -> str:
    """ "CBRE Charleston Office Figures Q2 2026" from the report's own header."""
    parts = [report.get("firm", ""), report.get("title", "")]
    period = report.get("period", "")
    label = " ".join(p for p in parts if p).strip()
    if period and period.lower() not in label.lower():
        label = f"{label} {period}".strip()
    return label[:255]
