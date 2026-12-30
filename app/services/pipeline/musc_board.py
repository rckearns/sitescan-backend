"""MUSC board of trustees minutes as a pipeline source.

MUSC and its hospital authority (MUHA, "MUSC Health") approve new leases,
property purchases, easements and mid-year capital budget changes at board
and Physical Facilities committee meetings, months before any buildout is
advertised on SCBO. Most of this work never becomes a state permanent
improvement project, so JBRC/SFAA packets do not carry it.

The minutes are PDFs linked from one page. Each is a run of numbered items:

    Item 11.   MUHA Lease(s) for Approval.
               Mrs. Barnes made a motion to approve the following MUHA leases:
               • New lease for 2,420 square feet of clinical space located at
                 1291 Folly Road, Suite 17, in Charleston for MUSC Therapeutics
                 Services – ... The lease term is seven years totaling $763,006.32.
               Board Action: ...

This module finds the minutes, pulls the lease / property / easement /
budget entries, keeps the Charleston-area ones and returns PipelineEvents.
Lease renewals are left out (no new space). It never writes to the database.
"""

import asyncio
import logging
import re
from datetime import date
from typing import Callable, List, Optional, Sequence, Tuple
from urllib.parse import urljoin

import httpx

from app.services.pipeline.events import PipelineEvent
from app.services.proxy import proxied
from app.services.pipeline.scbo import CHARLESTON_PLACES_RE
from app.services.pipeline.state_approvals import (
    REQUEST_DELAY_SECONDS, TEXT_LIMIT, USER_AGENT, _download, _quote_url, _soup,
    parse_meeting_date, pdf_text_pages,
)

logger = logging.getLogger(__name__)

SOURCE = "musc-board"
MEETINGS_URL = "https://www.musc.edu/about/leadership/trustees/meetings"

# (url, meeting_date, title)
DocumentRef = Tuple[str, date, str]

_SKIP_DOC_RE = re.compile(r"compensation|presidential|search[\s_%20-]*committee", re.IGNORECASE)
_MINUTES_LINK_RE = re.compile(r"minutes|/asset/", re.IGNORECASE)


def parse_meetings_index(html: str, base_url: str = MEETINGS_URL) -> List[DocumentRef]:
    """Board and facilities-committee minutes links, newest first.

    Link text is the meeting date ("February 13, 2026"); the file name says
    which body met. Compensation and presidential-search minutes are skipped.
    """
    out: List[DocumentRef] = []
    seen = set()
    for a in _soup(html).find_all("a", href=True):
        href = a["href"].strip()
        if not _MINUTES_LINK_RE.search(href) or _SKIP_DOC_RE.search(href):
            continue
        if "minutes" not in href.lower():
            continue
        meeting = parse_meeting_date(" ".join(a.get_text(" ").split()))
        if not meeting:
            continue
        url = _quote_url(urljoin(base_url, href))
        if url in seen:
            continue
        seen.add(url)
        name = re.sub(r"[_\-]+|%20", " ", href.split("?")[0].rsplit("/", 1)[-1])
        out.append((url, meeting, " ".join(name.split())[:120]))
    out.sort(key=lambda d: d[1], reverse=True)
    return out


# --- item extraction --------------------------------------------------------

_ITEM_RE = re.compile(r"(?m)^[ \t]*Item\s+\d+\.[ \t]+")
_ITEM_TITLE_RE = re.compile(
    r"lease|easement|property|acquisition|realignment|reprioriti[sz]ation|capital\s+re", re.IGNORECASE)
_BULLET_RE = re.compile(r"(?m)^[ \t]*[•·▪●◦\uf0b7][ \t]*")
_END_RE = re.compile(
    r"(?im)^[ \t]*(?:board\s+action|committee\s+action|recommendation(?:\s+of\s+\w+)?)\s*:")
_FUNDING_RE = re.compile(r"funding\s+source", re.IGNORECASE)
_MONEY_RE = re.compile(r"\$\s?([\d,]+(?:\.\d+)?)(\s?(?:million|M)\b)?")
_SQFT_RE = re.compile(r"([\d,]{3,})\s+(?:rentable\s+)?square\s+feet", re.IGNORECASE)
_ADDRESS_RE = re.compile(
    r"\b(\d{1,5}(?:\s*,\s*\d{1,5})*(?:,?\s+and\s+\d{1,5})?\s+(?:[A-Z][\w.'’]*\s+){1,4}"
    r"(?:Street|Road|Drive|Boulevard|Avenue|Court|Highway|Lane|Way|Parkway|Place)\b"
    r"(?:,?\s+Suite\s+[\w-]+)?)")
_CAMPUS_RE = re.compile(
    r"ashley\s+river\s+tower|\bART\b|shawn\s+jenkins|\bSJCH\b|main\s+hospital|rutledge\s+tower|"
    r"university\s+hospital|hollings|main\s+campus|\bCEP\b|peninsula|west\s+ashley|nexton",
    re.IGNORECASE)
_BUILD_RE = re.compile(
    r"construction|upfit|up-fit|renovat|expansion|replacement|upgrade|improvement|build|"
    r"boiler|roof|generator|power|hvac|chiller|elevator|demolition", re.IGNORECASE)


def _squash(text: str) -> str:
    return re.sub(r"\s+", " ", text or "").strip()


def _kind(item_title: str, text: str) -> str:
    title, head = item_title.lower(), text[:160].lower()
    if "easement" in title:
        return "easement"
    if "acquisition" in title or "propert" in title:
        return "acquisition"
    if "lease" in title:
        return "lease-renewal" if re.search(r"renew|extension|extend", head) else "lease"
    return "budget"


def extract_items(text: str) -> List[dict]:
    """Lease / property / easement / budget entries from one minutes document.

    One entry per bullet under a relevant item; an item with no bullets gives
    one entry from its body. Each: {item_title, kind, text}.
    """
    out: List[dict] = []
    parts = _ITEM_RE.split(text or "")
    for part in parts[1:]:
        first, _, body = part.partition("\n")
        item_title = _squash(first)
        if not _ITEM_TITLE_RE.search(item_title):
            continue
        end = _END_RE.search(body)
        if end:
            body = body[:end.start()]
        bullets = _BULLET_RE.split(body)
        entries = [_squash(b.split("\n\n")[0] if "\n\n" in b.strip() else b) for b in bullets[1:]]
        if not entries:
            whole = _squash(body)
            # "Mr. X requested approval of a lease for ..." -> start at what is being approved
            m = re.search(r"\b(?:a|an|the)\s+(?:new\s+)?(?:lease|easement|purchase|acquisition)\b.*", whole,
                          re.IGNORECASE)
            entries = [m.group(0)] if m else []
        for entry in entries:
            if len(entry) < 25:
                continue
            out.append({"item_title": item_title, "kind": _kind(item_title, entry), "text": entry})
    return out


def _place_text(item: dict) -> str:
    """The part of an entry that says where the work is (not where the money comes from)."""
    text = item["text"]
    if item["kind"] == "budget":
        m = _FUNDING_RE.search(text)
        if m:
            text = text[:m.start()]
    return text


def is_charleston_item(item: dict) -> bool:
    text = _place_text(item)
    return bool(CHARLESTON_PLACES_RE.search(text) or _CAMPUS_RE.search(text))


def is_lead(item: dict) -> bool:
    """Worth a pipeline entry: new space, a purchase, an easement, or funded building work."""
    if item["kind"] == "lease-renewal":
        return False
    if item["kind"] == "lease" and re.search(r"parking\s+spaces", item["text"], re.IGNORECASE):
        return False
    if item["kind"] == "budget":
        return bool(_BUILD_RE.search(_place_text(item)))
    return True


def _slug(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-")[:80]


def _first_amount(text: str) -> Optional[float]:
    m = _MONEY_RE.search(text)
    if not m:
        return None
    try:
        value = float(m.group(1).replace(",", ""))
    except ValueError:
        return None
    return value * 1_000_000 if m.group(2) else value


_KIND_LABELS = {"lease": "New lease", "acquisition": "Property purchase",
                "easement": "Easement", "budget": "Capital budget"}


_LEAD_IN_RE = re.compile(
    r"^(?:a\s+|an\s+|the\s+)?(?:new\s+)?(?:lease|easement|property)\s*,?\s*(?:located\s+at|for|of|at)?\s*"
    r"(?:approximately\s+)?", re.IGNORECASE)


def item_to_event(item: dict, url: str, meeting_date: date, doc_title: str = "") -> PipelineEvent:
    text = item["text"]
    kind = item["kind"]
    hospital = bool(re.search(r"MUHA|MUSC\s+Health|\bSJCH\b|Shawn\s+Jenkins|Ashley\s+River\s+Tower",
                              item["item_title"] + " " + text[:200])
                    or (kind == "budget" and "MUHA" in doc_title.upper()))
    owner = "MUSC Health (Medical University Hospital Authority)" if hospital else "Medical University of South Carolina"
    addr = _ADDRESS_RE.search(text)
    address = _squash(addr.group(1)) if addr else ""
    place = CHARLESTON_PLACES_RE.search(_place_text(item))
    sqft = _SQFT_RE.search(text)

    headline = re.split(r"(?<=[a-z0-9)])\.\s+(?=[A-Z])", text, maxsplit=1)[0].rstrip(".")
    if kind == "budget":
        headline = re.split(r"\s+Request\s+to\b", headline, maxsplit=1)[0]
    if kind != "budget":
        headline = _LEAD_IN_RE.sub("", headline, count=1)
    title = f"MUSC{' Health' if hospital else ''} – {_KIND_LABELS[kind]}: {headline}"[:300]

    # The same approval appears in the committee minutes, the board minutes and the
    # committee minutes attached to the board minutes: one id for all three.
    ident = _slug(address or headline)
    lines = [
        f"MUSC board of trustees minutes, meeting of {meeting_date.isoformat()}",
        f"Item: {item['item_title']}",
        text,
    ]
    if kind == "lease":
        lines.append("Context: this is approval of a lease for new space, not a construction contract. "
                     "Any interior buildout would be designed and bid later.")
    return PipelineEvent(
        source=SOURCE,
        external_id=f"{SOURCE}:{kind}:{ident}",
        project_key=f"MUSC:{ident}",
        title=title,
        source_url=url,
        event_date=meeting_date,
        stage="land" if kind == "acquisition" else "other",
        owner=owner,
        estimate=_first_amount(text) if kind == "budget" else None,
        location=place.group(0).title() if place else "Charleston",
        address=address,
        text="\n".join(lines)[:TEXT_LIMIT],
        extra={
            "kind": kind,
            "item_title": item["item_title"],
            "square_feet": int(sqft.group(1).replace(",", "")) if sqft else None,
            "stated_amount": _first_amount(text),
        },
    )


def events_from_pages(text_pages: Sequence[str], url: str, meeting_date: date,
                      doc_title: str = "") -> List[PipelineEvent]:
    seen = set()
    out: List[PipelineEvent] = []
    for item in extract_items("\n".join(text_pages)):
        if not is_lead(item) or not is_charleston_item(item):
            continue
        ev = item_to_event(item, url, meeting_date, doc_title)
        if ev.external_id in seen:
            continue
        seen.add(ev.external_id)
        out.append(ev)
    return out


def parse_document(pdf_bytes: bytes, url: str, meeting_date: date, doc_title: str = "") -> List[PipelineEvent]:
    return events_from_pages(pdf_text_pages(pdf_bytes), url, meeting_date, doc_title)


# --- orchestration ------------------------------------------------------------

async def fetch_musc_board_events(
    since: date,
    client: Optional[httpx.AsyncClient] = None,
    skip_urls: Optional[set] = None,
    on_document: Optional[Callable[[str, str, date, int], None]] = None,
) -> List[PipelineEvent]:
    """Minutes dated on/after ``since`` -> Charleston-area events, oldest meeting first.

    Documents in ``skip_urls`` were read on an earlier run and are not downloaded
    again; ``on_document(source, url, date, n_events)`` is called for each one read.
    A failure on one document is logged and skipped.
    """
    own_client = client is None
    if own_client:
        client = httpx.AsyncClient(timeout=httpx.Timeout(30.0, read=120.0), follow_redirects=True)
    events: List[PipelineEvent] = []
    seen = set()
    try:
        try:
            resp = await client.get(MEETINGS_URL, headers={"User-Agent": USER_AGENT})
            resp.raise_for_status()
        except (httpx.TimeoutException, httpx.ConnectError):
            resp = await proxied(client, "GET", MEETINGS_URL)
        docs = [d for d in parse_meetings_index(resp.text)
                if d[1] >= since and d[0] not in (skip_urls or ())]
        docs.sort(key=lambda d: d[1])
        for n, (url, meeting, title) in enumerate(docs):
            if n:
                await asyncio.sleep(REQUEST_DELAY_SECONDS)
            try:
                pdf = await _download(client, url)
                parsed = await asyncio.to_thread(parse_document, pdf, url, meeting, title)
                fresh = [e for e in parsed if e.external_id not in seen]
                seen.update(e.external_id for e in fresh)
                logger.info("musc-board %s (%s): %d Charleston events", meeting, title, len(fresh))
                events.extend(fresh)
                if on_document:
                    on_document(SOURCE, url, meeting, len(fresh))
            except Exception as exc:  # noqa: BLE001 - one bad document shouldn't stop the run
                logger.warning("musc-board document %s failed: %s", url, exc)
    finally:
        if own_client:
            await client.aclose()
    return events
