"""Calendar: what's coming up, by date.

GET /calendar?start=YYYY-MM-DD&end=YYYY-MM-DD

- bid          deadlines of open bids (projects from the bid sources)
- solicitation deadlines stated in GC-pipeline documents (A/E, CM at Risk, design-build ads)
- hearing      City board meetings (BAR, Planning Commission, TRC, DRB) with their agenda
               items, highest-scoring first

The City posts an agenda about a week before its meeting, so hearings appear as agendas
are posted; meetings without a posted agenda aren't known yet.
"""
import re
from datetime import date, datetime, timedelta
from typing import Any, Optional

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth import get_current_user
from app.models.database import (
    BoardAgenda, BoardAgendaItem, PipelineEventRow, PipelineProject, Project, User, get_db,
)

router = APIRouter(prefix="/calendar", tags=["calendar"])

BID_SOURCES = ("sam-gov", "scbo", "charleston-city-bids")
BID_SOURCE_NAMES = {"sam-gov": "SAM.gov (federal)", "scbo": "SC Business Opportunities", "charleston-city-bids": "City of Charleston bids"}
BID_OPEN_STATUSES = ("Open", "Accepting Bids")
SOLICITATION_STAGES = {
    "ae-selection": "A/E selection", "cmr-solicitation": "CM at Risk", "design-build-solicitation": "Design-build",
    "bid": "Bid", "award": "Award",
}
MAX_DAYS = 400
ITEMS_PER_MEETING = 40


def _day(d: Optional[datetime]) -> Optional[str]:
    return d.date().isoformat() if d else None


def _time(d: Optional[datetime]) -> Optional[str]:
    """HH:MM when the source gave a time of day (midnight means date only)."""
    return d.strftime("%H:%M") if d and (d.hour or d.minute) else None


def _dedupe_key(day: str, title: str) -> tuple:
    return day, re.sub(r"[^a-z0-9]+", " ", (title or "").lower()).strip()[:60]


def _request_from_title(title: str, address: str) -> str:
    """A pipeline board event's title is "<board>: <address> - <request>"; the request part."""
    marker = f"{address} - "
    return title.split(marker, 1)[1] if address and marker in title else ""


def _scbo_in_charleston(p: Project) -> bool:
    """A state bid in the Charleston area: by place, by agency (MUSC, College of Charleston,
    The Citadel, ...) or by the agency code that starts its state project number."""
    from app.services.pipeline.scbo import CHARLESTON_AGENCIES_RE, CHARLESTON_AGENCY_CODES, CHARLESTON_PLACES_RE
    if (p.solicitation_number or "").upper()[:3] in CHARLESTON_AGENCY_CODES:
        return True
    return bool(CHARLESTON_AGENCIES_RE.search(f"{p.agency or ''} {p.title or ''}")
                or CHARLESTON_PLACES_RE.search(f"{p.location or ''} {p.title or ''}"))


def _board_name(code: str) -> str:
    from sitescan_boards import config
    return config.BOARDS.get(code, {}).get("name", code)


async def calendar_events(db: AsyncSession, start: date, end: date) -> list[dict[str, Any]]:
    lo = datetime(start.year, start.month, start.day)
    hi = datetime(end.year, end.month, end.day) + timedelta(days=1)
    events: list[dict[str, Any]] = []
    seen: set = set()

    # Open bids with a deadline in range.
    bids = (await db.execute(select(Project).where(
        Project.source_id.in_(BID_SOURCES), Project.is_active == True,  # noqa: E712
        Project.status.in_(BID_OPEN_STATUSES), Project.deadline >= lo, Project.deadline < hi,
    ))).scalars().all()
    for p in bids:
        if p.source_id == "scbo" and not _scbo_in_charleston(p):
            continue                      # SCBO is statewide; the calendar is for this market
        day = _day(p.deadline)
        seen.add(_dedupe_key(day, p.title))
        events.append({
            "id": f"bid-{p.id}", "kind": "bid", "date": day, "time": _time(p.deadline),
            "title": p.title, "subtitle": " · ".join(x for x in (p.agency, BID_SOURCE_NAMES.get(p.source_id, p.source_id)) if x),
            "location": p.location or "", "value": p.value, "url": p.source_url or "",
            "solicitation_number": p.solicitation_number or "",
        })

    # Deadlines stated in pipeline documents (skipping ones already listed as a bid).
    rows = (await db.execute(
        select(PipelineEventRow, PipelineProject)
        .join(PipelineProject, PipelineProject.id == PipelineEventRow.project_id)
        .where(PipelineEventRow.deadline >= lo, PipelineEventRow.deadline < hi)
    )).all()
    for e, project in rows:
        day = _day(e.deadline)
        key = _dedupe_key(day, e.title)
        if key in seen:
            continue
        seen.add(key)
        events.append({
            "id": f"sol-{e.id}", "kind": "solicitation", "date": day, "time": _time(e.deadline),
            "title": project.title or e.title,
            "subtitle": " · ".join(x for x in (SOLICITATION_STAGES.get(e.stage, ""), project.owner, e.title if e.title != project.title else "") if x),
            "location": project.city or e.location or "", "value": project.estimate, "url": e.source_url or "",
            "pipeline_project_id": project.id, "stage": e.stage,
        })

    # Board meetings, each with its agenda items.
    agendas = (await db.execute(select(BoardAgenda).where(
        BoardAgenda.meeting_date >= lo, BoardAgenda.meeting_date < hi))).scalars().all()
    if agendas:
        items = (await db.execute(select(BoardAgendaItem).where(
            BoardAgendaItem.agenda_id.in_([a.id for a in agendas])))).scalars().all()
        by_agenda: dict[int, list] = {}
        for it in items:
            by_agenda.setdefault(it.agenda_id, []).append(it)
        # A meeting whose "agenda" is the full packet has no parsed items here; the GC
        # pipeline reads those, so take its events for the same agenda.
        packet_ids = [a.external_id for a in agendas if not by_agenda.get(a.id)]
        pipeline_items: dict[str, list] = {}
        if packet_ids:
            board_rows = (await db.execute(select(PipelineEventRow).where(
                PipelineEventRow.source == "board", PipelineEventRow.event_date >= lo,
                PipelineEventRow.event_date < hi))).scalars().all()
            for e in board_rows:
                pipeline_items.setdefault((e.extra or {}).get("agenda_id", ""), []).append(e)
        for a in agendas:
            name = _board_name(a.board_code)
            listed = sorted(by_agenda.get(a.id, []), key=lambda it: (-(it.score or 0), it.item_number or 0))
            out_items = [{
                "address": it.address or "", "request": (it.request_text or "")[:300], "case_number": it.case_number or "",
                "stage": it.stage or "", "score": it.score or 0, "applicant": it.applicant or it.owner or "",
            } for it in listed[:ITEMS_PER_MEETING]]
            if not out_items:
                out_items = [{
                    "address": e.address or "", "request": _request_from_title(e.title or "", e.address or "")[:300],
                    "case_number": (e.extra or {}).get("case_number", ""), "stage": (e.extra or {}).get("stage_label", ""),
                    "score": (e.extra or {}).get("score", 0), "applicant": (e.extra or {}).get("applicant", ""),
                } for e in sorted(pipeline_items.get(a.external_id, []), key=lambda e: -((e.extra or {}).get("score") or 0))]
            n = len(listed) or len(out_items) or a.item_count or 0
            events.append({
                "id": f"hearing-{a.id}", "kind": "hearing", "date": _day(a.meeting_date), "time": _time(a.meeting_date),
                "title": f"{name} meeting", "subtitle": f"{n} agenda item{'' if n == 1 else 's'}" if n else "Agenda posted",
                "location": "Charleston", "value": None, "url": a.pdf_url or "", "board": a.board_code, "items": out_items,
            })

    events.sort(key=lambda e: (e["date"], e["time"] or "99:99", e["kind"], e["title"]))
    return events


@router.get("")
async def calendar(
    start: date = Query(..., description="First day, YYYY-MM-DD"),
    end: date = Query(..., description="Last day, YYYY-MM-DD"),
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """Bid deadlines, solicitation deadlines and board meetings between two dates."""
    if end < start or (end - start).days > MAX_DAYS:
        raise HTTPException(status_code=422, detail=f"Choose a range of up to {MAX_DAYS} days")
    events = await calendar_events(db, start, end)
    counts: dict[str, int] = {}
    for e in events:
        counts[e["kind"]] = counts.get(e["kind"], 0) + 1
    return {"start": start.isoformat(), "end": end.isoformat(), "events": events, "counts": counts}
