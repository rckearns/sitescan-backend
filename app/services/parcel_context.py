"""What the parcel analysis knows beyond the assessor's numbers.

- The last deed (parcels.last_sale): a recent real purchase is the current owner's land
  basis, and says the owner already controls the site.
- A project filed for the parcel: the GC pipeline project keyed BOARD:<TMS> (BAR, Planning,
  TRC agenda items and admin research notes). When there is one, the analysis prices that
  project as filed instead of only hypothetical uses.

`inputs_key` fingerprints both, so a stored analysis is regenerated when either changes
(a new filing, a note with updated design numbers, a new sale) and not otherwise. It is ""
when there is neither, which is what analyses stored before this existed carry.
"""
from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from typing import Optional

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.database import PipelineEventRow, PipelineProject
from app.services.parcels import last_sale

PROJECT_TEXT_LIMIT = 5000
EVENT_TEXT_LIMIT = 2500   # a packet item carries the submittal's data block (~1,500 characters)
MAX_EVENTS = 12

_SOURCE_NAMES = {"board": "City board agenda", "intel": "Research note", "deed": "County deed"}


@dataclass
class ParcelContext:
    sale: Optional[dict] = None     # {"price", "date", "deed"}
    project: str = ""               # the filed project, as text for the prompt
    project_key: str = ""
    project_title: str = ""
    owner: str = ""                 # an admin's owner and notes (parcel_edits.owner_context)

    @property
    def inputs_key(self) -> str:
        if not self.sale and not self.project and not self.owner:
            return ""
        sale = f"{self.sale['price']:.0f}|{self.sale['date']}" if self.sale else ""
        # The owner part is added only when present, so keys made before it existed still match.
        owner = f"\n{self.owner}" if self.owner else ""
        return hashlib.sha1(f"{sale}\n{self.project}{owner}".encode()).hexdigest()[:16]


def tms_digits(tms) -> str:
    return re.sub(r"\D", "", str(tms or ""))


def project_text(project: PipelineProject, events: list) -> str:
    """The filed project from its documents and notes, newest first. Built only from stored
    events (not the AI summary), so it changes only when a filing or note does."""
    lines = [f"Project on file: {project.title or project.project_key}"]
    if project.owner:
        lines.append(f"Applicant/owner per filings: {project.owner}")
    if project.current_stage:
        lines.append(f"Approval stage: {project.current_stage}")
    if project.estimate and project.estimate_basis == "stated":
        lines.append(f"Stated construction budget: ${project.estimate:,.0f}")
    lines.append("Filings and research notes, newest first:")
    dated = sorted(events, key=lambda e: (e.event_date is not None, e.event_date), reverse=True)
    for e in dated[:MAX_EVENTS]:
        when = e.event_date.date().isoformat() if e.event_date else "undated"
        body = re.sub(r"\s+", " ", e.text or "").strip()[:EVENT_TEXT_LIMIT]
        lines.append(f"- {when} | {_SOURCE_NAMES.get(e.source, e.source)} | {e.title}" + (f"\n  {body}" if body else ""))
    return "\n".join(lines)[:PROJECT_TEXT_LIMIT]


async def load_contexts(db: AsyncSession, parcels: list[dict]) -> dict[str, ParcelContext]:
    """ParcelContext for each parcel (dicts of county properties), by TMS."""
    from app.services.parcel_edits import load_parcel_edits, owner_context
    by_key = {f"BOARD:{tms_digits(p.get('TMS'))}": str(p.get("TMS")) for p in parcels if tms_digits(p.get("TMS"))}
    out = {str(p.get("TMS")): ParcelContext(sale=last_sale(p)) for p in parcels if p.get("TMS")}
    edits = await load_parcel_edits(db)
    for tms, ctx in out.items():
        ctx.owner = owner_context(edits.get(tms))
    if not by_key:
        return out
    projects = (await db.execute(
        select(PipelineProject).where(PipelineProject.project_key.in_(list(by_key)))
    )).scalars().all()
    if not projects:
        return out
    events = (await db.execute(
        select(PipelineEventRow).where(PipelineEventRow.project_id.in_([p.id for p in projects]))
    )).scalars().all()
    for project in projects:
        ctx = out[by_key[project.project_key]]
        ctx.project = project_text(project, [e for e in events if e.project_id == project.id])
        ctx.project_key = project.project_key
        ctx.project_title = project.title or ""
    return out


async def load_context(db: AsyncSession, parcel: dict) -> ParcelContext:
    return (await load_contexts(db, [parcel])).get(str(parcel.get("TMS")), ParcelContext(sale=last_sale(parcel)))
