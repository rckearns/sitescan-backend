"""Commercial renovations: a GC category for alteration, addition and upfit work.

Two sources, merged into one list:
- permits   City of Charleston building permits whose type and work class match the rules
            (by default "Building Commercial" + Alteration/Addition), valued at or above the
            minimum, issued within the look-back window. Phase permits on one site are one job.
- pipeline  GC-pipeline projects whose documents use a renovation word.

Admins can edit the rules and each entry (title, value, status, notes, hide); everyone
sees the result.

GET    /renovations                 the list, the rules and the options to choose from
PUT    /renovations/rules           change the rules (admin)
DELETE /renovations/rules           back to the defaults (admin)
PUT    /renovations/items/{key}     edit an entry (admin)
DELETE /renovations/items/{key}     undo the edits to an entry (admin)
POST   /renovations/manual          add a job by hand, e.g. from a broker report (admin)
PUT    /renovations/manual/{id}     change it (admin)
DELETE /renovations/manual/{id}     delete it (admin)
POST   /renovations/import          read a broker's market report into candidate jobs (admin; saves nothing)
POST   /renovations/manual/batch    add several reviewed candidates at once (admin)
"""
import re
from datetime import date, datetime, timedelta
from typing import Any, Optional

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.auth import get_current_user, is_admin, require_admin
from app.models.database import (
    AppSetting, PipelineProject, Project, RenovationEdit, RenovationLead, User, get_db,
)

router = APIRouter(prefix="/renovations", tags=["renovations"])

RULES_KEY = "renovation-rules"
PERMIT_SOURCE = "charleston-permits"
PERMIT_TYPES = ["Building Commercial", "Building Multi-Family"]
WORK_CLASSES = ["Alteration", "Addition"]
DEFAULT_RULES: dict[str, Any] = {
    "min_value": 250_000,
    "max_age_days": 730,
    "permit_types": ["Building Commercial"],
    "work_classes": ["Alteration", "Addition"],
    "include_pipeline": True,
    "keywords": ["renovation", "renovate", "upfit", "alteration", "remodel", "rehabilitation", "restoration",
                 "retrofit", "tenant improvement", "repair", "replacement", "upgrade"],
    "exclude_keywords": [],
}
_KEY_RE = re.compile(r"^(permit|pipeline):\d+$")


class RulesIn(BaseModel):
    min_value: float = Field(DEFAULT_RULES["min_value"], ge=0, le=1e10)
    max_age_days: int = Field(DEFAULT_RULES["max_age_days"], ge=30, le=3650)
    permit_types: list[str] = Field(default_factory=lambda: list(DEFAULT_RULES["permit_types"]), max_length=10)
    work_classes: list[str] = Field(default_factory=lambda: list(DEFAULT_RULES["work_classes"]), max_length=10)
    include_pipeline: bool = True
    keywords: list[str] = Field(default_factory=lambda: list(DEFAULT_RULES["keywords"]), max_length=60)
    exclude_keywords: list[str] = Field(default_factory=list, max_length=60)


class ItemEditIn(BaseModel):
    """Fields left out are unchanged. title/status "" and value null go back to the entry's own."""
    title: Optional[str] = Field(None, max_length=500)
    value: Optional[float] = Field(None, ge=0, le=1e11)
    status: Optional[str] = Field(None, max_length=80)
    notes: Optional[str] = Field(None, max_length=10_000)
    hidden: Optional[bool] = None


class LeadIn(BaseModel):
    """A hand-added job. Only the name is required."""
    title: str = Field(..., min_length=1, max_length=500, description="Property or project name")
    address: str = Field("", max_length=500)
    city: str = Field("", max_length=120)
    square_feet: Optional[float] = Field(None, ge=0, le=1e8)
    value: Optional[float] = Field(None, ge=0, le=1e11)
    status: str = Field("", max_length=80)
    expected_date: Optional[date] = Field(None, description="Vacancy date or expected start")
    owner: str = Field("", max_length=255)
    tenant: str = Field("", max_length=255)
    broker: str = Field("", max_length=255)
    source: str = Field("", max_length=255, description='Where it came from, e.g. "CBRE Q4 2026 office report"')
    source_url: str = Field("", max_length=1000)
    notes: str = Field("", max_length=10_000)


def lead_item(r: RenovationLead) -> dict:
    """A hand-added job in the list's shape."""
    when = r.expected_date.date().isoformat() if r.expected_date else None
    return {
        "key": f"manual:{r.id}", "kind": "manual", "lead_id": r.id, "title": r.title, "description": "",
        "address": r.address or "", "city": r.city or "", "value": r.value, "status": r.status or "",
        "date": when or (r.created_at.date().isoformat() if r.created_at else None), "last_date": when,
        "expected_date": when, "permit_type": "", "work_class": "", "permit_number": "", "permit_count": 0,
        "contractors": [], "owner": r.owner or "", "tenant": r.tenant or "", "broker": r.broker or "",
        "source": r.source or "", "stage": "", "square_feet": r.square_feet, "latitude": None, "longitude": None,
        "source_url": r.source_url or "", "notes": r.notes or "", "hidden": False, "edited": False,
        "updated_by": r.updated_by or "", "updated_at": r.updated_at.isoformat() if r.updated_at else None,
    }


def _words(words: list[str]) -> list[str]:
    return [w.strip().lower() for w in words if w and w.strip()]


def _matcher(words: list[str]):
    words = _words(words)
    if not words:
        return None
    return re.compile("|".join(re.escape(w) for w in sorted(words, key=len, reverse=True)), re.IGNORECASE)


async def load_rules(db: AsyncSession) -> dict[str, Any]:
    row = await db.get(AppSetting, RULES_KEY)
    return {**DEFAULT_RULES, **(row.value if row and isinstance(row.value, dict) else {})}


def permit_items(permits: list, rules: dict) -> list[dict]:
    """Renovation jobs among the given permits (phase permits on one site grouped)."""
    from app.services.contractor_match import group_jobs
    types = {t.lower() for t in rules["permit_types"]}
    classes = {c.lower() for c in rules["work_classes"]}
    exclude = _matcher(rules["exclude_keywords"])
    matching = []
    for p in permits:
        raw = p.raw_data if isinstance(p.raw_data, dict) else {}
        if str(raw.get("PERMIT_TYPE") or "").strip().lower() not in types:
            continue
        if str(raw.get("WORK_CLASS") or "").strip().lower() not in classes:
            continue
        if exclude and exclude.search(f"{p.title or ''} {p.description or ''}"):
            continue
        matching.append(p)
    out = []
    for job in group_jobs(matching):
        if job.value < rules["min_value"]:
            continue
        main = max(job.permits, key=lambda p: p.value or 0)
        raw = main.raw_data if isinstance(main.raw_data, dict) else {}
        out.append({
            "key": f"permit:{job.id}", "kind": "permit",
            "title": (raw.get("PROJECT") or "").strip() or job.address or job.title,
            "description": (main.description or "")[:600],
            "address": job.address, "city": "Charleston", "value": job.value,
            "status": getattr(main, "status", "") or "",
            "date": job.first_date.isoformat() if job.first_date else None,
            "last_date": job.last_date.isoformat() if job.last_date else None,
            "permit_type": raw.get("PERMIT_TYPE") or "", "work_class": raw.get("WORK_CLASS") or "",
            "permit_number": job.permit_number, "permit_count": len(job.permits),
            "contractors": sorted(job.names.values()), "owner": "", "stage": "",
            "square_feet": raw.get("SQUARE_FEET") or None,
            "latitude": job.latitude, "longitude": job.longitude, "source_url": job.source_url,
        })
    return out


def pipeline_items(projects: list, rules: dict) -> list[dict]:
    """Pipeline projects whose title, summary or documents use a renovation word."""
    include, exclude = _matcher(rules["keywords"]), _matcher(rules["exclude_keywords"])
    if not include:
        return []
    out = []
    for p in projects:
        if p.in_charleston_area is False:
            continue
        text = " ".join([p.title or "", p.summary or "", p.construction_reason or "", *[e.title or "" for e in p.events]])
        hit = include.search(text)
        if not hit or (exclude and exclude.search(text)):
            continue
        if p.estimate and p.estimate < rules["min_value"]:
            continue
        urls = [e.source_url for e in sorted(p.events, key=lambda e: (e.event_date is None, e.event_date)) if e.source_url]
        out.append({
            "key": f"pipeline:{p.id}", "kind": "pipeline", "title": p.title or p.project_key,
            "description": (p.summary or "")[:600], "address": p.address or "", "city": p.city or "",
            "value": p.estimate, "status": p.current_stage or "",
            "date": p.first_event_date.isoformat() if p.first_event_date else None,
            "last_date": p.last_event_date.isoformat() if p.last_event_date else None,
            "permit_type": "", "work_class": hit.group(0).lower(), "permit_number": p.pip_number or "",
            "permit_count": 0, "contractors": [], "owner": p.owner or "", "stage": p.current_stage or "",
            "square_feet": None, "latitude": None, "longitude": None, "source_url": urls[-1] if urls else "",
            "next_deadline": p.next_deadline.isoformat() if p.next_deadline else None,
            "delivery_method": p.delivery_method or "", "pipeline_project_id": p.id,
        })
    return out


def apply_item_edits(items: list[dict], edits: dict[str, RenovationEdit], include_hidden: bool = False) -> tuple[list[dict], int]:
    out, hidden = [], 0
    for it in items:
        e = edits.get(it["key"])
        it["notes"], it["hidden"], it["edited"] = "", False, False
        if e:
            it["original"] = {"title": it["title"], "value": it["value"], "status": it["status"]}
            it["title"] = e.title or it["title"]
            it["value"] = e.value if e.value is not None else it["value"]
            it["status"] = e.status or it["status"]
            it["notes"], it["hidden"], it["edited"] = e.notes or "", bool(e.hidden), True
            it["updated_by"] = e.updated_by or ""
            it["updated_at"] = e.updated_at.isoformat() if e.updated_at else None
        if it["hidden"]:
            hidden += 1
            if not include_hidden:
                continue
        out.append(it)
    out.sort(key=lambda i: (i["last_date"] or i["date"] or "", i["value"] or 0), reverse=True)
    return out, hidden


@router.get("")
async def list_renovations(
    include_hidden: bool = Query(False, description="Also return entries an admin hid (admins only)"),
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """Commercial renovation jobs from permits and the GC pipeline, newest first."""
    rules = await load_rules(db)
    cutoff = datetime.utcnow() - timedelta(days=rules["max_age_days"])
    permits = (await db.execute(select(Project).where(
        Project.source_id == PERMIT_SOURCE, Project.posted_date >= cutoff, Project.value > 0,
        Project.category.notin_(["residential", "trade-permit"]),
    ))).scalars().all()
    items = permit_items(permits, rules)
    if rules["include_pipeline"]:
        projects = (await db.execute(
            select(PipelineProject).options(selectinload(PipelineProject.events))
            .where(PipelineProject.last_event_date >= cutoff)
        )).scalars().all()
        items += pipeline_items(projects, rules)
    edits = {e.key: e for e in (await db.execute(select(RenovationEdit))).scalars().all()}
    items, hidden = apply_item_edits(items, edits, include_hidden and is_admin(user))
    # Jobs added by hand are always listed; the rules only pick from scraped data.
    leads = (await db.execute(select(RenovationLead))).scalars().all()
    items = [lead_item(r) for r in leads] + items
    items.sort(key=lambda i: (i["last_date"] or i["date"] or "", i["value"] or 0), reverse=True)
    return {
        "items": items, "hidden_count": hidden, "rules": rules, "defaults": DEFAULT_RULES,
        "options": {"permit_types": PERMIT_TYPES, "work_classes": WORK_CLASSES},
        "counts": {"permit": sum(1 for i in items if i["kind"] == "permit"),
                   "pipeline": sum(1 for i in items if i["kind"] == "pipeline"),
                   "manual": sum(1 for i in items if i["kind"] == "manual")},
    }


@router.put("/rules")
async def save_rules(body: RulesIn, admin: User = Depends(require_admin), db: AsyncSession = Depends(get_db)):
    """Change what counts as a commercial renovation. Applies to everyone."""
    value = body.model_dump()
    value["keywords"], value["exclude_keywords"] = _words(value["keywords"]), _words(value["exclude_keywords"])
    row = await db.get(AppSetting, RULES_KEY)
    if row is None:
        row = AppSetting(key=RULES_KEY, value=value)
        db.add(row)
    row.value, row.updated_at, row.updated_by = value, datetime.utcnow(), admin.email[:255]
    await db.commit()
    return {**DEFAULT_RULES, **value}


@router.delete("/rules")
async def reset_rules(_admin: User = Depends(require_admin), db: AsyncSession = Depends(get_db)):
    row = await db.get(AppSetting, RULES_KEY)
    if row is not None:
        await db.delete(row)
        await db.commit()
    return DEFAULT_RULES


@router.put("/items/{key}")
async def edit_item(key: str, body: ItemEditIn, admin: User = Depends(require_admin), db: AsyncSession = Depends(get_db)):
    """Change an entry's title, value, status or notes, or hide it."""
    if not _KEY_RE.match(key):
        raise HTTPException(status_code=422, detail="Unknown entry")
    row = (await db.execute(select(RenovationEdit).where(RenovationEdit.key == key))).scalars().first()
    if row is None:
        row = RenovationEdit(key=key, title="", status="", notes="", hidden=False)
        db.add(row)
    data = body.model_dump(exclude_unset=True)
    for f in ("title", "status", "notes"):
        if f in data:
            setattr(row, f, (data[f] or "").strip())
    if "value" in data:
        row.value = data["value"]
    if data.get("hidden") is not None:
        row.hidden = data["hidden"]
    row.updated_at, row.updated_by = datetime.utcnow(), admin.email[:255]
    await db.commit()
    return {"key": key, "title": row.title, "value": row.value, "status": row.status, "notes": row.notes, "hidden": bool(row.hidden)}


@router.delete("/items/{key}", status_code=204)
async def reset_item(key: str, _admin: User = Depends(require_admin), db: AsyncSession = Depends(get_db)):
    row = (await db.execute(select(RenovationEdit).where(RenovationEdit.key == key))).scalars().first()
    if row is None:
        raise HTTPException(status_code=404, detail="No edits to this entry")
    await db.delete(row)
    await db.commit()


# ─── Jobs added by hand ──────────────────────────────────────────────────────

def _fill(row: RenovationLead, body: LeadIn, by: str) -> None:
    data = body.model_dump()
    when = data.pop("expected_date")
    for k, v in data.items():
        setattr(row, k, v.strip() if isinstance(v, str) else v)
    row.expected_date = datetime(when.year, when.month, when.day) if when else None
    row.updated_at, row.updated_by = datetime.utcnow(), by[:255]


@router.post("/manual", status_code=201)
async def add_lead(body: LeadIn, admin: User = Depends(require_admin), db: AsyncSession = Depends(get_db)):
    """Add a renovation job that isn't in the permit or pipeline data."""
    row = RenovationLead(title=body.title)
    _fill(row, body, admin.email)
    db.add(row)
    await db.commit()
    await db.refresh(row)
    return lead_item(row)


async def _lead(db: AsyncSession, lead_id: int) -> RenovationLead:
    row = await db.get(RenovationLead, lead_id)
    if row is None:
        raise HTTPException(status_code=404, detail="Job not found")
    return row


@router.put("/manual/{lead_id}")
async def edit_lead(lead_id: int, body: LeadIn, admin: User = Depends(require_admin), db: AsyncSession = Depends(get_db)):
    row = await _lead(db, lead_id)
    _fill(row, body, admin.email)
    await db.commit()
    return lead_item(row)


@router.delete("/manual/{lead_id}", status_code=204)
async def delete_lead(lead_id: int, _admin: User = Depends(require_admin), db: AsyncSession = Depends(get_db)):
    await db.delete(await _lead(db, lead_id))
    await db.commit()


# ─── Import from a broker's market report ────────────────────────────────────

class ImportIn(BaseModel):
    """One of: a link to the report, the PDF itself (base64), or its text."""
    url: str = Field("", max_length=2000)
    pdf_base64: str = Field("", max_length=36_000_000)
    text: str = Field("", max_length=400_000)
    source: str = Field("", max_length=255, description="Overrides the report name the AI reads from its header")


class BatchIn(BaseModel):
    jobs: list[LeadIn] = Field(..., min_length=1, max_length=100)


def _same(a: str, b: str) -> bool:
    norm = lambda t: re.sub(r"[^a-z0-9]+", " ", (t or "").lower()).strip()     # noqa: E731
    return bool(norm(a)) and norm(a) == norm(b)


@router.post("/import")
async def import_report(body: ImportIn, _admin: User = Depends(require_admin), db: AsyncSession = Depends(get_db)):
    """Read a broker's market report and return the renovation leads it names, for review.
    Nothing is saved: add the ones you want with POST /renovations/manual/batch."""
    import base64
    import binascii

    from app.services import lease_reports as lr
    try:
        pdf, text = None, body.text
        if body.pdf_base64:
            try:
                pdf = base64.b64decode(body.pdf_base64, validate=True)
            except (binascii.Error, ValueError):
                raise lr.ReportError("The uploaded file couldn't be read.")
        elif body.url.strip():
            pdf, text = await lr.fetch_report(body.url)
        result = await lr.extract_leads(pdf=pdf, text=text)
    except lr.ReportError as e:
        raise HTTPException(status_code=422, detail=str(e))
    source = body.source.strip() or lr.source_label(result["report"])
    existing = (await db.execute(select(RenovationLead))).scalars().all()
    for job in result["jobs"]:
        job["source"] = source
        job["source_url"] = body.url.strip()[:1000]
        # Already added from this or an earlier report: same name, and same source or address.
        job["already_added"] = any(_same(job["title"], r.title) and (_same(source, r.source) or _same(job["address"], r.address)
                                                                       or not (job["address"] and r.address)) for r in existing)
    return {"report": result["report"], "source": source, "candidates": result["jobs"], "count": len(result["jobs"])}


@router.post("/manual/batch", status_code=201)
async def add_leads(body: BatchIn, admin: User = Depends(require_admin), db: AsyncSession = Depends(get_db)):
    """Add several jobs at once (the candidates an admin kept from an imported report)."""
    rows = []
    for job in body.jobs:
        row = RenovationLead(title=job.title)
        _fill(row, job, admin.email)
        db.add(row)
        rows.append(row)
    await db.commit()
    for row in rows:
        await db.refresh(row)
    return {"added": len(rows), "items": [lead_item(r) for r in rows]}
