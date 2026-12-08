"""Pro formas for a prospective property: any county parcel (or none), at the price the
user would pay, with scenarios the AI suggests or the user types in.

Unlike the shared parcel estimates (/analyze), these are the user's own: nothing here
is written to parcel_analyses, and saved pro formas are private to the user.

POST   /prospect/suggest        AI scenarios for a parcel at a price (not stored)
POST   /prospect/calculate      pro forma for the given scenarios (math only, no AI)
GET    /prospect/defaults       loan terms and thresholds the math uses
GET    /prospect/saved          the user's saved pro formas
POST   /prospect/saved          save a new one
PUT    /prospect/saved/{id}     update one
DELETE /prospect/saved/{id}
"""
import logging
from datetime import datetime
from typing import Any, Optional

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth import get_current_user
from app.config import get_settings
from app.models.database import ProspectProforma, User, get_db
from app.services import parcel_analysis as pa
from app.services.parcel_context import load_context

logger = logging.getLogger("sitescan.prospect")
router = APIRouter(prefix="/prospect", tags=["prospect"])

MAX_SCENARIOS = 8
MAX_SAVED_BYTES = 200_000


class Financing(BaseModel):
    """The user's loan terms; anything left out uses the app's defaults."""
    interest_rate: Optional[float] = Field(None, ge=0, le=0.30, description="Construction loan rate as a fraction, e.g. 0.075")
    loan_to_cost: Optional[float] = Field(None, ge=0, le=0.95)
    loan_fee_pct: Optional[float] = Field(None, ge=0, le=0.10)


class Scenario(BaseModel):
    name: str = Field("", max_length=200)
    use_type: str = Field("", max_length=200)
    description: str = Field("", max_length=4000)
    zoning_fit: str = "by_right"
    zoning_notes: str = Field("", max_length=2000)
    assumptions: dict[str, Any] = Field(default_factory=dict)


class CalculateIn(BaseModel):
    price: float = Field(..., ge=0, le=5e9, description="What the buyer would pay for the site")
    financing: Financing = Field(default_factory=Financing)
    scenarios: list[Scenario] = Field(..., min_length=1, max_length=MAX_SCENARIOS)


class SuggestIn(BaseModel):
    parcel: dict[str, Any]
    price: Optional[float] = Field(None, gt=0, le=5e9, description="Leave out to use the price paid or assessed land value")
    financing: Financing = Field(default_factory=Financing)


class SavedIn(BaseModel):
    name: str = Field(..., min_length=1, max_length=255)
    tms: str = Field("", max_length=20)
    data: dict[str, Any]


def calculate(price: float, scenarios: list[dict], financing: Optional[dict] = None) -> dict:
    """Each scenario with its pro forma (None, with `problem`, when its assumptions can't be
    priced), and the best one among those the zoning allows."""
    out = []
    for s in scenarios:
        s = dict(s)
        fit = str(s.get("zoning_fit") or "").strip().lower().replace(" ", "_")
        s["zoning_fit"] = fit if fit in pa.ZONING_FITS else "needs_approval"
        s["proforma"] = pa.build_proforma(s.get("assumptions") or {}, float(price), s["zoning_fit"], financing)
        if s["proforma"] is None:
            s["problem"] = ("Needs gross SF and hard cost per SF, plus NOI and a cap rate (hold) "
                            "or a sale price per SF (sell).")
        out.append(s)
    priced = [s for s in out if s["proforma"]]
    allowed = [s for s in priced if s["zoning_fit"] != "not_allowed"]
    best = max(allowed or priced, key=lambda s: s["proforma"]["profit_on_cost"] or float("-inf"), default=None)
    return {
        "price": price,
        "scenarios": out,
        "recommended_scenario": best["name"] if best else None,
        "pencils": bool(best and best["proforma"]["pencils"]),
        "pencil_threshold": pa.PENCIL_THRESHOLD,
    }


def _terms(f: Financing) -> dict:
    return f.model_dump(exclude_none=True)


@router.get("/defaults")
async def defaults(user: User = Depends(get_current_user)):
    return {"financing": pa.FINANCING, "entitlement_months": pa.ENTITLEMENT_MONTHS,
            "pencil_threshold": pa.PENCIL_THRESHOLD, "selling_cost_pct": pa.DEFAULT_SELLING_COST}


@router.post("/calculate")
async def calculate_proforma(body: CalculateIn, user: User = Depends(get_current_user)):
    """Pro forma for the given price, loan terms and scenarios. No AI; instant."""
    return calculate(body.price, [s.model_dump() for s in body.scenarios], _terms(body.financing))


@router.post("/suggest")
async def suggest_scenarios(body: SuggestIn, user: User = Depends(get_current_user),
                            db: AsyncSession = Depends(get_db)):
    """AI development scenarios for a parcel, priced at what this buyer would pay. The result
    is returned to the caller only; the shared parcel estimate is not touched."""
    settings = get_settings()
    if not settings.anthropic_api_key:
        raise HTTPException(status_code=503, detail="AI analysis not configured")
    parcel = dict(body.parcel)
    tms = str(parcel.get("TMS") or "")
    if not tms:
        raise HTTPException(status_code=422, detail="Look the property up first: the parcel needs a TMS")
    context = await load_context(db, parcel)
    try:
        analysis = await pa.generate_analysis(parcel, tms, api_key=settings.anthropic_api_key,
                                              context=context, land_override=body.price)
    except pa.AnalysisInvalidJSON:
        raise HTTPException(status_code=502, detail="AI returned invalid response")
    except pa.AnalysisError as e:
        raise HTTPException(status_code=502, detail=str(e))
    terms = _terms(body.financing)
    if terms:
        analysis = pa.finalize_analysis(analysis, analysis["land_basis"], analysis.get("zoning"), financing=terms)
    return {"tms": tms, "price": analysis["land_basis"], "analysis": analysis}


# ─── Saved (per user, private) ───────────────────────────────────────────────

def _saved_out(row: ProspectProforma, full: bool = True) -> dict:
    d = row.data or {}
    out = {"id": row.id, "name": row.name, "tms": row.tms or "", "price": d.get("price"),
           "updated_at": row.updated_at.isoformat() if row.updated_at else None}
    if full:
        out["data"] = d
    return out


def _check_size(data: dict) -> None:
    import json
    if len(json.dumps(data)) > MAX_SAVED_BYTES:
        raise HTTPException(status_code=413, detail="Pro forma is too large to save")


async def _mine(db: AsyncSession, user: User, pid: int) -> ProspectProforma:
    row = (await db.execute(select(ProspectProforma).where(
        ProspectProforma.id == pid, ProspectProforma.user_id == user.id))).scalars().first()
    if row is None:
        raise HTTPException(status_code=404, detail="Pro forma not found")
    return row


@router.get("/saved")
async def list_saved(user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    rows = (await db.execute(select(ProspectProforma).where(ProspectProforma.user_id == user.id)
                             .order_by(ProspectProforma.updated_at.desc()))).scalars().all()
    return [_saved_out(r) for r in rows]


@router.post("/saved", status_code=201)
async def save_new(body: SavedIn, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    _check_size(body.data)
    row = ProspectProforma(user_id=user.id, name=body.name.strip(), tms=body.tms.strip(), data=body.data)
    db.add(row)
    await db.commit()
    await db.refresh(row)
    return _saved_out(row)


@router.put("/saved/{pid}")
async def save_existing(pid: int, body: SavedIn, user: User = Depends(get_current_user),
                        db: AsyncSession = Depends(get_db)):
    _check_size(body.data)
    row = await _mine(db, user, pid)
    row.name, row.tms, row.data, row.updated_at = body.name.strip(), body.tms.strip(), body.data, datetime.utcnow()
    await db.commit()
    return _saved_out(row)


@router.delete("/saved/{pid}", status_code=204)
async def delete_saved(pid: int, user: User = Depends(get_current_user), db: AsyncSession = Depends(get_db)):
    await db.delete(await _mine(db, user, pid))
    await db.commit()
