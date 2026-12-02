"""Parcel analysis endpoints — AI-generated use cases and proformas.

Generation/caching logic lives in app.services.parcel_analysis (shared with the
nightly parcel-estimates job).
"""

import json
import logging
import time
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from pydantic import BaseModel
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth import get_current_user
from app.config import get_settings
from app.models.database import ParcelAnalysis, User, get_db
from app.services.parcel_analysis import (
    AnalysisError, AnalysisInvalidJSON, generate_analysis, get_analysis_row,
    inputs_changed, is_servable, refinalize, save_analysis,
)
from app.services.parcel_context import load_context

logger = logging.getLogger("sitescan.analyze")
router = APIRouter(prefix="/analyze", tags=["analyze"])


class ParcelPayload(BaseModel):
    parcel: dict[str, Any]


# Changes on every deploy: cached responses are recomputed with the current pro forma code.
_STARTED = str(int(time.time()))


@router.get("/parcels/cached")
async def cached_parcel_analyses(
    request: Request,
    tms: str | None = Query(None, description="Comma-separated TMS numbers; leave out for every stored analysis"),
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """Return already-generated current-version analyses; never calls the AI.

    Without `tms`, every stored analysis in one response (the Home page loads them all at
    once rather than ~30 requests of 150), sent with an ETag so an unchanged set costs a 304.
    Stale (older-version) analyses are omitted so the client treats them as missing.
    """
    if tms is None:
        count, latest = (await db.execute(
            select(func.count(ParcelAnalysis.id), func.max(ParcelAnalysis.updated_at)))).one()
        etag = f'"{count}-{latest.timestamp() if latest else 0:.0f}-{_STARTED}"'
        headers = {"ETag": etag, "Cache-Control": "private, no-cache"}
        if request.headers.get("if-none-match") == etag:
            return Response(status_code=304, headers=headers)
        rows = (await db.execute(select(ParcelAnalysis.tms, ParcelAnalysis.analysis))).all()
        body = {"analyses": {t: refinalize(a) for t, a in rows if is_servable(a)}}
        return Response(content=json.dumps(body, separators=(",", ":")), media_type="application/json", headers=headers)
    tms_list = [t.strip() for t in tms.split(",") if t.strip()][:500]
    if not tms_list:
        return {"analyses": {}}
    result = await db.execute(select(ParcelAnalysis).where(ParcelAnalysis.tms.in_(tms_list)))
    return {"analyses": {row.tms: refinalize(row.analysis) for row in result.scalars().all() if is_servable(row.analysis)}}


SALE_FIELDS = ("SALE_PRICE", "SALE_DATE", "DEED_BOOK")


async def _with_sale_fields(parcel: dict) -> dict:
    """The parcel's last deed from the server's county data when the client sent a parcel
    without it (an old page, or the city-layer fallback), so the analysis sees the same
    sale whichever way it was requested."""
    if "SALE_PRICE" in parcel:
        return parcel
    try:
        from app.services.parcels import fetch_home_parcel_features
        for f in await fetch_home_parcel_features():
            props = f.get("properties") or {}
            if str(props.get("TMS")) == str(parcel.get("TMS")):
                return {**parcel, **{k: props[k] for k in SALE_FIELDS if k in props}}
    except Exception as e:     # the analysis still works from the assessor's numbers
        logger.warning(f"Sale lookup for TMS {parcel.get('TMS')} failed: {e}")
    return parcel


@router.post("/parcel/{tms}")
async def analyze_parcel(
    tms: str,
    payload: ParcelPayload,
    refresh: bool = Query(False, description="Regenerate even if a stored analysis exists"),
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """Return cached AI analysis for a parcel, generating it if missing or stale, or if the
    parcel's recent sale or the project filed for it changed since it was made."""
    parcel = await _with_sale_fields({**payload.parcel, "TMS": payload.parcel.get("TMS") or tms})
    context = await load_context(db, parcel)
    cached = await get_analysis_row(db, tms)
    if (cached is not None and is_servable(cached.analysis) and refresh is not True
            and not inputs_changed(cached.analysis, context.inputs_key)):
        return {"tms": tms, "cached": True, "analysis": refinalize(cached.analysis)}

    settings = get_settings()
    if not settings.anthropic_api_key:
        raise HTTPException(status_code=503, detail="AI analysis not configured")

    try:
        analysis = await generate_analysis(parcel, tms, api_key=settings.anthropic_api_key, context=context)
    except AnalysisInvalidJSON:
        raise HTTPException(status_code=502, detail="AI returned invalid response")
    except AnalysisError as e:
        raise HTTPException(status_code=502, detail=str(e))

    stored = await save_analysis(db, tms, parcel, analysis)
    return {"tms": tms, "cached": stored is not analysis, "analysis": refinalize(stored)}
