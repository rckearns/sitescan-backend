"""Admin notes on development-opportunity parcels (parcel_edits table).

The county names owners by LLC ("445 MEETING QOZ OWNER LLC"); an admin can say who it
really is ("Greystar"), what kind of owner it is, add notes, or hide the parcel. The
Home list and the parcel lookup show them, hidden parcels leave the list and the
nightly estimates, and the parcel analysis reads the owner and notes
(parcel_context), so a change regenerates its estimate.
"""
from __future__ import annotations

import logging
import time
from datetime import datetime
from typing import Any, Optional

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.database import ParcelEdit, get_session_factory

logger = logging.getLogger("sitescan.parcel_edits")

OWNER_TYPES = {
    "developer": "Developer",
    "institutional": "Institutional / REIT / fund",
    "operator": "Hotel or business operator",
    "local-investor": "Local investor",
    "owner-user": "Owner-user",
    "government": "Government",
    "nonprofit": "Church / nonprofit",
    "individual": "Individual / family",
}

EDITS_CACHE_SECONDS = 60
_cache: dict[str, Any] = {"at": 0.0, "edits": {}, "version": 0}


def edit_out(row: ParcelEdit) -> dict[str, Any]:
    return {
        "tms": row.tms,
        "owner_label": row.owner_label or "",
        "owner_type": row.owner_type or "",
        "owner_type_label": OWNER_TYPES.get(row.owner_type or "", ""),
        "notes": row.notes or "",
        "hidden": bool(row.hidden),
        "updated_at": row.updated_at.isoformat() if row.updated_at else None,
        "updated_by": row.updated_by or "",
    }


def edits_version() -> int:
    """Changes whenever an edit is saved or the cache reloads with different edits."""
    return _cache["version"]


def clear_cache() -> None:
    _cache["at"] = 0.0
    _cache["version"] += 1


async def load_parcel_edits(db: Optional[AsyncSession] = None, force: bool = False) -> dict[str, dict]:
    """All parcel edits by TMS (cached for EDITS_CACHE_SECONDS)."""
    if not force and _cache["at"] and time.time() - _cache["at"] < EDITS_CACHE_SECONDS:
        return _cache["edits"]

    async def read(session: AsyncSession) -> dict[str, dict]:
        rows = (await session.execute(select(ParcelEdit))).scalars().all()
        return {r.tms: edit_out(r) for r in rows}

    if db is not None:
        edits = await read(db)
    else:
        try:
            async with get_session_factory()() as session:
                edits = await read(session)
        except Exception as e:   # notes are extra: never fail the parcel list over them
            logger.warning(f"Parcel notes unavailable: {e}")
            return _cache["edits"]
    if edits != _cache["edits"]:
        _cache["version"] += 1
    _cache.update(at=time.time(), edits=edits)
    return edits


def apply_edits(features: list[dict], edits: dict[str, dict]) -> list[dict]:
    """Features with OWNER_LABEL / OWNER_TYPE / OWNER_TYPE_LABEL / NOTES set from the edits,
    without hidden parcels. The features themselves are not changed."""
    if not edits:
        return features
    out = []
    for f in features:
        props = (f or {}).get("properties") or {}
        e = edits.get(str(props.get("TMS") or ""))
        if not e:
            out.append(f)
        elif not e["hidden"]:
            out.append({**f, "properties": {**props, **edit_props(e)}})
    return out


def edit_props(e: dict) -> dict:
    return {"OWNER_LABEL": e["owner_label"], "OWNER_TYPE": e["owner_type"],
            "OWNER_TYPE_LABEL": e["owner_type_label"], "NOTES": e["notes"]}


def owner_context(e: Optional[dict]) -> str:
    """The admin's owner and notes, for the parcel analysis prompt ("" when none)."""
    if not e or not (e["owner_label"] or e["owner_type"] or e["notes"]):
        return ""
    lines = []
    if e["owner_label"] or e["owner_type"]:
        who = e["owner_label"] or "the current owner"
        kind = f" ({e['owner_type_label']})" if e["owner_type_label"] else ""
        lines.append(f"Owner, per our research: {who}{kind}.")
    if e["notes"]:
        lines.append(f"Notes on this site: {e['notes']}")
    return "\n".join(lines)


async def save_parcel_edit(db: AsyncSession, tms: str, data: dict, by: str) -> dict:
    row = (await db.execute(select(ParcelEdit).where(ParcelEdit.tms == tms))).scalars().first()
    if row is None:
        row = ParcelEdit(tms=tms, owner_label="", owner_type="", notes="", hidden=False)
        db.add(row)
    for k, v in data.items():
        setattr(row, k, v)
    row.updated_at = datetime.utcnow()
    row.updated_by = by[:255]
    await db.commit()
    clear_cache()
    return edit_out(row)


async def delete_parcel_edit(db: AsyncSession, tms: str) -> bool:
    row = (await db.execute(select(ParcelEdit).where(ParcelEdit.tms == tms))).scalars().first()
    if row is None:
        return False
    await db.delete(row)
    await db.commit()
    clear_cache()
    return True


async def list_parcel_edits(db: AsyncSession) -> list[dict]:
    rows = (await db.execute(select(ParcelEdit).order_by(ParcelEdit.updated_at.desc()))).scalars().all()
    return [edit_out(r) for r in rows]
