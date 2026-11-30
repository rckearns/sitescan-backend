"""Admin corrections to contractors: notes, contact details, trade, hidden, and companies added
by hand (vendors and suppliers, who never pull permits). Stored in contractor_edits and applied
by contractor_match (EDITS) to the By trade roster, the GC leaderboard and the subs lists.
"""
from __future__ import annotations

import time
from datetime import datetime
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.database import ContractorEdit, ContractorProfile

# Edits change rarely; reload at most this often (and right after an admin saves one).
EDITS_CACHE_SECONDS = 60
_loaded_at = 0.0

CONTACT_FIELDS = ("phone", "email", "website", "address")


def edit_out(row: ContractorEdit) -> dict[str, Any]:
    return {
        "key": row.key,
        "name": row.name or "",
        "label": row.name or row.label or row.key,
        "trades": list(row.trades or []),
        "notes": row.notes or "",
        **{f: getattr(row, f) for f in CONTACT_FIELDS},
        "hidden": bool(row.hidden),
        "added": bool(row.added),
        "updated_at": row.updated_at.isoformat() if row.updated_at else None,
        "updated_by": row.updated_by or "",
    }


def clear_cache() -> None:
    global _loaded_at
    _loaded_at = 0.0


async def load_edits(db: AsyncSession, force: bool = False) -> dict[str, dict[str, Any]]:
    """Fill contractor_match.EDITS from the database (cached for EDITS_CACHE_SECONDS)."""
    global _loaded_at
    from app.services import contractor_match as cm
    if not force and _loaded_at and time.time() - _loaded_at < EDITS_CACHE_SECONDS:
        return cm.EDITS
    rows = (await db.execute(select(ContractorEdit))).scalars().all()
    fresh = {r.key: edit_out(r) for r in rows}
    cm.EDITS.clear()
    cm.EDITS.update(fresh)
    _loaded_at = time.time()
    return cm.EDITS


async def contractor_extras(db: AsyncSession, key: str, permit_name: str) -> dict[str, Any]:
    """For one contractor's page: trades and contact details as shown, what they'd be without
    an admin's changes, and the edit itself (with its notes)."""
    from app.services import contractor_match as cm
    from app.services.contractor_contacts import contact_out
    await load_edits(db)
    edit = cm.EDITS.get(key)
    name = (edit or {}).get("name") or permit_name
    licenses = (await cm.load_llr_index(db)).match(key) if permit_name else []
    auto_trades = cm.contractor_trades(permit_name, licenses, use_edits=False) if permit_name else []
    profile = (await db.execute(select(ContractorProfile).where(ContractorProfile.key == key))).scalars().first()
    auto_contact = contact_out(profile, None, permit_name)["contact"] if permit_name else None
    return {
        "name": name,
        "permit_name": permit_name,
        "trades": cm.edited_trades(key) or auto_trades,
        "auto_trades": auto_trades,
        "contact": cm.merge_contact(auto_contact, key),
        "auto_contact": auto_contact,
        "notes": (edit or {}).get("notes", ""),
        "edit": edit,
    }


async def save_edit(db: AsyncSession, key: str, data: dict[str, Any], by: str,
                    added: bool | None = None) -> dict[str, Any]:
    """Create or update the edit for `key` with the fields in `data`."""
    row = (await db.execute(select(ContractorEdit).where(ContractorEdit.key == key))).scalars().first()
    if row is None:
        row = ContractorEdit(key=key, trades=[], notes="", name="", hidden=False, added=bool(added))
        db.add(row)
    elif added is not None:
        row.added = added
    for field, value in data.items():
        setattr(row, field, value)
    row.updated_at = datetime.utcnow()
    row.updated_by = by[:255]
    await db.commit()
    clear_cache()
    return edit_out(row)


async def delete_edit(db: AsyncSession, key: str) -> bool:
    row = (await db.execute(select(ContractorEdit).where(ContractorEdit.key == key))).scalars().first()
    if row is None:
        return False
    await db.delete(row)
    await db.commit()
    clear_cache()
    return True


async def list_edits(db: AsyncSession) -> list[dict[str, Any]]:
    rows = (await db.execute(select(ContractorEdit).order_by(ContractorEdit.updated_at.desc()))).scalars().all()
    return [edit_out(r) for r in rows]
