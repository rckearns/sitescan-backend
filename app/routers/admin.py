"""Admin-only endpoints (ADMIN_EMAILS)."""
from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, Field, field_validator
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth import require_admin
from app.models.database import get_db

router = APIRouter(prefix="/admin", tags=["admin"])


@router.get("/usage")
async def usage(days: int = Query(30, ge=1, le=180), _admin=Depends(require_admin)):
    """Active users, feature use, errors and slow endpoints over the last `days` days."""
    from app.services.usage import usage_report
    return await usage_report(days)


# ─── Contractor edits ────────────────────────────────────────────────────────
# Notes, contact details, trade and visibility for any contractor, shown to every user.

def _check_trades(v: list[str] | None) -> list[str] | None:
    from app.services.contractor_match import TRADE_LABELS
    if v is None:
        return v
    bad = [t for t in v if t not in TRADE_LABELS]
    if bad:
        raise ValueError(f"unknown trade(s): {', '.join(bad)}; use one of {', '.join(TRADE_LABELS)}")
    return list(dict.fromkeys(v))


class ContractorEditIn(BaseModel):
    """Fields left out are unchanged. Contact fields: null = use the looked-up value,
    "" = hide it, text = show this instead. trades: [] = automatic."""
    name: str | None = Field(None, max_length=255)
    label: str | None = Field(None, max_length=255, description="The contractor's permit name, for the admin list")
    trades: list[str] | None = Field(None, max_length=10)
    notes: str | None = Field(None, max_length=10_000)
    phone: str | None = Field(None, max_length=50)
    email: str | None = Field(None, max_length=255)
    website: str | None = Field(None, max_length=500)
    address: str | None = Field(None, max_length=500)
    hidden: bool | None = None

    @field_validator("trades")
    @classmethod
    def _trades(cls, v: list[str] | None) -> list[str] | None:
        return _check_trades(v)


class ContractorAddIn(ContractorEditIn):
    name: str = Field(..., min_length=1, max_length=255)
    trades: list[str] = Field(..., min_length=1, max_length=10)


def _clean(body: BaseModel) -> dict:
    data = body.model_dump(exclude_unset=True)
    for f in ("name", "notes", "label"):
        if data.get(f) is None and f in data:
            data[f] = ""
    return {k: (v.strip() if isinstance(v, str) else v) for k, v in data.items()}


@router.get("/contractors")
async def list_contractor_edits(db: AsyncSession = Depends(get_db), _admin=Depends(require_admin)):
    """Every contractor an admin has edited or added, newest change first."""
    from app.services.contractor_edits import list_edits
    return await list_edits(db)


@router.post("/contractors", status_code=201)
async def add_contractor(body: ContractorAddIn, db: AsyncSession = Depends(get_db),
                         admin=Depends(require_admin)):
    """Add a company that isn't in the permits, e.g. a vendor or supplier."""
    from app.services.contractor_edits import save_edit
    from app.services.contractor_match import normalize_name
    key = normalize_name(body.name)
    if not key:
        raise HTTPException(status_code=422, detail="Name has no letters or numbers")
    return await save_edit(db, key, _clean(body), admin.email, added=True)


@router.put("/contractors/{key}")
async def edit_contractor(key: str, body: ContractorEditIn, db: AsyncSession = Depends(get_db),
                          admin=Depends(require_admin)):
    """Change a contractor's notes, contact details, trade or visibility. `key` is the
    contractor key from the directory lists."""
    from app.services.contractor_edits import save_edit
    key = key.strip().lower()
    if not key:
        raise HTTPException(status_code=422, detail="Missing contractor key")
    return await save_edit(db, key, _clean(body), admin.email)


@router.delete("/contractors/{key}", status_code=204)
async def reset_contractor(key: str, db: AsyncSession = Depends(get_db), _admin=Depends(require_admin)):
    """Undo every change to a contractor (and remove one added by hand)."""
    from app.services.contractor_edits import delete_edit
    if not await delete_edit(db, key.strip().lower()):
        raise HTTPException(status_code=404, detail="No changes to this contractor")
