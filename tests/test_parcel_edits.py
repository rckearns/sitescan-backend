"""Admin parcel notes: owner label and type, notes, hiding. In-memory SQLite, no network."""
import asyncio
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import StaticPool

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.models.database import Base  # noqa: E402
from app.routers import admin  # noqa: E402
from app.services import parcel_analysis as pa  # noqa: E402
from app.services import parcel_edits as pe  # noqa: E402
from app.services.parcel_context import load_context  # noqa: E402
from tests.test_parcel_estimates import FakeClient, _no_zoning  # noqa: E402

ADMIN = SimpleNamespace(email="admin@example.com")
GREYSTAR = {"TMS": "4590901045", "OWNER": "445 MEETING QOZ OWNER LLC", "LAND_APPR": 26353600, "IMP_APPR": 200,
            "APPRVAL": 26353800, "SALE_PRICE": 22425000, "SALE_DATE": "2019-11-26", "GISACRES": 2.21}
UHAUL = {"TMS": "4600802002", "OWNER": "U HAUL REAL ESTATE COMPANY", "LAND_APPR": 25574375, "IMP_APPR": 90400,
         "APPRVAL": 25664775, "GISACRES": 1.51}


def run(coro):
    return asyncio.run(coro)


@pytest.fixture(autouse=True)
def fresh_cache():
    pe._cache.update(at=0.0, edits={})
    yield
    pe._cache.update(at=0.0, edits={})


async def _factory():
    engine = create_async_engine("sqlite+aiosqlite://", poolclass=StaticPool, connect_args={"check_same_thread": False})
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    return async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)


def _feat(p):
    return {"type": "Feature", "geometry": None, "properties": dict(p)}


def test_admin_saves_owner_notes_and_partial_updates_keep_the_rest():
    async def go():
        sf = await _factory()
        async with sf() as db:
            out = await admin.edit_parcel("459-09-01-045", admin.ParcelEditIn(
                owner_label="Greystar", owner_type="developer", notes="Opportunity zone fund; long hold."), db, ADMIN)
            assert out["tms"] == "4590901045" and out["owner_type_label"] == "Developer"
            await admin.edit_parcel("4590901045", admin.ParcelEditIn(notes="Next to the Lowline."), db, ADMIN)
            [row] = await admin.list_parcel_notes(db, ADMIN)
            assert (row["owner_label"], row["owner_type"], row["notes"], row["hidden"]) == \
                ("Greystar", "developer", "Next to the Lowline.", False)
            await admin.reset_parcel("4590901045", db, ADMIN)
            assert await admin.list_parcel_notes(db, ADMIN) == []
            with pytest.raises(HTTPException):
                await admin.reset_parcel("4590901045", db, ADMIN)
            with pytest.raises(HTTPException):
                await admin.edit_parcel("123", admin.ParcelEditIn(notes="x"), db, ADMIN)
    run(go())
    with pytest.raises(ValidationError):
        admin.ParcelEditIn(owner_type="wizard")


def test_listing_carries_the_owner_and_drops_hidden_parcels():
    edits = {"4590901045": {"tms": "4590901045", "owner_label": "Greystar", "owner_type": "developer",
                            "owner_type_label": "Developer", "notes": "OZ fund", "hidden": False},
             "4600802002": {"tms": "4600802002", "owner_label": "", "owner_type": "", "owner_type_label": "",
                            "notes": "Operating U-Haul", "hidden": True}}
    feats = [_feat(GREYSTAR), _feat(UHAUL)]
    out = pe.apply_edits(feats, edits)
    assert [f["properties"]["TMS"] for f in out] == ["4590901045"]
    assert out[0]["properties"]["OWNER_LABEL"] == "Greystar" and out[0]["properties"]["NOTES"] == "OZ fund"
    assert "OWNER_LABEL" not in feats[0]["properties"]          # the cached features aren't changed


def test_owner_notes_reach_the_estimate_and_regenerate_it():
    async def go():
        sf = await _factory()
        async with sf() as db:
            before = await load_context(db, GREYSTAR)
            await pe.save_parcel_edit(db, "4590901045", {"owner_label": "Greystar", "owner_type": "developer",
                                                         "notes": "Opportunity zone fund; long hold."}, "a@b.c")
            after = await load_context(db, GREYSTAR)
        return before, after
    before, after = run(go())
    assert before.inputs_key != after.inputs_key
    assert after.owner == "Owner, per our research: Greystar (Developer).\nNotes on this site: Opportunity zone fund; long hold."
    prompt = pa.build_prompt(GREYSTAR, None, after)
    assert "Owner, per our research: Greystar (Developer)." in prompt
    assert "the first being the project on file" not in prompt    # an owner note isn't a filed project


def test_nightly_job_skips_hidden_parcels(monkeypatch):
    monkeypatch.setattr(pa, "get_settings", lambda: SimpleNamespace(anthropic_api_key="test", parcel_analysis_model=""))
    monkeypatch.setattr(pa, "lookup_parcel_zoning", _no_zoning)

    async def go():
        sf = await _factory()
        async with sf() as db:
            await pe.save_parcel_edit(db, "4600802002", {"hidden": True}, "a@b.c")

        async def fetch():
            return [_feat(GREYSTAR), _feat(UHAUL)]
        return await pa.run_parcel_estimates_job(top_n=10, fetch_features=fetch, client=FakeClient(), session_factory=sf)
    summary = run(go())
    assert summary["fetched"] == 2 and summary["top"] == 1 and summary["generated"] == 1
