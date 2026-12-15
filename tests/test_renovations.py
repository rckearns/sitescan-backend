"""Commercial renovations: permits and pipeline projects matched by editable rules, with admin edits."""
import asyncio
import sys
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import StaticPool

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.models.database import Base, PipelineEventRow, PipelineProject, Project  # noqa: E402
from app.routers import renovations as ren  # noqa: E402

NOW = datetime.utcnow()
USER = SimpleNamespace(id=1, email="user@example.com")
ADMIN = SimpleNamespace(id=2, email="admin@example.com")


def run(coro):
    return asyncio.run(coro)


def _permit(i, ptype, wclass, value, days_ago=30, address=None, parcel=None, project="", contractor="", category="commercial"):
    return Project(source_id="charleston-permits", external_id=f"chs-{i}", title=f"Permit {i}", address=address or f"{i} King St",
                   value=value, category=category, posted_date=NOW - timedelta(days=days_ago), status="Issued",
                   permit_number=f"BP{i}", contractor=contractor,
                   raw_data={"PERMIT_TYPE": ptype, "WORK_CLASS": wclass, "PROJECT": project,
                             **({"MAIN_PARCEL_NUMBER": parcel} if parcel else {})})


async def _seeded():
    engine = create_async_engine("sqlite+aiosqlite://", poolclass=StaticPool, connect_args={"check_same_thread": False})
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    sf = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    async with sf() as s:
        s.add_all([
            _permit(1, "Building Commercial", "Alteration", 1_200_000, project="Hotel Bennett lobby refresh", contractor="Hill Construction", parcel="P1"),
            _permit(2, "Building Commercial", "Alteration", 300_000, days_ago=20, parcel="P1"),          # a phase of job 1
            _permit(3, "Building Commercial", "New", 9_000_000),                                          # new construction
            _permit(4, "Building Commercial", "Alteration", 80_000),                                      # under the minimum
            _permit(5, "Building Multi-Family", "Alteration", 900_000),                                   # not in the default types
            _permit(6, "Building Commercial", "Addition", 600_000, days_ago=900),                         # too old
            _permit(7, "Building Commercial", "Addition", 700_000, days_ago=5, address="55 Broad St"),
        ])
        reno = PipelineProject(project_key="PIP:H15.1", title="Simons Center Renovation", owner="College of Charleston", city="Charleston",
                               estimate=40e6, current_stage="phase2", last_event_date=NOW - timedelta(days=10), in_charleston_area=True)
        new = PipelineProject(project_key="PIP:H15.2", title="New Student Housing", city="Charleston", estimate=90e6,
                              last_event_date=NOW - timedelta(days=10))
        away = PipelineProject(project_key="PIP:H27.3", title="Library Renovation", city="Columbia", estimate=5e6,
                               last_event_date=NOW - timedelta(days=10), in_charleston_area=False)
        s.add_all([reno, new, away])
        await s.flush()
        s.add(PipelineEventRow(project_id=new.id, source="jbrc", external_id="x", title="Establish Phase II for chiller replacement",
                               event_date=NOW - timedelta(days=10)))
        await s.commit()
    return sf


def test_default_rules_pick_commercial_alterations_and_renovation_projects():
    async def go():
        sf = await _seeded()
        async with sf() as db:
            return await ren.list_renovations(False, USER, db)
    out = run(go())
    by_title = {i["title"]: i for i in out["items"]}
    assert set(by_title) == {"Hotel Bennett lobby refresh", "55 Broad St", "Simons Center Renovation", "New Student Housing"}
    job = by_title["Hotel Bennett lobby refresh"]
    assert job["kind"] == "permit" and job["permit_count"] == 2 and job["value"] == 1_200_000     # phases grouped
    assert job["contractors"] == ["Hill Construction"] and job["work_class"] == "Alteration"
    # A pipeline project counts when any of its documents uses a renovation word.
    assert by_title["New Student Housing"]["work_class"] == "replacement"
    assert out["counts"] == {"permit": 2, "pipeline": 2, "manual": 0} and out["rules"] == ren.DEFAULT_RULES


def test_admin_rules_change_the_list_for_everyone():
    async def go():
        sf = await _seeded()
        async with sf() as db:
            await ren.save_rules(ren.RulesIn(min_value=50_000, permit_types=["Building Commercial", "Building Multi-Family"],
                                             work_classes=["Alteration"], include_pipeline=False, exclude_keywords=["Permit 4"]), ADMIN, db)
            changed = await ren.list_renovations(False, USER, db)
            await ren.reset_rules(ADMIN, db)
            back = await ren.list_renovations(False, USER, db)
        return changed, back
    changed, back = run(go())
    assert sorted(i["address"] for i in changed["items"]) == ["1 King St", "5 King St"]      # no additions, no pipeline, #4 excluded
    assert changed["rules"]["min_value"] == 50_000 and len(back["items"]) == 4
    with pytest.raises(ValidationError):
        ren.RulesIn(min_value=-1)


def test_admin_edits_and_hides_entries():
    async def go():
        sf = await _seeded()
        async with sf() as db:
            items = (await ren.list_renovations(False, USER, db))["items"]
            job = next(i for i in items if i["title"] == "Hotel Bennett lobby refresh")
            other = next(i for i in items if i["title"] == "55 Broad St")
            await ren.edit_item(job["key"], ren.ItemEditIn(title="Hotel Bennett renovation", value=2_500_000, notes="Bids due in March."), ADMIN, db)
            await ren.edit_item(other["key"], ren.ItemEditIn(hidden=True), ADMIN, db)
            for_user = await ren.list_renovations(True, USER, db)          # non-admins never get hidden entries
            for_admin = await ren.list_renovations(True, ADMIN, db)
            await ren.edit_item(job["key"], ren.ItemEditIn(value=None, title=""), ADMIN, db)   # back to the permit's own
            await ren.reset_item(other["key"], ADMIN, db)
            after = await ren.list_renovations(False, USER, db)
            with pytest.raises(HTTPException):
                await ren.edit_item("permit:abc", ren.ItemEditIn(notes="x"), ADMIN, db)
            with pytest.raises(HTTPException):
                await ren.reset_item(other["key"], ADMIN, db)
        return job["key"], for_user, for_admin, after
    monkey = pytest.MonkeyPatch()
    monkey.setattr(ren, "is_admin", lambda u: u is ADMIN)
    try:
        key, for_user, for_admin, after = run(go())
    finally:
        monkey.undo()
    edited = next(i for i in for_user["items"] if i["key"] == key)
    assert (edited["title"], edited["value"], edited["notes"]) == ("Hotel Bennett renovation", 2_500_000, "Bids due in March.")
    assert edited["original"]["value"] == 1_200_000 and edited["edited"]
    assert for_user["hidden_count"] == 1 and len(for_user["items"]) == 3 and len(for_admin["items"]) == 4
    restored = next(i for i in after["items"] if i["key"] == key)
    assert restored["title"] == "Hotel Bennett lobby refresh" and restored["value"] == 1_200_000 and restored["notes"] == "Bids due in March."
    assert len(after["items"]) == 4


def test_admin_adds_edits_and_deletes_jobs_by_hand():
    from datetime import date as D

    async def go():
        sf = await _seeded()
        async with sf() as db:
            await ren.save_rules(ren.RulesIn(min_value=5e9, include_pipeline=False), ADMIN, db)     # rules that match nothing
            lead = await ren.add_lead(ren.LeadIn(title="  25 Calhoun St, 4th floor ", city="Charleston", square_feet=22_000,
                                                 status="Upcoming vacancy", expected_date=D(2027, 6, 30), tenant="Acme Law (leaving)",
                                                 owner="Greystar", broker="CBRE", source="CBRE Q4 2026 office report"), ADMIN, db)
            listed = await ren.list_renovations(False, USER, db)
            await ren.edit_lead(lead["lead_id"], ren.LeadIn(title="25 Calhoun St, 4th floor", value=1_800_000, status="Tenant signed"), ADMIN, db)
            edited = await ren.list_renovations(False, USER, db)
            await ren.delete_lead(lead["lead_id"], ADMIN, db)
            gone = await ren.list_renovations(False, USER, db)
            with pytest.raises(HTTPException):
                await ren.edit_lead(lead["lead_id"], ren.LeadIn(title="x"), ADMIN, db)
        return lead, listed, edited, gone
    lead, listed, edited, gone = run(go())
    assert lead["key"].startswith("manual:") and lead["title"] == "25 Calhoun St, 4th floor"
    [item] = listed["items"]                           # listed even though the rules match nothing
    assert (item["kind"], item["expected_date"], item["broker"], item["square_feet"]) == ("manual", "2027-06-30", "CBRE", 22_000)
    assert listed["counts"] == {"permit": 0, "pipeline": 0, "manual": 1}
    assert (edited["items"][0]["value"], edited["items"][0]["status"], edited["items"][0]["tenant"]) == (1_800_000, "Tenant signed", "")
    assert gone["items"] == []
    with pytest.raises(ValidationError):
        ren.LeadIn(title="")
