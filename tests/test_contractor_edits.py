"""Admin contractor edits: recategorize, rename, hide, contact changes, notes, added vendors.

In-memory SQLite, no network.
"""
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

from app.models.database import Base, ContractorProfile  # noqa: E402
from app.routers import admin  # noqa: E402
from app.services import contractor_edits as ce  # noqa: E402
from app.services import contractor_match as cm  # noqa: E402
from tests.test_contractors import NOW, _p  # noqa: E402

ADMIN = SimpleNamespace(email="admin@example.com")


def run(coro):
    return asyncio.run(coro)


@pytest.fixture(autouse=True)
def no_edits():
    cm.EDITS.clear()
    ce.clear_cache()
    yield
    cm.EDITS.clear()
    ce.clear_cache()


@pytest.fixture
def db():
    engine = create_async_engine("sqlite+aiosqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)

    async def setup():
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
    run(setup())
    return async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)


def _edit(key, **kw):
    cm.EDITS[key] = {"name": "", "trades": [], "notes": "", "phone": None, "email": None,
                     "website": None, "address": None, "hidden": False, "added": False, **kw}


def test_recategorized_contractor_moves_trade_in_roster_and_subs():
    projects = [_p("Choate Construction | Lowcountry Electric LLC", 20e6, parcel="R1")]
    before = cm.roster_from(projects, cm.LlrIndex({}), now=NOW)
    assert "electrical" in before["trades"]

    _edit(cm.normalize_name("Lowcountry Electric LLC"), trades=["vendor"], name="Lowcountry Electric Supply")
    after = cm.roster_from(projects, cm.LlrIndex({}), now=NOW)
    assert "electrical" not in after["trades"]
    assert after["trades"]["vendor"]["label"] == "Vendors & Suppliers"
    assert [c["name"] for c in after["trades"]["vendor"]["contractors"]] == ["Lowcountry Electric Supply"]

    subs = cm.aggregate_subs(cm.link_subs(cm.group_jobs(projects), []))
    assert "electrical" not in subs
    assert [r["name"] for r in subs["vendor"]["subs"]] == ["Lowcountry Electric Supply"]


def test_recategorizing_trade_permit_subs():
    job = _p("Choate Construction", 20e6, parcel="R2")
    trade_permit = _p("Hyman Plumbing Co.", 50_000, category="plumbing", parcel="R2", days_ago=20)
    _edit(cm.normalize_name("Hyman Plumbing Co."), trades=["hvac", "plumbing"])
    subs = cm.aggregate_subs(cm.link_subs(cm.group_jobs([job]), [trade_permit]))
    assert set(subs) == {"mechanical", "plumbing"}


def test_hidden_contractors_leave_every_list():
    projects = [_p("Choate Construction | Lowcountry Electric LLC", 20e6, parcel="R3")]
    _edit(cm.normalize_name("Lowcountry Electric LLC"), hidden=True)
    _edit(cm.normalize_name("Choate Construction"), hidden=True)
    assert cm.roster_from(projects, cm.LlrIndex({}), now=NOW)["trades"] == {}
    assert cm.aggregate_subs(cm.link_subs(cm.group_jobs(projects), [])) == {}
    assert cm.gc_leaderboard_from(projects, min_value=1e6, since=None) == []


def test_added_vendors_show_in_roster_without_permits():
    _edit("ace ready mix", name="Ace Ready Mix", trades=["vendor"], added=True)
    _edit("gone supply", name="Gone Supply", trades=["vendor"], added=True, hidden=True)
    out = cm.roster_from([], cm.LlrIndex({}), now=NOW)
    assert [c["name"] for c in out["trades"]["vendor"]["contractors"]] == ["Ace Ready Mix"]
    assert cm.roster_from([], cm.LlrIndex({}), min_value=1, now=NOW)["trades"] == {}
    assert cm.roster_from([], cm.LlrIndex({}), trade="framing", now=NOW)["trades"] == {}


def test_contact_edits_replace_or_remove_looked_up_values():
    found = {"phone": "(843) 555-0100", "website": "https://a.example", "address": "1 Main St"}
    assert cm.merge_contact(found, "x") == found
    _edit("x", phone="(843) 555-0199", website="")
    assert cm.merge_contact(found, "x") == {"phone": "(843) 555-0199", "website": "", "address": "1 Main St"}
    _edit("y", email="bids@y.example")
    assert cm.merge_contact(None, "y")["email"] == "bids@y.example"
    _edit("z", phone="", website="", address="")
    assert cm.merge_contact(found, "z") is None


def test_admin_endpoints_save_edit_and_reset(db):
    async def go():
        async with db() as s:
            s.add(ContractorProfile(key="hyman plumbing", name="Hyman Plumbing Co.", status="found",
                                    listing_name="Hyman Plumbing Co", phone="(843) 555-0100"))
            await s.commit()
            body = admin.ContractorEditIn(trades=["vendor"], notes="Good on schools.", phone="", email="bids@h.example",
                                          label="Hyman Plumbing Co.")
            out = await admin.edit_contractor("hyman plumbing", body, s, ADMIN)
            assert out["trades"] == ["vendor"] and out["updated_by"] == "admin@example.com"
            assert out["website"] is None          # not sent: still automatic

            extras = await ce.contractor_extras(s, "hyman plumbing", "Hyman Plumbing Co.")
            assert extras["trades"] == ["vendor"] and extras["auto_trades"] == ["plumbing"]
            assert extras["notes"] == "Good on schools."
            assert extras["auto_contact"]["phone"] == "(843) 555-0100"
            assert extras["contact"]["phone"] == "" and extras["contact"]["email"] == "bids@h.example"

            # A partial update leaves the other fields alone.
            await admin.edit_contractor("hyman plumbing", admin.ContractorEditIn(hidden=True), s, ADMIN)
            [row] = await admin.list_contractor_edits(s, ADMIN)
            assert row["hidden"] and row["notes"] == "Good on schools." and row["trades"] == ["vendor"]
            assert row["label"] == "Hyman Plumbing Co."

            added = await admin.add_contractor(admin.ContractorAddIn(name="Ace Ready-Mix, LLC", trades=["vendor"]), s, ADMIN)
            assert added["key"] == cm.normalize_name("Ace Ready-Mix, LLC") and added["added"]

            await admin.reset_contractor("hyman plumbing", s, ADMIN)
            assert [r["key"] for r in await admin.list_contractor_edits(s, ADMIN)] == [added["key"]]
            with pytest.raises(HTTPException):
                await admin.reset_contractor("hyman plumbing", s, ADMIN)
            await ce.load_edits(s)
            assert "hyman plumbing" not in cm.EDITS
    run(go())


def test_unknown_trades_are_rejected():
    with pytest.raises(ValidationError):
        admin.ContractorEditIn(trades=["plumbing", "wizardry"])
    assert admin.ContractorEditIn(trades=["vendor", "vendor"]).trades == ["vendor"]
    assert "vendor" in cm.TRADE_LABELS and "vendor" in cm.SUB_TRADES
