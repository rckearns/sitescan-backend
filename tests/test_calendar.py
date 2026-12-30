"""Calendar: bid deadlines, pipeline solicitation deadlines and board meetings by date."""
import asyncio
import sys
from datetime import date, datetime
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import StaticPool

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.models.database import (  # noqa: E402
    Base, BoardAgenda, BoardAgendaItem, PipelineEventRow, PipelineProject, Project,
)
from app.routers import calendar as cal  # noqa: E402


def run(coro):
    return asyncio.run(coro)


async def _seeded():
    engine = create_async_engine("sqlite+aiosqlite://", poolclass=StaticPool, connect_args={"check_same_thread": False})
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    sf = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    async with sf() as s:
        bid = dict(source_id="scbo", status="Open", is_active=True, agency="College of Charleston")
        s.add_all([
            Project(external_id="1", title="Simons Center Roof Replacement", deadline=datetime(2027, 1, 12, 14, 0), value=2e6, **bid),
            Project(external_id="2", title="Closed bid", deadline=datetime(2027, 1, 13), **{**bid, "status": "Closed"}),
            Project(external_id="3", title="Too late", deadline=datetime(2027, 3, 1), **bid),
            Project(external_id="4", title="A permit, not a bid", deadline=datetime(2027, 1, 14), source_id="charleston-permits", status="Open", is_active=True),
            # SCBO is statewide: an Upstate bid stays off the calendar; MUSC is kept by its agency code.
            Project(external_id="5", title="Gym Roof", deadline=datetime(2027, 1, 15), source_id="scbo", status="Accepting Bids", is_active=True,
                    agency="Greenville County Schools", location="Greenville"),
        ])
        proj = PipelineProject(project_key="PIP:H15.9689", title="Project 205 Student Housing", owner="College of Charleston", city="Charleston", estimate=90e6)
        s.add(proj)
        await s.flush()
        s.add_all([
            PipelineEventRow(project_id=proj.id, source="scbo-ae", external_id="a", stage="cmr-solicitation",
                             title="CM at Risk services", deadline=datetime(2027, 1, 20, 15, 30)),
            # The same solicitation as bid 1: listed once.
            PipelineEventRow(project_id=proj.id, source="scbo-construction", external_id="b", stage="bid",
                             title="Simons Center Roof Replacement", deadline=datetime(2027, 1, 12, 14, 0)),
        ])
        trc = BoardAgenda(external_id="_01072027-1", board_code="TRC", meeting_date=datetime(2027, 1, 7), pdf_url="https://x/trc", item_count=2)
        barl = BoardAgenda(external_id="_01132027-2", board_code="BAR-L", meeting_date=datetime(2027, 1, 13), pdf_url="https://x/barl", item_count=0, parse_ok=False)
        s.add_all([trc, barl])
        await s.flush()
        s.add_all([
            BoardAgendaItem(agenda_id=trc.id, item_number=1, address="12 Minor St", request_text="Fence", score=5),
            BoardAgendaItem(agenda_id=trc.id, item_number=2, address="445 Meeting St", request_text="Site plan for 300 units", score=80, stage="final"),
            # BAR-L's agenda is the packet: its items come from the GC pipeline's reading of it.
            PipelineEventRow(project_id=proj.id, source="board", external_id="_01132027-2:BAR2026-1", stage="board-concept",
                             title="Board of Architectural Review - Large: 131 Columbus Street - Requesting Preliminary Approval of a new hotel.",
                             address="131 Columbus Street", event_date=datetime(2027, 1, 13),
                             extra={"agenda_id": "_01132027-2", "case_number": "BAR2026-1", "score": 58, "stage_label": "preliminary"}),
        ])
        await s.commit()
    return sf


def test_calendar_lists_deadlines_and_meetings_in_date_order():
    async def go():
        sf = await _seeded()
        async with sf() as db:
            return await cal.calendar(date(2027, 1, 1), date(2027, 1, 31), SimpleNamespace(id=1), db)
    out = run(go())
    assert out["counts"] == {"hearing": 2, "bid": 1, "solicitation": 1}
    assert [(e["date"], e["kind"]) for e in out["events"]] == [
        ("2027-01-07", "hearing"), ("2027-01-12", "bid"), ("2027-01-13", "hearing"), ("2027-01-20", "solicitation")]
    trc, bid, barl, sol = out["events"]
    assert bid["title"] == "Simons Center Roof Replacement" and bid["time"] == "14:00" and bid["value"] == 2e6
    assert trc["title"] == "Technical Review Committee meeting" and trc["subtitle"] == "2 agenda items" and trc["time"] is None
    assert [i["address"] for i in trc["items"]] == ["445 Meeting St", "12 Minor St"]       # best first
    assert barl["items"][0]["address"] == "131 Columbus Street"
    assert barl["items"][0]["request"] == "Requesting Preliminary Approval of a new hotel."
    assert sol["title"] == "Project 205 Student Housing" and sol["subtitle"].startswith("CM at Risk · College of Charleston")
    assert sol["time"] == "15:30" and sol["value"] == 90e6


def test_range_is_bounded():
    async def go():
        sf = await _seeded()
        async with sf() as db:
            for start, end in ((date(2027, 2, 1), date(2027, 1, 1)), (date(2025, 1, 1), date(2027, 1, 1))):
                with pytest.raises(HTTPException):
                    await cal.calendar(start, end, SimpleNamespace(id=1), db)
            return await cal.calendar(date(2027, 1, 12), date(2027, 1, 12), SimpleNamespace(id=1), db)
    assert [e["kind"] for e in run(go())["events"]] == ["bid"]
