"""Recent sales and filed projects in parcel analyses and the GC pipeline.

131 Spring St (TMS 4600802001), from Charleston County records: bought by
131 COLUMBUS NPV MCZ SPE LLC for $10,000,000 (deed dated 2022-09-27), and before
the BAR as the Lowline Hotel. In-memory SQLite, mocked AI, no network.
"""
import asyncio
import json
import sys
from datetime import date, datetime
from pathlib import Path
from types import SimpleNamespace

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import StaticPool

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.models.database import Base, ParcelAnalysis, PipelineEventRow, PipelineProject  # noqa: E402
from app.services import parcel_analysis as pa  # noqa: E402
from app.services import parcels as P  # noqa: E402
from app.services.parcel_context import load_context  # noqa: E402
from app.services.pipeline import deeds  # noqa: E402
from app.services.pipeline.events import PipelineEvent  # noqa: E402
from app.services.pipeline.notes import ResearchNote, add_notes  # noqa: E402
from app.services.pipeline.store import store_events  # noqa: E402
from tests.test_parcel_estimates import FakeClient, _ai_json, _no_zoning, _scenario  # noqa: E402

TODAY = date(2026, 12, 1)
KEY = "BOARD:4600802001"

# The county service's GeoJSON for the parcel (dates are epoch milliseconds).
RAW = {
    "type": "Feature",
    "geometry": {"type": "Polygon", "coordinates": [[[-79.94, 32.79], [-79.939, 32.79], [-79.939, 32.791], [-79.94, 32.79]]]},
    "properties": {
        P._P + "PID": "4600802001", P._C + "OWNER1": "131 COLUMBUS NPV MCZ SPE LLC", P._C + "PROP_ST_NO": "131",
        P._C + "PROP_ST_NAME": "SPRING   ", P._C + "PROP_CITY": "CHARLESTON", P._C + "CLASS_CODE": "500 - General Commercial",
        P._C + "LAND_APPR": 9999800.0, P._C + "IMP_APPR": 200.0, P._C + "APPRAISAL": 10000000.0,
        P._P + "ACRES_CAL": 0.389, P._C + "SALE_PRICE": 10000000, P._C + "DOC_DATE": 1664236800000,
        P._C + "RECORDED_DATE": 1664928000000, P._C + "DEED_BOOK_PAGE": "1141-329",
    },
}


def run(coro):
    return asyncio.run(coro)


async def _factory():
    engine = create_async_engine("sqlite+aiosqlite://", poolclass=StaticPool, connect_args={"check_same_thread": False})
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    return async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)


def _props():
    return P.county_feature_to_parcel(RAW)["properties"]


def _board_event(d=date(2026, 4, 8), title="Board of Architectural Review - Large: 131 Columbus Street - preliminary",
                 text="8-story hotel, 174 rooms"):
    return PipelineEvent(source="board", external_id=f"bar:{d}", project_key=KEY, title=title, event_date=d,
                         stage="board-concept", owner="131 Columbus NPV MCZ SPE LLC", address="131 Columbus Street",
                         location="Charleston", text=text)


# ─── county sale ─────────────────────────────────────────────────────────────

def test_county_feature_carries_the_last_deed():
    p = _props()
    assert (p["SALE_PRICE"], p["SALE_DATE"], p["DEED_BOOK"]) == (10000000, "2022-09-27", "1141-329")
    assert P.last_sale(p, TODAY) == {"price": 10000000.0, "date": "2022-09-27", "deed": "1141-329"}


def test_nominal_and_old_transfers_are_not_a_purchase():
    assert P.last_sale({"SALE_PRICE": 5, "SALE_DATE": "2025-01-01"}, TODAY) is None          # $5 deed
    assert P.last_sale({"SALE_PRICE": 2e6, "SALE_DATE": "2006-12-20"}, TODAY) is None        # 20 years ago
    assert P.last_sale({"SALE_PRICE": 2e6, "SALE_DATE": ""}, TODAY) is None
    assert P.last_sale({"SALE_PRICE": 2e6, "SALE_DATE": "2019-05-01"}, TODAY)["price"] == 2e6


def test_land_cost_is_what_the_owner_paid():
    p = dict(_props(), SALE_PRICE=12_500_000)
    assert pa.land_basis(p) == 12_500_000 and pa.land_basis_source(p) == "sale"
    unsold = dict(p, SALE_PRICE=0)
    assert pa.land_basis(unsold) == 9_999_800 and pa.land_basis_source(unsold) == "assessor"
    prompt = pa.build_prompt(p)
    assert "Last Sale: $12,500,000 on September 27, 2022 (deed 1141-329)" in prompt
    assert "already bought and controls the site" in prompt
    assert "Land Value (assessor): $9,999,800" in prompt
    assert "use $12,500,000, the price the current owner paid, as the land cost" in prompt


# ─── filed project in the analysis ───────────────────────────────────────────

def test_filed_project_goes_into_the_prompt_and_its_key_tracks_new_filings():
    async def go():
        sf = await _factory()
        async with sf() as db:
            await store_events(db, [_board_event()])
            await db.commit()
            before = await load_context(db, _props())
            await add_notes(db, [ResearchNote(project_key=KEY, date=date(2026, 11, 12),
                                              title="Lowline Hotel – revised design to BAR",
                                              text="Revised submission: 7 stories, 160 rooms, 82 parking spaces.")])
            await db.commit()
            after = await load_context(db, _props())
        return before, after
    before, after = run(go())
    assert before.project_key == KEY and "174 rooms" in before.project
    assert before.sale["price"] == 10_000_000
    # Newest first, so the revised design leads.
    assert after.project.index("160 rooms") < after.project.index("174 rooms")
    assert before.inputs_key and before.inputs_key != after.inputs_key
    prompt = pa.build_prompt(_props(), None, after)
    assert "Project on file:" in prompt and "the first being the project on file" in prompt


def test_no_sale_and_no_project_keeps_old_analyses_current():
    async def go():
        sf = await _factory()
        async with sf() as db:
            return await load_context(db, {"TMS": "P1", "LAND_APPR": 1})
    assert run(go()).inputs_key == ""
    assert not pa.inputs_changed({"version": pa.ANALYSIS_VERSION}, "")


def test_as_proposed_scenario_is_kept_and_flagged():
    proposed = _scenario("As proposed: Lowline Hotel", noi=4_000_000)
    proposed["as_proposed"] = True
    rezoned = _scenario("Taller (if rezoned)")
    rezoned.update(if_rezoned=True, as_proposed=True)
    out = pa.finalize_analysis(json.loads(_ai_json(proposed, rezoned, _scenario("Office"))), 10_000_000)
    flags = {s["name"]: s["as_proposed"] for s in out["scenarios"]}
    assert flags == {"As proposed: Lowline Hotel": True, "Taller (if rezoned)": False, "Office": False}


def test_job_regenerates_an_analysis_when_the_filed_project_changes(monkeypatch):
    monkeypatch.setattr(pa, "get_settings", lambda: SimpleNamespace(anthropic_api_key="test", parcel_analysis_model=""))
    monkeypatch.setattr(pa, "lookup_parcel_zoning", _no_zoning)
    client = FakeClient()

    async def go():
        sf = await _factory()
        props = _props()
        async with sf() as db:
            await store_events(db, [_board_event()])
            # Stored before the sale and filings were known: generated from assessor numbers only.
            db.add(ParcelAnalysis(tms="4600802001", parcel_data={}, analysis={"version": pa.ANALYSIS_VERSION}))
            await db.commit()

        async def fetch():
            return [{"properties": props}]
        first = await pa.run_parcel_estimates_job(top_n=0, fetch_features=fetch, client=client, session_factory=sf)
        second = await pa.run_parcel_estimates_job(top_n=0, fetch_features=fetch, client=client, session_factory=sf)
        async with sf() as db:
            await add_notes(db, [ResearchNote(project_key=KEY, date=date(2026, 11, 12), title="Revised design",
                                              text="7 stories, 160 rooms.")])
            await db.commit()
        third = await pa.run_parcel_estimates_job(top_n=0, fetch_features=fetch, client=client, session_factory=sf)
        async with sf() as db:
            row = (await db.execute(select(ParcelAnalysis))).scalars().one()
        return first, second, third, row.analysis
    first, second, third, analysis = run(go())
    assert first["generated"] == 1 and second["generated"] == 0 and third["generated"] == 1
    assert analysis["land_basis"] == 10_000_000 and analysis["land_basis_source"] == "sale"
    assert analysis["project_on_file"]["key"] == KEY
    assert "160 rooms" in client.calls[-1]["messages"][0]["content"]


# ─── deeds in the GC pipeline ────────────────────────────────────────────────

def test_deed_event_for_a_board_project():
    ev = deeds.sale_event(KEY, _props(), TODAY)
    assert ev.title == "Site bought by 131 COLUMBUS NPV MCZ SPE LLC for $10.0M"
    assert ev.event_date == date(2022, 9, 27) and ev.external_id == "deed:4600802001:2022-09-27"
    assert "not the construction cost" in ev.text and ev.estimate is None
    assert deeds.sale_event(KEY, dict(_props(), SALE_PRICE=5), TODAY) is None


def test_deeds_add_a_fact_without_moving_stage_or_dates():
    async def go():
        sf = await _factory()
        async with sf() as db:
            await store_events(db, [_board_event()])
            await db.commit()

        async def lookup(tms_list):
            assert tms_list == ["4600802001"]
            return {"4600802001": _props()}
        events = await deeds.fetch_deed_events(date(2026, 1, 1), session_factory=sf, lookup=lookup, today=TODAY)
        async with sf() as db:
            await store_events(db, events)
            await store_events(db, events)       # the next day's run: already stored
            await db.commit()
            project = (await db.execute(select(PipelineProject))).scalars().one()
            n = len((await db.execute(select(PipelineEventRow))).scalars().all())
        return project, n
    project, n = run(go())
    assert n == 2
    assert project.current_stage == "board-concept"
    assert project.first_event_date == datetime(2026, 4, 8) and project.last_event_date == datetime(2026, 4, 8)
    assert project.estimate is None and project.needs_classification
    assert project.title == "Board of Architectural Review"   # from the agenda item, not the deed


def test_endpoint_fills_in_the_sale_for_a_parcel_sent_without_it(monkeypatch):
    from tests.test_parcel_estimates import _load_analyze_router
    analyze = _load_analyze_router()

    async def county():
        return [{"properties": _props()}]
    monkeypatch.setattr("app.services.parcels.fetch_home_parcel_features", county)
    old_page = {"TMS": "4600802001", "LAND_APPR": 9999800}          # no SALE_* fields
    filled = run(analyze._with_sale_fields(old_page))
    assert filled["SALE_PRICE"] == 10000000 and filled["SALE_DATE"] == "2022-09-27"
    assert run(analyze._with_sale_fields({"TMS": "X", "SALE_PRICE": 0})) == {"TMS": "X", "SALE_PRICE": 0}
