"""Prospect pro formas: math with the buyer's price and loan terms, AI suggestions that
leave the shared estimate alone, and private saves. In-memory SQLite, mocked AI."""
import asyncio
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from pydantic import ValidationError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import StaticPool

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.models.database import Base, ParcelAnalysis  # noqa: E402
from app.routers import prospect  # noqa: E402
from app.services import parcel_analysis as pa  # noqa: E402
from tests.test_parcel_estimates import FakeClient, _no_zoning  # noqa: E402

HOLD = {"gross_sf": 40_000, "hard_cost_psf": 300, "soft_cost_pct": 0.25, "stabilized_noi": 1_500_000, "cap_rate": 7.0}
SELL = {"exit": "sell", "gross_sf": 20_000, "hard_cost_psf": 350, "soft_cost_pct": 0.2, "saleable_sf": 17_000, "sale_price_psf": 1_000}
PARCEL = {"TMS": "4600802002", "HOUSE": "612", "STREET": "KING", "OWNER": "U HAUL REAL ESTATE COMPANY",
          "LAND_APPR": 25_574_375, "IMP_APPR": 90_400, "APPRVAL": 25_664_775, "GISACRES": 1.51}
ME, OTHER = SimpleNamespace(id=1), SimpleNamespace(id=2)


def run(coro):
    return asyncio.run(coro)


async def _factory():
    engine = create_async_engine("sqlite+aiosqlite://", poolclass=StaticPool, connect_args={"check_same_thread": False})
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    return async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)


def test_calculate_prices_scenarios_at_the_buyers_price():
    cheap = prospect.calculate(1_000_000, [{"name": "Office", "assumptions": HOLD}, {"name": "Condos", "assumptions": SELL}])
    dear = prospect.calculate(8_000_000, [{"name": "Office", "assumptions": HOLD}])
    office = cheap["scenarios"][0]["proforma"]
    assert office["land_cost"] == 1_000_000 and dear["scenarios"][0]["proforma"]["land_cost"] == 8_000_000
    assert office["profit_on_cost"] > dear["scenarios"][0]["proforma"]["profit_on_cost"]
    assert cheap["scenarios"][1]["proforma"]["exit"] == "sell"
    assert cheap["recommended_scenario"] in ("Office", "Condos") and cheap["pencil_threshold"] == pa.PENCIL_THRESHOLD


def test_loan_terms_change_financing_cost_only():
    base = prospect.calculate(2_000_000, [{"name": "A", "assumptions": HOLD}])["scenarios"][0]["proforma"]
    costly = prospect.calculate(2_000_000, [{"name": "A", "assumptions": HOLD}],
                                {"interest_rate": 0.10, "loan_to_cost": 0.75})["scenarios"][0]["proforma"]
    assert costly["financing_cost"] > base["financing_cost"]
    assert costly["estimated_hard_cost"] == base["estimated_hard_cost"] and costly["projected_value"] == base["projected_value"]
    assert costly["financing"]["interest_rate"] == 0.10 and base["financing"]["interest_rate"] == pa.FINANCING["interest_rate"]
    assert pa.FINANCING["interest_rate"] == 0.075          # the shared defaults are untouched


def test_unpriceable_scenario_is_kept_with_a_reason_and_never_recommended():
    out = prospect.calculate(1_000_000, [{"name": "Blank", "assumptions": {}}, {"name": "Office", "assumptions": HOLD},
                                         {"name": "Tower", "zoning_fit": "not_allowed",
                                          "assumptions": dict(HOLD, stabilized_noi=9_000_000)}])
    blank, _, tower = out["scenarios"]
    assert blank["proforma"] is None and "gross SF" in blank["problem"]
    assert tower["proforma"]["profit_on_cost"] > out["scenarios"][1]["proforma"]["profit_on_cost"]
    assert out["recommended_scenario"] == "Office"


def test_inputs_are_bounded():
    with pytest.raises(ValidationError):
        prospect.CalculateIn(price=-1, scenarios=[{"name": "A"}])
    with pytest.raises(ValidationError):
        prospect.CalculateIn(price=1, scenarios=[])
    with pytest.raises(ValidationError):
        prospect.Financing(interest_rate=7.5)              # a percent, not a fraction


def test_suggest_uses_the_asking_price_and_leaves_the_shared_estimate_alone(monkeypatch):
    monkeypatch.setattr(prospect, "get_settings", lambda: SimpleNamespace(anthropic_api_key="test"))
    monkeypatch.setattr(pa, "get_settings", lambda: SimpleNamespace(anthropic_api_key="test", parcel_analysis_model=""))
    monkeypatch.setattr(pa, "lookup_parcel_zoning", _no_zoning)
    client = FakeClient()
    monkeypatch.setattr(pa.anthropic, "AsyncAnthropic", lambda **_: client)

    async def go():
        sf = await _factory()
        async with sf() as db:
            out = await prospect.suggest_scenarios(prospect.SuggestIn(parcel=PARCEL, price=18_000_000), ME, db)
            stored = (await db.execute(select(ParcelAnalysis))).scalars().all()
            with pytest.raises(HTTPException):
                await prospect.suggest_scenarios(prospect.SuggestIn(parcel={"OWNER": "x"}, price=1), ME, db)
        return out, stored
    out, stored = run(go())
    assert stored == []
    assert out["price"] == 18_000_000 and out["analysis"]["land_basis_source"] == "asking"
    assert out["analysis"]["scenarios"][0]["proforma"]["land_cost"] == 18_000_000
    prompt = client.calls[0]["messages"][0]["content"]
    assert "will use $18,000,000, the price they would pay" in prompt
    assert "Land Value (assessor): $25,574,375" in prompt


def test_saved_proformas_are_private_to_their_owner():
    async def go():
        sf = await _factory()
        async with sf() as db:
            data = {"price": 18_000_000, "scenarios": [{"name": "Hotel", "assumptions": HOLD}]}
            mine = await prospect.save_new(prospect.SavedIn(name="612 King", tms="4600802002", data=data), ME, db)
            assert [r["name"] for r in await prospect.list_saved(ME, db)] == ["612 King"]
            assert await prospect.list_saved(OTHER, db) == []
            for call in (prospect.save_existing(mine["id"], prospect.SavedIn(name="x", data={}), OTHER, db),
                         prospect.delete_saved(mine["id"], OTHER, db)):
                with pytest.raises(HTTPException):
                    await call
            updated = await prospect.save_existing(mine["id"], prospect.SavedIn(name="612 King (U-Haul)", data=dict(data, price=20e6)), ME, db)
            assert updated["price"] == 20e6 and updated["name"] == "612 King (U-Haul)"
            await prospect.delete_saved(mine["id"], ME, db)
            assert await prospect.list_saved(ME, db) == []
            with pytest.raises(HTTPException):
                await prospect.save_new(prospect.SavedIn(name="big", data={"x": "y" * 300_000}), ME, db)
    run(go())


# ─── cost line items ─────────────────────────────────────────────────────────

def test_totals_are_split_into_typical_line_items_when_none_are_given():
    pf = pa.build_proforma(HOLD, 1_000_000)
    d = pf["cost_detail"]
    assert d["hard_basis"] == d["soft_basis"] == "typical"
    assert abs(sum(i["amount"] for i in d["hard"]) - pf["estimated_hard_cost"]) <= len(d["hard"])
    assert abs(sum(i["amount"] for i in d["soft"]) - pf["soft_costs"]) <= len(d["soft"])
    labels = [i["label"] for i in d["soft"]]
    assert labels[0] == "Architecture & engineering" and "Structured parking" not in [i["label"] for i in d["hard"]]


def test_stated_line_items_set_the_totals():
    a = dict(HOLD, hard_cost_psf=999, soft_cost_pct=0.99,
             hard_cost_breakdown={"sitework": 30, "structure": 120, "mep": 80, "interiors": 70, "parking": 40, "gc": 35, "contingency": 25, "junk": 500},
             soft_cost_breakdown={"arch_eng": 0.07, "permits": 3, "dev_fee": 0.04})     # 3 = 3 percent
    pf = pa.build_proforma(a, 1_000_000)
    assert pf["hard_cost_psf"] == 400 and pf["estimated_hard_cost"] == 400 * 40_000
    assert pf["soft_cost_pct"] == 0.14 and pf["soft_costs"] == round(0.14 * 400 * 40_000)
    d = pf["cost_detail"]
    assert d["hard_basis"] == d["soft_basis"] == "stated"
    assert {i["key"]: i["amount"] for i in d["hard"]}["parking"] == 40 * 40_000
    assert [i["key"] for i in d["soft"]] == ["arch_eng", "permits", "dev_fee"]
    # Empty or zero breakdowns fall back to the headline numbers.
    plain = pa.build_proforma(dict(HOLD, hard_cost_breakdown={"structure": 0}, soft_cost_breakdown={}), 1_000_000)
    assert plain["hard_cost_psf"] == 300 and plain["cost_detail"]["hard_basis"] == "typical"


def test_financing_parts_add_up_to_the_financing_cost():
    pf = pa.build_proforma(HOLD, 2_000_000, "needs_approval")
    f = pf["financing"]
    assert abs(f["on_construction"] + f["on_land"] - pf["financing_cost"]) <= 1
    assert f["avg_draw"] == pa.FINANCING["avg_draw"] and f["loan_fee_pct"] == pa.FINANCING["loan_fee_pct"]
    # Land carries interest through approvals too, so it costs more to finance per dollar.
    assert f["on_land"] / 2_000_000 > f["on_construction"] / (pf["estimated_hard_cost"] + pf["soft_costs"])
    assert abs(pf["profit_on_cost"] - (pf["projected_value"] - pf["total_development_cost"]) / pf["total_development_cost"]) < 1e-3
