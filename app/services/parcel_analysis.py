"""AI highest-and-best-use analyses for parcels — generation, caching, nightly job.

Shared by `POST /analyze/parcel/{tms}` and the scheduled parcel-estimates job.

Analyses carry a `version`. Rows in `parcel_analyses` whose analysis is not the
current ANALYSIS_VERSION are stale: they are regenerated (and overwritten in
place) on the next request or nightly run, and are not served from the cache
endpoint.
"""

import asyncio
import json
import logging
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any, Callable, Awaitable, Optional

import anthropic
from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import get_settings
from app.models.database import ParcelAnalysis, get_session_factory
from app.services.parcel_context import ParcelContext, load_context, load_contexts
from app.services.parcels import fetch_home_parcel_features, last_sale, rank_parcels, _js_parse_float
from app.services.zoning import describe_zoning, lookup_parcel_zoning
from app.services.ai_text import response_text

logger = logging.getLogger("sitescan.parcel_analysis")

# v1: original schema (total_development_cost excluded land).
# v2: total_development_cost includes land acquisition; proforma.land_cost added.
# v3: the model supplies assumptions only (GSF, $/SF, soft %, NOI, cap rate) and
#     zoning fit; cost, value, profit on cost and the recommendation are computed
#     here. Prompt includes City zoning, height district and overlays.
# v4: scenarios can be for-sale ("exit": "sell": saleable SF x sale price) as well as
#     hold (NOI / cap rate); the pro forma adds construction financing and land carry
#     during approvals, and reports break-even values. v3 analyses are still served,
#     recomputed with financing, until regenerated.
#     Analyses also carry `inputs_key` (parcel_context): when the parcel's recent sale or
#     its filed project changes, the analysis is regenerated.
ANALYSIS_VERSION = 4
SERVABLE_VERSIONS = (3, 4)

# Financing assumptions applied in code (the model doesn't pick these).
FINANCING = {
    "interest_rate": 0.075,     # construction loan rate
    "loan_to_cost": 0.65,
    "loan_fee_pct": 0.01,
    "avg_draw": 0.55,           # average share of the loan outstanding while building
}
ENTITLEMENT_MONTHS = {"by_right": 6, "needs_approval": 15, "not_allowed": 24}
DEFAULT_SELLING_COST = 0.06
DEFAULT_MODEL = "claude-sonnet-5-5"
# Thinking (on by default for Sonnet 5.5) counts toward max_tokens; leave room for it
# plus the JSON answer. 16k is the recommended ceiling for non-streaming requests.
MAX_TOKENS = 16000
ATTEMPTS = 2
# A scenario "pencils" when profit on cost clears this (15%).
PENCIL_THRESHOLD = 0.15
ZONING_FITS = ("by_right", "needs_approval", "not_allowed")

JOB_TOP_N = 50
JOB_CONCURRENCY = 3
# Stored analyses outside the top N whose sale or filed project changed, regenerated per run.
JOB_REFRESH_LIMIT = 25
# Arbitrary constant key for pg_try_advisory_lock so only one replica runs the job.
_JOB_LOCK_KEY = 7_324_115_002


class AnalysisError(Exception):
    """AI analysis could not be produced."""


class AnalysisInvalidJSON(AnalysisError):
    """The model's response was not valid JSON."""


SYSTEM_PROMPT = """You are a commercial real estate development analyst for Charleston, SC.
Given a parcel's data and its zoning, propose 2-3 realistic development scenarios and give the
underwriting ASSUMPTIONS for each. Do not compute totals, value or profit: the application
calculates the pro forma from your assumptions, so every number must be defensible on its own.
Respond with valid JSON matching exactly this structure:
{
  "summary": "1-2 sentence overview of the opportunity",
  "location_context": "Brief description of the neighborhood/submarket",
  "scenarios": [
    {
      "name": "Scenario name",
      "use_type": "e.g. Boutique Hotel, Mixed-Use Retail/Office, Multifamily",
      "description": "2-3 sentences on why this use fits and market demand",
      "zoning_fit": "by_right | needs_approval | not_allowed",
      "if_rezoned": false,
      "as_proposed": false,
      "zoning_notes": "One sentence: what the zoning allows for this scenario and what approvals it needs",
      "assumptions": {
        "exit": "hold | sell",
        "gross_sf": 0,
        "units": 0,
        "unit_label": "keys | units | homes | null",
        "hard_cost_psf": 0,
        "hard_cost_breakdown": {"sitework": 0, "structure": 0, "mep": 0, "interiors": 0, "parking": 0, "gc": 0, "contingency": 0},
        "soft_cost_pct": 0.0,
        "soft_cost_breakdown": {"arch_eng": 0.0, "permits": 0.0, "legal": 0.0, "dev_fee": 0.0, "marketing": 0.0, "ffe": 0.0, "contingency": 0.0},
        "build_months": 0,
        "stabilized_noi": 0,
        "noi_basis": "hold only: one line showing how NOI was derived, e.g. 70 keys x $285 ADR x 78% occ x 365 = $5.7M rooms rev; 32% NOI margin",
        "cap_rate": 0.0,
        "saleable_sf": 0,
        "sale_price_psf": 0,
        "selling_cost_pct": 0.06,
        "sale_basis": "sell only: one line on the price, e.g. 6 townhomes x 3,000 SF at $1,050/SF, per recent Ansonborough sales"
      }
    }
  ],
  "next_steps": ["step 1", "step 2", "step 3"]
}
Rules:
- Respect the zoning given in the prompt: base zoning, height district (stories) and overlays.
  Size gross_sf to what the lot and height limit can realistically hold. Mark zoning_fit honestly.
- In addition to the 2-3 scenarios above, add exactly one "if rezoned" scenario: the most valuable
  use the current zoning does NOT allow (for example a boutique hotel where there is no
  Accommodations Overlay, or more height or density than the district allows). Set "if_rezoned": true
  and "zoning_fit": "not_allowed", size it to what a rezoning could realistically win on this site and
  block (not to the maximum anywhere in the city), and use zoning_notes to name every approval it
  needs (rezoning, overlay, height, BAR, Council) and how likely that is. If nothing beyond the current
  zoning is plausible, skip it. All other scenarios have "if_rezoned": false.
- hard_cost_psf: current construction cost per gross SF for this building type in Charleston,
  including structured parking if the scenario needs it.
- hard_cost_breakdown: the construction estimate in $ per gross SF by line item, adding up to
  hard_cost_psf: sitework (sitework, foundations, flood-zone elevation), structure (structure and
  shell), mep, interiors (finishes and fit-out), parking (structured parking, 0 if surface or none),
  gc (general conditions and contractor fee), contingency. Fit them to this building type and site.
- soft_cost_breakdown: soft costs as fractions of hard cost by line item, adding up to
  soft_cost_pct: arch_eng (architecture and engineering), permits (permits, impact and BAR fees),
  legal (legal, accounting, insurance), dev_fee (developer fee), marketing (marketing and
  leasing), ffe (FF&E and pre-opening: hotels and furnished product, else 0), contingency.
- exit: "hold" for income property valued on NOI and a cap rate (hotels, apartments, office, retail);
  "sell" for homes, townhomes or condos built to sell. Where zoning allows residential, include at
  least one for-sale scenario: on the Peninsula, building to sell is often the highest and best use.
- soft_cost_pct: soft costs as a decimal fraction of hard cost (e.g. 0.25), covering design, permits,
  fees, FF&E and pre-opening where applicable. Do NOT include loan interest or loan fees: the
  application adds construction financing and land carry itself.
- build_months: construction duration in months.
- hold: stabilized_noi = annual NOI at stabilization, consistent with noi_basis; cap_rate = market exit
  cap rate as a percent, e.g. 7.0. Leave the sell fields 0.
- sell: saleable_sf = total SF sold (net of common areas); sale_price_psf = expected average sale price
  per saleable SF in this submarket; selling_cost_pct = commissions and closing as a fraction (about
  0.06). Leave stabilized_noi and cap_rate 0.
- Use whole numbers for gross_sf, units, hard_cost_psf, stabilized_noi, saleable_sf, sale_price_psf and build_months.
- If the prompt includes a "Project on file" section, the site already has a project before the
  City. Make the FIRST scenario that project as filed: set "as_proposed": true, name it
  "As proposed: <project name>", and take its use, size (keys, units, gross SF, stories) and
  parking from the newest filing or research note that states them; later filings and notes
  supersede earlier ones. Infer only what the filings don't state, and say which numbers are
  inferred in its description. Its zoning_fit reflects the approvals it has or still needs. The
  other scenarios are alternatives; all have "as_proposed": false.
- If the prompt says the current owner bought the site, write the summary from that owner's
  point of view (they control the site and paid that price); do not describe it as available.
- Be realistic, not optimistic: it is fine for a scenario not to pencil.
Respond with the JSON object only."""


# Cost line items. Hard items are $ per gross SF; soft items are fractions of hard cost.
# The shares are a typical split, used to show detail when only a total is given.
HARD_ITEMS = {
    "sitework": ("Sitework & foundations", 0.08),
    "structure": ("Structure & shell", 0.32),
    "mep": ("Mechanical, electrical & plumbing", 0.22),
    "interiors": ("Interiors & finishes", 0.20),
    "parking": ("Structured parking", 0.0),
    "gc": ("General conditions & contractor fee", 0.10),
    "contingency": ("Construction contingency", 0.08),
}
SOFT_ITEMS = {
    "arch_eng": ("Architecture & engineering", 0.28),
    "permits": ("Permits & impact fees", 0.14),
    "legal": ("Legal, accounting & insurance", 0.12),
    "dev_fee": ("Developer fee", 0.16),
    "marketing": ("Marketing & leasing", 0.10),
    "ffe": ("FF&E & pre-opening", 0.10),
    "contingency": ("Soft-cost contingency", 0.10),
}


def _line_items(raw: Any, items: dict, as_fraction: bool = False) -> Optional[dict]:
    """Stated line items by key (unknown keys and negatives dropped); None if none are usable."""
    if not isinstance(raw, dict):
        return None
    out = {}
    for k in items:
        v = _num(raw.get(k))
        if v is not None and v >= 0:
            out[k] = v / 100 if as_fraction and v > 1 else v     # 6 (percent) -> 0.06
    return out if sum(out.values()) > 0 else None


def cost_detail(gsf: float, psf: float, soft_pct: float, hard_items: Optional[dict], soft_items: Optional[dict]) -> dict:
    """Hard and soft cost by line item. Stated items are shown as given; otherwise the total
    is split by typical shares (`basis` says which)."""
    hard_total = gsf * psf
    hard = [{"key": k, "label": label, "psf": round(v, 2), "amount": int(round(v * gsf))}
            for k, (label, share) in HARD_ITEMS.items()
            for v in [hard_items.get(k, 0.0) if hard_items else psf * share] if v > 0]
    soft = [{"key": k, "label": label, "pct": round(v, 4), "amount": int(round(v * hard_total))}
            for k, (label, share) in SOFT_ITEMS.items()
            for v in [soft_items.get(k, 0.0) if soft_items else soft_pct * share] if v > 0]
    return {"hard": hard, "soft": soft,
            "hard_basis": "stated" if hard_items else "typical", "soft_basis": "stated" if soft_items else "typical"}


def land_basis(parcel: dict) -> int:
    """Land acquisition basis: what the current owner paid when the last deed is a recent real
    sale (parcels.last_sale), else appraised land value (LAND_APPR), else total appraisal
    (APPRVAL), else for a $0-assessed exempt lot the estimate from nearby assessed land (LAND_EST)."""
    sale = last_sale(parcel)
    if sale:
        return int(round(sale["price"]))
    return int(round(_js_parse_float(parcel.get("LAND_APPR")) or _js_parse_float(parcel.get("APPRVAL"))
                     or _js_parse_float(parcel.get("LAND_EST"))))


def land_basis_source(parcel: dict) -> str:
    """"sale" (price the owner paid), "assessor" or "estimate" (exempt lot, from nearby land)."""
    if last_sale(parcel):
        return "sale"
    if _js_parse_float(parcel.get("LAND_APPR")) or _js_parse_float(parcel.get("APPRVAL")):
        return "assessor"
    return "estimate"


def _fmt_date(iso: str) -> str:
    try:
        return datetime.fromisoformat(iso).strftime("%B %-d, %Y")
    except ValueError:
        return iso


def build_prompt(parcel: dict, zoning: Optional[dict] = None, context: Optional[ParcelContext] = None,
                 land_override: Optional[float] = None) -> str:
    """`land_override` is the price a prospective buyer would pay (prospect pro formas)."""
    addr = " ".join(filter(None, [str(parcel.get("HOUSE") or ""), str(parcel.get("STREET") or "")])).strip()
    if not addr:
        addr = "No street address (parcel only)"
    land = float(land_override) if land_override else float(land_basis(parcel))
    imp = _js_parse_float(parcel.get("IMP_APPR"))
    total = _js_parse_float(parcel.get("APPRVAL")) or (land + imp)
    yr = parcel.get("YRBUILT", "unknown")
    genuse = parcel.get("GENUSE", "General Commercial")
    owner = parcel.get("OWNER", "Unknown")
    tms = parcel.get("TMS") or parcel.get("PARCELID", "")
    acres = _js_parse_float(parcel.get("GISACRES") or parcel.get("LGLACRES"))
    acres_line = f"\nLot Size: {acres:.2f} acres ({acres * 43560:,.0f} SF)" if acres else ""
    city = parcel.get("CITY")
    city_line = f"\nMunicipality: {city}" if city else ""
    sale = last_sale(parcel)
    sale_line = ""
    if sale:
        deed = f" (deed {sale['deed']})" if sale.get("deed") else ""
        sale_line = (f"\nLast Sale: ${sale['price']:,.0f} on {_fmt_date(sale['date'])}{deed}. "
                     "The current owner already bought and controls the site.")
    assessed = _js_parse_float(parcel.get("LAND_APPR")) or _js_parse_float(parcel.get("APPRVAL"))
    estimated = _js_parse_float(parcel.get("LAND_EST")) or land
    assessed_line = (f"not assessed (tax-exempt owner); estimated ${estimated:,.0f} from assessed land nearby"
                     if parcel.get("EXEMPT") else f"${assessed or land:,.0f}")
    project = f"\n\n{context.project}" if context and context.project else ""
    if context and context.owner:
        project = f"\n\n{context.owner}{project}"
    land_note = (f"A prospective buyer is pricing this site: the pro forma will use ${land:,.0f}, the price "
                 "they would pay, as the land cost. Write for that buyer." if land_override
                 else f"The pro forma will use ${land:,.0f}, the price the current owner paid, as the land cost."
                 if sale else f"The pro forma will use ${land:,.0f} as the land cost.")

    return f"""Analyze this Charleston County, SC commercial parcel:

Address: {addr}
TMS: {tms}{city_line}
Current Use: {genuse}
Owner: {owner}
Land Value (assessor): {assessed_line}{sale_line}
Improvements Value: ${imp:,.0f}
Total Appraised Value: ${total:,.0f}
Year Built: {yr}{acres_line}
Improvement Ratio: {round(imp / total * 100) if total else 0}% (lower = more opportunity)

{describe_zoning(zoning)}{project}

{land_note} Give 2-3 scenarios that fit this zoning{", the first being the project on file" if context and context.project else ""}."""


def is_current(analysis: Any, inputs_key: Optional[str] = None) -> bool:
    """True if a stored analysis was generated with the current schema/prompt version and,
    when `inputs_key` is given, from the parcel's current sale and filed project."""
    return (isinstance(analysis, dict) and analysis.get("version") == ANALYSIS_VERSION
            and (inputs_key is None or (analysis.get("inputs_key") or "") == inputs_key))


def inputs_changed(analysis: Any, inputs_key: str) -> bool:
    """A stored analysis predates the parcel's current sale or filed project."""
    return isinstance(analysis, dict) and (analysis.get("inputs_key") or "") != inputs_key


def _num(v: Any) -> Optional[float]:
    if isinstance(v, bool):
        return None
    if isinstance(v, (int, float)):
        return float(v)
    if isinstance(v, str):
        try:
            return float(v.replace(",", "").replace("$", "").replace("%", "").strip())
        except ValueError:
            return None
    return None


def _build_months(gsf: float, given: Optional[float]) -> int:
    if given and 3 <= given <= 60:
        return int(round(given))
    return 12 if gsf < 15_000 else 18 if gsf < 60_000 else 24


def build_proforma(assumptions: dict, land: float, zoning_fit: str = "by_right",
                   financing: Optional[dict] = None) -> Optional[dict]:
    """Deterministic pro forma from the model's assumptions; None if they are unusable.

    Hold: value = NOI / cap rate. Sell: net sales = saleable SF x price x (1 - selling costs).
    Total cost = land + hard + soft + financing: interest on a construction loan
    (loan-to-cost x cost, average draw over the build), land carry while approvals are
    pending, and loan fees. Break-evens solve for each input that brings profit on cost
    to PENCIL_THRESHOLD with everything else held. `financing` overrides FINANCING keys
    (interest_rate, loan_to_cost, loan_fee_pct, avg_draw) for a user's own loan terms."""
    a = assumptions or {}
    gsf, psf = _num(a.get("gross_sf")), _num(a.get("hard_cost_psf"))
    soft_pct = _num(a.get("soft_cost_pct"))
    # Itemized costs, when given, are the totals.
    hard_items = _line_items(a.get("hard_cost_breakdown"), HARD_ITEMS)
    soft_items = _line_items(a.get("soft_cost_breakdown"), SOFT_ITEMS, as_fraction=True)
    if hard_items:
        psf = sum(hard_items.values())
    if soft_items:
        soft_pct = sum(soft_items.values())
    exit_ = "sell" if str(a.get("exit") or "").strip().lower() == "sell" or (
        (_num(a.get("sale_price_psf")) or 0) > 0 and not (_num(a.get("stabilized_noi")) or 0)) else "hold"
    if not gsf or not psf or gsf <= 0 or psf <= 0:
        return None
    if soft_pct is None or soft_pct < 0:
        soft_pct = 0.0
    if soft_pct > 1:           # model gave a percent (25) instead of a fraction (0.25)
        soft_pct /= 100

    noi = cap = sale_psf = saleable = sell_pct = None
    if exit_ == "hold":
        noi, cap = _num(a.get("stabilized_noi")), _num(a.get("cap_rate"))
        if noi is None or not cap or cap <= 0:
            return None
        if cap < 1:            # model gave a fraction (0.07) instead of a percent (7.0)
            cap *= 100
    else:
        sale_psf = _num(a.get("sale_price_psf"))
        saleable = _num(a.get("saleable_sf")) or gsf * 0.85
        sell_pct = _num(a.get("selling_cost_pct"))
        sell_pct = DEFAULT_SELLING_COST if sell_pct is None or sell_pct < 0 else (sell_pct / 100 if sell_pct > 1 else sell_pct)
        if not sale_psf or sale_psf <= 0 or saleable <= 0:
            return None

    f = {**FINANCING, **{k: v for k, v in (financing or {}).items() if k in FINANCING and v is not None}}
    build = _build_months(gsf, _num(a.get("build_months")))
    entitle = ENTITLEMENT_MONTHS.get(zoning_fit, ENTITLEMENT_MONTHS["needs_approval"])
    rate, ltc = f["interest_rate"], f["loan_to_cost"]
    # Financing is linear in land and in hard+soft, which keeps the break-evens closed-form.
    fin_build = ltc * (rate * build / 12 * f["avg_draw"] + f["loan_fee_pct"])
    fin_land = fin_build + ltc * rate * entitle / 12
    hard = gsf * psf
    soft = hard * soft_pct
    financing = land * fin_land + (hard + soft) * fin_build
    total = land + hard + soft + financing

    if exit_ == "hold":
        value = noi / (cap / 100)
        gross_sales = None
    else:
        gross_sales = saleable * sale_psf
        value = gross_sales * (1 - sell_pct)       # net sales proceeds
    poc = (value - total) / total if total > 0 else None
    yoc = noi / total if exit_ == "hold" and total > 0 else None

    t = PENCIL_THRESHOLD
    needed = total * (1 + t)                       # value (or net sales) that clears the threshold
    max_land = (value / (1 + t) - (hard + soft) * (1 + fin_build)) / (1 + fin_land)
    max_hard_psf = (value / (1 + t) - land * (1 + fin_land)) / ((1 + fin_build) * (1 + soft_pct) * gsf)
    rate_step = 0.01                               # +1 point on the construction loan rate
    extra = ltc * rate_step * ((hard + soft) * build / 12 * f["avg_draw"] + land * (build / 12 * f["avg_draw"] + entitle / 12))
    poc_up = (value - total - extra) / (total + extra) if total > 0 else None
    breakeven = {
        "max_land_cost": int(round(max_land, -3)) if max_land > 0 else None,
        "max_hard_cost_psf": int(round(max_hard_psf)) if max_hard_psf > 0 else None,
        "rate_plus_1pt_profit_on_cost": round(poc_up, 4) if poc_up is not None else None,
    }
    if exit_ == "hold":
        breakeven["stabilized_noi"] = int(round(needed * cap / 100, -3))
        breakeven["noi_change_pct"] = round((needed * cap / 100) / noi - 1, 4) if noi else None
        breakeven["exit_cap_rate"] = round(noi / needed * 100, 2) if needed else None
    else:
        breakeven["sale_price_psf"] = int(round(needed / ((1 - sell_pct) * saleable)))
        breakeven["sale_price_change_pct"] = round(breakeven["sale_price_psf"] / sale_psf - 1, 4)

    return {
        "exit": exit_,
        "land_cost": int(round(land)),
        "estimated_hard_cost": int(round(hard)),
        "soft_costs": int(round(soft)),
        "hard_cost_psf": round(psf, 2),
        "soft_cost_pct": round(soft_pct, 4),
        "gross_sf": int(round(gsf)),
        "cost_detail": cost_detail(gsf, psf, soft_pct, hard_items, soft_items),
        "financing_cost": int(round(financing)),
        "total_development_cost": int(round(total)),
        "stabilized_noi": int(round(noi)) if noi is not None else None,
        "cap_rate": round(cap, 2) if cap is not None else None,
        "gross_sales": int(round(gross_sales)) if gross_sales is not None else None,
        "sale_price_psf": int(round(sale_psf)) if sale_psf else None,
        "saleable_sf": int(round(saleable)) if saleable else None,
        "selling_cost_pct": round(sell_pct, 3) if sell_pct is not None else None,
        "projected_value": int(round(value)),
        "profit": int(round(value - total)),
        "profit_on_cost": round(poc, 4) if poc is not None else None,
        "profit_margin": f"{round(poc * 100)}%" if poc is not None else None,
        "yield_on_cost": round(yoc * 100, 2) if yoc is not None else None,
        "pencils": poc is not None and poc >= PENCIL_THRESHOLD,
        "financing": {"interest_rate": rate, "loan_to_cost": ltc, "build_months": build, "entitlement_months": entitle,
                      "avg_draw": f["avg_draw"], "loan_fee_pct": f["loan_fee_pct"],
                      # The two parts of financing_cost, for the "how it's calculated" view.
                      "on_construction": int(round((hard + soft) * fin_build)), "on_land": int(round(land * fin_land))},
        "breakeven": breakeven,
    }


def finalize_analysis(analysis: dict, basis: int, zoning: Optional[dict] = None,
                      version: Optional[int] = None, financing: Optional[dict] = None) -> dict:
    """Compute every scenario's pro forma, pick the recommendation and stamp the version.

    The recommended scenario is the highest profit on cost among scenarios the
    zoning allows (by right or with approval); if none is allowed, the best overall.
    `pencils` says whether that recommendation clears PENCIL_THRESHOLD.
    """
    scenarios = []
    for s in analysis.get("scenarios") or []:
        if not isinstance(s, dict):
            continue
        fit = str(s.get("zoning_fit") or "").strip().lower().replace(" ", "_")
        s["zoning_fit"] = fit if fit in ZONING_FITS else "needs_approval"
        s["if_rezoned"] = s.get("if_rezoned") is True
        s["as_proposed"] = s.get("as_proposed") is True and not s["if_rezoned"]
        if s["if_rezoned"]:
            s["zoning_fit"] = "not_allowed"     # never recommended; carried 24 months of approvals
        assumptions = s.get("assumptions")
        pf = build_proforma(assumptions if isinstance(assumptions, dict) else {}, float(basis), s["zoning_fit"], financing)
        if pf is None:
            continue
        s["proforma"] = pf
        scenarios.append(s)
    analysis["scenarios"] = scenarios

    def poc(s):
        return s["proforma"]["profit_on_cost"] if s["proforma"]["profit_on_cost"] is not None else float("-inf")
    allowed = [s for s in scenarios if s["zoning_fit"] != "not_allowed"]
    best = max(allowed or scenarios, key=poc, default=None)
    analysis["recommended_scenario"] = best["name"] if best else None
    analysis["pencils"] = bool(best and best["proforma"]["pencils"])
    analysis["pencil_threshold"] = PENCIL_THRESHOLD
    analysis["zoning"] = zoning
    analysis["land_basis"] = int(basis)
    analysis["model"] = analysis.get("model") or model_name()
    analysis["version"] = version or ANALYSIS_VERSION
    return analysis


REZONING_PROMPT_REV = 1   # analyses from this prompt revision were asked for an "if rezoned" scenario


def is_servable(analysis: Any) -> bool:
    """Shown to users (v3 is recomputed with the current pro forma); see is_current."""
    return isinstance(analysis, dict) and analysis.get("version") in SERVABLE_VERSIONS


def refinalize(analysis: dict) -> dict:
    """Recompute a stored analysis's pro forma with the current code (financing, break-evens)."""
    import copy
    a = copy.deepcopy(analysis)
    return finalize_analysis(a, int(a.get("land_basis") or 0), a.get("zoning"), version=a.get("version"))


def model_name() -> str:
    try:
        return get_settings().parcel_analysis_model or DEFAULT_MODEL
    except Exception:
        return DEFAULT_MODEL


def _parse_json(raw: str) -> dict:
    raw = raw.strip()
    if raw.startswith("```"):
        raw = raw.split("```")[1]
        if raw.startswith("json"):
            raw = raw[4:]
    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        start, end = raw.find("{"), raw.rfind("}")
        if start == -1 or end <= start:
            raise
        data = json.loads(raw[start:end + 1])
    if not isinstance(data, dict):
        raise json.JSONDecodeError("expected a JSON object", raw, 0)
    return data


async def generate_analysis(
    parcel: dict,
    tms: str,
    api_key: Optional[str] = None,
    client: Optional[Any] = None,
    zoning_lookup: Optional[Callable[[dict, str], Awaitable[Optional[dict]]]] = None,
    context: Optional[ParcelContext] = None,
    land_override: Optional[float] = None,
) -> dict:
    """Look up zoning, call Claude for one parcel and return a finalized current-version analysis.

    Raises AnalysisInvalidJSON / AnalysisError. Pass `client` to reuse an
    AsyncAnthropic instance (the nightly job) or to inject a mock in tests, and
    `zoning_lookup` to stub the City zoning service.
    """
    zoning = await (zoning_lookup or lookup_parcel_zoning)(parcel, tms)
    model = model_name()
    if client is None:
        client = anthropic.AsyncAnthropic(api_key=api_key or get_settings().anthropic_api_key)
    prompt = build_prompt(parcel, zoning, context, land_override)
    # One retry: overloads and the odd malformed or cut-off answer usually clear on a second try.
    for attempt in range(1, ATTEMPTS + 1):
        try:
            message = await client.messages.create(
                model=model,
                max_tokens=MAX_TOKENS,
                system=SYSTEM_PROMPT,
                messages=[{"role": "user", "content": prompt}],
            )
            raw = response_text(message)
        except Exception as e:
            logger.error(f"Claude API error for TMS {tms} (attempt {attempt}): {type(e).__name__}: {e}")
            if attempt < ATTEMPTS:
                continue
            raise AnalysisError(f"AI analysis failed: {str(e)[:200]}") from e
        try:
            analysis = _parse_json(raw)
            break
        except json.JSONDecodeError as e:
            stop = getattr(message, "stop_reason", None)
            logger.error(f"Claude returned invalid JSON for TMS {tms} (attempt {attempt}, stop_reason={stop}): {e}")
            if attempt < ATTEMPTS:
                continue
            raise AnalysisInvalidJSON("AI returned invalid response") from e
    analysis["model"] = model
    analysis["rezoning_checked"] = REZONING_PROMPT_REV
    analysis["land_basis_source"] = "asking" if land_override else land_basis_source(parcel)
    analysis["last_sale"] = last_sale(parcel)
    analysis["project_on_file"] = ({"key": context.project_key, "title": context.project_title}
                                   if context and context.project else None)
    analysis["inputs_key"] = context.inputs_key if context else ParcelContext(sale=last_sale(parcel)).inputs_key
    return finalize_analysis(analysis, int(round(land_override)) if land_override else land_basis(parcel), zoning)


async def get_analysis_row(db: AsyncSession, tms: str) -> Optional[ParcelAnalysis]:
    return (await db.execute(select(ParcelAnalysis).where(ParcelAnalysis.tms == tms))).scalar_one_or_none()


async def save_analysis(db: AsyncSession, tms: str, parcel: dict, analysis: dict) -> dict:
    """Insert or overwrite the row for `tms`; returns the analysis now stored.

    Tolerates the unique-constraint race (another request/replica inserting the
    same TMS concurrently): on IntegrityError it re-reads the winner's row,
    keeps it if it is current, otherwise overwrites it. Caller commits.
    """
    row = await get_analysis_row(db, tms)
    if row is not None:
        row.parcel_data = parcel
        row.analysis = analysis
        row.updated_at = datetime.utcnow()
        await db.flush()
        return analysis

    db.add(ParcelAnalysis(tms=tms, parcel_data=parcel, analysis=analysis))
    try:
        await db.flush()
        return analysis
    except IntegrityError:
        await db.rollback()
        row = await get_analysis_row(db, tms)
        if row is None:  # winner vanished; nothing sensible to do but retry once
            db.add(ParcelAnalysis(tms=tms, parcel_data=parcel, analysis=analysis))
            await db.flush()
            return analysis
        if is_current(row.analysis):
            return row.analysis
        row.parcel_data = parcel
        row.analysis = analysis
        row.updated_at = datetime.utcnow()
        await db.flush()
        return analysis


# ─── NIGHTLY JOB ─────────────────────────────────────────────────────────────

@asynccontextmanager
async def _single_runner_lock(session_factory, key: int = _JOB_LOCK_KEY):
    """Postgres session advisory lock so only one replica runs the job at a time.

    Yields True if this process should run. Non-Postgres DBs (local sqlite)
    always run. Lock is released explicitly (pooled connections aren't closed).
    """
    async with session_factory() as probe:
        dialect = (await probe.connection()).dialect.name
    if dialect != "postgresql":
        yield True
        return
    async with session_factory() as session:
        conn = await session.connection()
        got = bool(await conn.scalar(text("SELECT pg_try_advisory_lock(:k)"), {"k": key}))
        try:
            yield got
        finally:
            if got:
                try:
                    await conn.execute(text("SELECT pg_advisory_unlock(:k)"), {"k": key})
                    await session.commit()
                except Exception as e:  # connection dropped -> lock already released
                    logger.warning(f"Parcel estimates: advisory unlock failed: {e}")


async def run_parcel_estimates_job(
    top_n: int = JOB_TOP_N,
    concurrency: int = JOB_CONCURRENCY,
    *,
    fetch_features: Callable[[], Awaitable[list]] = fetch_home_parcel_features,
    client: Optional[Any] = None,
    session_factory=None,
) -> dict:
    """Generate current-version analyses for the top-ranked Home page parcels that lack one.

    Returns a summary dict (also logged). Never raises.
    """
    summary = {"fetched": 0, "ranked": 0, "top": 0, "already_current": 0,
               "to_generate": 0, "generated": 0, "failed": 0, "skipped": None}
    settings = get_settings()
    if not settings.anthropic_api_key and client is None:
        summary["skipped"] = "no_api_key"
        logger.info("Parcel estimates job skipped: ANTHROPIC_API_KEY not configured")
        return summary

    session_factory = session_factory or get_session_factory()
    try:
        async with _single_runner_lock(session_factory) as should_run:
            if not should_run:
                summary["skipped"] = "locked"
                logger.info("Parcel estimates job skipped: another replica holds the lock")
                return summary
            await _run_job_body(summary, top_n, concurrency, fetch_features, client, session_factory, settings)
    except Exception as e:
        summary["skipped"] = f"error: {type(e).__name__}"
        logger.error(f"Parcel estimates job failed: {e}", exc_info=True)
    return summary


async def _run_job_body(summary, top_n, concurrency, fetch_features, client, session_factory, settings):
    logger.info("=== Parcel estimates job starting ===")
    features = await fetch_features()
    summary["fetched"] = len(features)
    # Parcels an admin hid aren't analyzed; the others carry the admin's owner and notes.
    from app.services.parcel_edits import apply_edits, load_parcel_edits
    async with session_factory() as session:
        features = apply_edits(features, await load_parcel_edits(session, force=True))
    # Parcels with a recent new-construction permit aren't opportunities (the
    # assessor just hasn't caught up); don't spend AI calls on them.
    ranked = [p for p in rank_parcels(features) if not p.get("CONSTRUCTION")]
    summary["ranked"] = len(ranked)
    # Same as the frontend: take the top N, then drop rows without a TMS.
    top = [p for p in ranked[:top_n] if p.get("TMS")]
    summary["top"] = len(top)

    tms_list = [str(p["TMS"]) for p in top]
    props_list = [(f or {}).get("properties") or {} for f in features]
    by_tms = {str(p["TMS"]): p for p in props_list if p.get("TMS")}
    async with session_factory() as session:
        rows = (await session.execute(
            select(ParcelAnalysis.tms, ParcelAnalysis.analysis).where(ParcelAnalysis.tms.in_(tms_list))
        )).all() if tms_list else []
        # Stored analyses for any listed parcel: regenerate those whose sale or filed project changed.
        stored = (await session.execute(select(ParcelAnalysis.tms, ParcelAnalysis.analysis))).all()
        stale_others = [by_tms[t] for t, a in stored if t in by_tms and t not in tms_list and is_servable(a)]
        contexts = await load_contexts(session, top + stale_others)
    key = lambda p: contexts[str(p["TMS"])].inputs_key if str(p["TMS"]) in contexts else ""
    current = {tms for tms, analysis in rows if is_current(analysis, key(by_tms.get(tms, {"TMS": tms})))}
    todo = [p for p in top if str(p["TMS"]) not in current]
    summary["already_current"] = len(top) - len(todo)
    stored_by_tms = dict(stored)
    changed = [p for p in stale_others if inputs_changed(stored_by_tms[str(p["TMS"])], key(p))]
    summary["inputs_changed"] = len(changed)
    todo += changed[:JOB_REFRESH_LIMIT]
    summary["to_generate"] = len(todo)

    if client is None:
        client = anthropic.AsyncAnthropic(api_key=settings.anthropic_api_key)
    sem = asyncio.Semaphore(concurrency)

    async def work(parcel: dict):
        tms = str(parcel["TMS"])
        async with sem:
            try:
                # Re-check: a user request or another replica may have filled it meanwhile.
                async with session_factory() as session:
                    row = await get_analysis_row(session, tms)
                    if row is not None and is_current(row.analysis, key(parcel)):
                        summary["already_current"] += 1
                        summary["to_generate"] -= 1
                        return
                analysis = await generate_analysis(parcel, tms, client=client, context=contexts.get(tms))
                async with session_factory() as session:
                    await save_analysis(session, tms, parcel, analysis)
                    await session.commit()
                summary["generated"] += 1
            except Exception as e:
                summary["failed"] += 1
                logger.warning(f"Parcel estimates: TMS {tms} failed: {e}")

    await asyncio.gather(*(work(p) for p in todo))
    logger.info(
        "=== Parcel estimates job complete: %d parcels fetched, %d scored >= 55, top %d, "
        "%d already current, %d generated, %d failed ===",
        summary["fetched"], summary["ranked"], summary["top"],
        summary["already_current"], summary["generated"], summary["failed"],
    )
