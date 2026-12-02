"""County deeds as a pipeline source: when the parcel of a city board project
(BOARD:<TMS>) last sold for real money in the last SALE_BASIS_YEARS, record the
sale on the project's timeline.

The sale says the applicant already controls the site, which board agendas don't,
and gives the AI the land price so it isn't mistaken for construction cost. Like a
research note, a deed adds a fact but never moves the project's stage or dates
(store.refresh_rollup). One event per sale: a later sale adds a new one.

  fetch_deed_events(since)   async; looks up every BOARD:<TMS> project's parcel
  sale_event(key, props)     pure mapping, used by tests
"""
from __future__ import annotations

import logging
import re
from datetime import date
from typing import Awaitable, Callable, Optional

from sqlalchemy import select

from app.services.pipeline.events import DEED_SOURCE, PipelineEvent

logger = logging.getLogger("sitescan.pipeline.deeds")
_BOARD_TMS_RE = re.compile(r"^BOARD:(\d{10})$")


def _money(v: float) -> str:
    return f"${v / 1e6:.1f}M" if v >= 1e6 else f"${v / 1e3:,.0f}K"


def sale_event(project_key: str, props: dict, today: Optional[date] = None) -> Optional[PipelineEvent]:
    from app.services.parcels import last_sale
    sale = last_sale(props, today)
    if not sale:
        return None
    tms = props.get("TMS") or ""
    owner = props.get("OWNER") or "the current owner"
    address = " ".join(filter(None, [str(props.get("HOUSE") or ""), str(props.get("STREET") or "")])).strip()
    land = props.get("LAND_APPR") or 0
    total = props.get("APPRVAL") or 0
    deed = f" (deed book-page {sale['deed']})" if sale.get("deed") else ""
    text = (f"Charleston County records: {owner} bought parcel {tms}"
            f"{f' at {address}' if address else ''} for ${sale['price']:,.0f}; deed dated "
            f"{sale['date']}{deed}. The applicant already owns the site. "
            f"Assessed land ${land:,.0f}, total appraisal ${total:,.0f}. "
            "This is the land price, not the construction cost.")
    return PipelineEvent(
        source=DEED_SOURCE,
        external_id=f"{DEED_SOURCE}:{tms}:{sale['date']}",
        project_key=project_key,
        title=f"Site bought by {owner} for {_money(sale['price'])}",
        event_date=date.fromisoformat(sale["date"]),
        stage="land",
        owner=owner,
        address=address,
        text=text,
    )


async def fetch_deed_events(
    since: date,
    session_factory=None,
    lookup: Optional[Callable[[list], Awaitable[dict]]] = None,
    today: Optional[date] = None,
) -> list[PipelineEvent]:
    """Deed events for every BOARD:<TMS> project (`since` is unused: a deed is checked
    whenever its project exists; already-stored ones are skipped by store_events)."""
    from app.models.database import PipelineProject, get_session_factory
    from app.services.parcels import fetch_parcels_by_tms
    session_factory = session_factory or get_session_factory()
    async with session_factory() as db:
        keys = (await db.execute(
            select(PipelineProject.project_key).where(PipelineProject.project_key.like("BOARD:%"))
        )).scalars().all()
    by_tms = {m.group(1): k for k in keys if (m := _BOARD_TMS_RE.match(k))}
    if not by_tms:
        return []
    parcels = await (lookup or fetch_parcels_by_tms)(list(by_tms))
    events = [ev for tms, key in by_tms.items()
              if tms in parcels and (ev := sale_event(key, parcels[tms], today))]
    logger.info("Deeds: %d board parcels checked, %d with a recent sale", len(by_tms), len(events))
    return events
