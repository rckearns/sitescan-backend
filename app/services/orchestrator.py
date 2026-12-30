"""Scan orchestrator — runs scanners, deduplicates, upserts into database."""

import logging
from datetime import datetime
from typing import Optional

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.database import Project, ScanLog, User, get_session_factory
from app.services.scanners import (
    scan_sam_gov, scan_charleston_permits, scan_scbo,
    scan_charleston_bids, scan_north_charleston_permits,
    scan_mt_pleasant_permits, scan_charlotte_permits, ALL_SCANNERS,
)
from app.config import get_settings

logger = logging.getLogger("sitescan.orchestrator")


async def upsert_projects(session: AsyncSession, projects: list[dict]) -> tuple[int, int]:
    """Insert new projects or update existing ones. Returns (total, new_count)."""
    new_count = 0
    # A source can list the same record twice in one scan (Charlotte's layers overlap); two
    # inserts of one (source, id) break the unique constraint and lose the whole scan.
    unique: dict[tuple, dict] = {}
    for proj in projects:
        unique[(proj.get("source_id", ""), proj.get("external_id", ""))] = proj
    projects = list(unique.values())

    with session.no_autoflush:
        for proj in projects:
            # Check if exists
            result = await session.execute(
                select(Project).where(
                    Project.source_id == proj["source_id"],
                    Project.external_id == proj["external_id"],
                )
            )
            existing = result.scalar_one_or_none()

            if existing:
                # Update last_seen and any changed fields
                existing.last_seen = datetime.utcnow()
                existing.title = proj.get("title", existing.title)
                existing.description = proj.get("description", existing.description)
                existing.status = proj.get("status", existing.status)
                existing.match_score = proj.get("match_score", existing.match_score)
                existing.value = proj.get("value", existing.value)
                existing.category = proj.get("category", existing.category)
                existing.is_active = True
                if proj.get("deadline"):
                    existing.deadline = proj["deadline"]
                # Backfill coordinates when scanner now provides them
                if proj.get("latitude") is not None:
                    existing.latitude = proj["latitude"]
                if proj.get("longitude") is not None:
                    existing.longitude = proj["longitude"]
                if proj.get("contractor"):
                    existing.contractor = proj["contractor"]
                if proj.get("address"):
                    existing.address = proj["address"]
                    existing.location = f"{proj['address']}, Charleston, SC"
            else:
                # Insert new
                new_proj = Project(
                    source_id=proj.get("source_id", ""),
                    external_id=proj.get("external_id", ""),
                    title=proj.get("title", ""),
                    description=proj.get("description", ""),
                    location=proj.get("location", ""),
                    address=proj.get("address", ""),
                    latitude=proj.get("latitude"),
                    longitude=proj.get("longitude"),
                    value=proj.get("value"),
                    category=proj.get("category", "residential"),
                    match_score=proj.get("match_score", 50),
                    status=proj.get("status", "Open"),
                    posted_date=proj.get("posted_date"),
                    deadline=proj.get("deadline"),
                    agency=proj.get("agency", ""),
                    solicitation_number=proj.get("solicitation_number", ""),
                    naics_code=proj.get("naics_code", ""),
                    permit_number=proj.get("permit_number", ""),
                    contractor=proj.get("contractor", ""),
                    source_url=proj.get("source_url", ""),
                    raw_data=proj.get("raw_data"),
                )
                session.add(new_proj)
                new_count += 1

    await session.flush()
    return len(projects), new_count


async def run_source_scan(
    session: AsyncSession,
    source_id: str,
    sam_api_key: Optional[str] = None,
    keywords: Optional[str] = None,
    state: str = "SC",
) -> ScanLog:
    """Run a single source scanner and log results."""
    settings = get_settings()
    
    scan_log = ScanLog(
        source_id=source_id,
        started_at=datetime.utcnow(),
        status="running",
    )
    session.add(scan_log)
    await session.flush()  # persist scan_log in outer transaction

    try:
        # Use a savepoint so a DB error in one source doesn't poison the session
        async with session.begin_nested():
            projects = []

            if source_id == "sam-gov":
                key = sam_api_key or settings.sam_gov_api_key
                # Check cache — if we already scanned SAM today, skip the API call
                today_start = datetime.utcnow().replace(hour=0, minute=0, second=0, microsecond=0)
                cached = await session.execute(
                    select(Project).where(
                        Project.source_id == "sam-gov",
                        Project.last_seen >= today_start,
                    ).limit(1)
                )
                if cached.scalar_one_or_none():
                    logger.info("SAM.gov: using cached results from today")
                    all_cached = await session.execute(
                        select(Project).where(Project.source_id == "sam-gov", Project.is_active == True)
                    )
                    projects = [{"source_id": "sam-gov", "external_id": p.external_id, "title": p.title,
                                 "description": p.description, "location": p.location, "value": p.value,
                                 "category": p.category, "match_score": p.match_score, "status": p.status,
                                 "posted_date": p.posted_date, "deadline": p.deadline, "agency": p.agency,
                                 "solicitation_number": p.solicitation_number, "naics_code": p.naics_code,
                                 "source_url": p.source_url, "raw_data": p.raw_data,
                                 "latitude": p.latitude, "longitude": p.longitude}
                                for p in all_cached.scalars().all()]
                else:
                    projects = await scan_sam_gov(api_key=key, state=state, keywords=keywords)

            elif source_id == "charleston-permits":
                # Fetch permit numbers that already have contractor data so the scanner
                # can skip EnerGov for those — avoids re-enriching thousands of known
                # permits every scan (which causes EnerGov rate-limiting after bulk runs).
                existing_result = await session.execute(
                    select(Project.permit_number).where(
                        Project.source_id == "charleston-permits",
                        Project.contractor != None,
                        Project.contractor != "",
                    )
                )
                known_permit_numbers: set[str] = {row[0] for row in existing_result.fetchall() if row[0]}
                logger.info(f"charleston-permits: {len(known_permit_numbers)} permits already have contractor data, skipping EnerGov for those")
                projects = await scan_charleston_permits(
                    arcgis_url=settings.charleston_arcgis_url,
                    skip_energov_permit_numbers=known_permit_numbers,
                )
                # Only pre-clear if the scanner returned a meaningful result set.
                # If ArcGIS failed and returned [], skipping the pre-clear preserves
                # the existing active permits rather than wiping the database.
                if len(projects) > 50:
                    await session.execute(
                        update(Project)
                        .where(Project.source_id == "charleston-permits")
                        .where(Project.is_active == True)
                        .values(is_active=False)
                    )

            elif source_id == "scbo":
                today_start = datetime.utcnow().replace(hour=0, minute=0, second=0, microsecond=0)
                cached = await session.execute(
                    select(Project).where(
                        Project.source_id == "scbo",
                        Project.last_seen >= today_start,
                        # Only a read made by the current scanner counts: rows from the old
                        # one have no due date and merged ads, so they must not stand in.
                        Project.external_id.like("scbo-ad-%"),
                    ).limit(1)
                )
                if cached.scalar_one_or_none():
                    logger.info("SCBO: using cached results from today")
                    all_cached = await session.execute(
                        select(Project).where(Project.source_id == "scbo", Project.is_active == True)
                    )
                    projects = [
                        {"source_id": "scbo", "external_id": p.external_id, "title": p.title,
                         "description": p.description, "location": p.location, "value": p.value,
                         "category": p.category, "match_score": p.match_score, "status": p.status,
                         "posted_date": p.posted_date, "deadline": p.deadline, "agency": p.agency,
                         "solicitation_number": p.solicitation_number, "naics_code": p.naics_code,
                         "source_url": p.source_url, "raw_data": p.raw_data,
                         "latitude": p.latitude, "longitude": p.longitude}
                        for p in all_cached.scalars().all()
                    ]
                else:
                    projects = await scan_scbo()
                    if projects:
                        # The pages list every ad still open, so anything else has closed
                        # (or is a row from before ads were told apart by SCBO's ad id).
                        await session.execute(
                            update(Project)
                            .where(Project.source_id == "scbo", Project.is_active == True)
                            .where(Project.external_id.notin_([p["external_id"] for p in projects]))
                            .values(is_active=False)
                        )

            elif source_id == "north-charleston-permits":
                projects = await scan_north_charleston_permits()
                if len(projects) > 50:
                    await session.execute(
                        update(Project)
                        .where(Project.source_id == "north-charleston-permits")
                        .where(Project.is_active == True)
                        .values(is_active=False)
                    )

            elif source_id == "mt-pleasant-permits":
                projects = await scan_mt_pleasant_permits()
                if len(projects) > 50:
                    await session.execute(
                        update(Project)
                        .where(Project.source_id == "mt-pleasant-permits")
                        .where(Project.is_active == True)
                        .values(is_active=False)
                    )

            elif source_id == "charleston-city-bids":
                projects = await scan_charleston_bids()

            elif source_id == "charlotte-permits":
                projects = await scan_charlotte_permits()
                if len(projects) > 10:
                    await session.execute(
                        update(Project)
                        .where(Project.source_id.in_(["charlotte-land-dev", "charlotte-cip", "charlotte-ncdot"]))
                        .where(Project.is_active == True)
                        .values(is_active=False)
                    )

            total, new_count = await upsert_projects(session, projects)

            scan_log.finished_at = datetime.utcnow()
            scan_log.status = "success"
            scan_log.projects_found = total
            scan_log.projects_new = new_count
            logger.info(f"Scan {source_id}: {total} found, {new_count} new")

    except Exception as e:
        # Savepoint rolled back — outer transaction (scan_log) is still valid
        scan_log.finished_at = datetime.utcnow()
        scan_log.status = "error"
        scan_log.error_message = str(e)[:500]
        logger.error(f"Scan {source_id} failed: {e}")

    return scan_log


async def run_full_scan(
    sam_api_key: Optional[str] = None,
    keywords: Optional[str] = None,
    state: str = "SC",
    sources: Optional[list[str]] = None,
) -> list[ScanLog]:
    """Run all enabled scanners and return logs.
    
    This is the main entry point called by both the scheduler
    and the manual scan API endpoint.
    """
    session_factory = get_session_factory()
    source_ids = sources or list(ALL_SCANNERS.keys())
    logs = []
    
    async with session_factory() as session:
        try:
            for source_id in source_ids:
                if source_id not in ALL_SCANNERS:
                    continue
                    
                logger.info(f"Starting scan: {source_id}")
                scan_log = await run_source_scan(
                    session=session,
                    source_id=source_id,
                    sam_api_key=sam_api_key,
                    keywords=keywords,
                    state=state,
                )
                logs.append(scan_log)
            
            # Mark projects not seen recently as inactive.
            # Only run when scanning ALL sources — a partial scan (e.g. just
            # "charleston-permits" on startup) must not deactivate projects from
            # other sources that weren't included in this run.
            if sources is None:
                await session.execute(
                    update(Project)
                    .where(Project.is_active == True)
                    .where(Project.last_seen < datetime.utcnow().replace(hour=0, minute=0, second=0))
                    .values(is_active=False)
                )
            
            await session.commit()
            
        except Exception as e:
            await session.rollback()
            logger.error(f"Full scan failed: {e}")
            raise
    
    return logs


async def scheduled_scan_job():
    """Called by APScheduler on a cron interval."""
    logger.info("=== Scheduled scan starting ===")
    settings = get_settings()
    
    try:
        logs = await run_full_scan(
            sam_api_key=settings.sam_gov_api_key,
            keywords="masonry restoration structural construction",
            state="SC",
        )
        
        total_found = sum(l.projects_found for l in logs)
        total_new = sum(l.projects_new for l in logs)
        errors = [l for l in logs if l.status == "error"]

        logger.info(
            f"=== Scheduled scan complete: {total_found} found, "
            f"{total_new} new, {len(errors)} errors ==="
        )

        # Re-run contractor cross-reference after scan so enriched directory
        # data stays current with the latest permit records.
        try:
            from app.services.contractor_match import enrich_directory_with_permits
            summary = await enrich_directory_with_permits()
            logger.info("Post-scan contractor enrichment: %s", summary)
        except Exception as e:
            logger.warning("Post-scan contractor enrichment failed: %s", e)

    except Exception as e:
        logger.error(f"=== Scheduled scan failed: {e} ===")
