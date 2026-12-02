"""Charleston parcel data — ArcGIS queries plus opportunity scoring/ranking.

Two sources:
- City of Charleston "Property lines" layer: drawn on the map (`GET /projects/map/parcels`).
- Charleston County ProVal parcels: the Home opportunity list (`GET /projects/home/parcels`)
  and the nightly parcel-estimates job. The city layer is unsuitable there: it caps
  at 1000 arbitrary rows, has no site addresses, misses vacant commercial lots
  (class 952) and only covers part of the county.
"""

import asyncio
import json
import math
import re
import time
from typing import Any, Optional

import httpx
import logging

logger = logging.getLogger("sitescan.parcels")

ARCGIS_PARCELS_URL = (
    "https://gis.charleston-sc.gov/arcgis2/rest/services/"
    "External/Zoning/MapServer/26/query"
)
PARCEL_OUT_FIELDS = "TMS,PARCELID,OWNER,STREET,HOUSE,GENUSE,YRBUILT,APPRVAL,IMP_APPR,LAND_APPR,GISACRES"

MIN_OPPORTUNITY_SCORE = 55

# Parcels taken off the list by hand, by TMS, with the reason the parcel lookup shows.
EXCLUDED_PARCELS = {
    # 12.48 ac at Patriots Point, Mount Pleasant: state land, assessed (so taxed to a tenant)
    # though the authority's other land is exempt; very likely part of the 99-year Patriots
    # Annex ground lease to Michael Bennett's Patriots Annex, LLC (approved by the state 2017).
    "5170000118": ("State land owned by the Patriots Point Development Authority, very likely part of "
                   "the Patriots Annex ground lease to Patriots Annex, LLC (Bennett); not for sale."),
}


def build_parcel_query_params(
    west: float, south: float, east: float, north: float,
    limit: int, genuse: Optional[str] = None,
) -> dict[str, str]:
    """ArcGIS query params for parcels in a bbox, optionally filtered by GENUSE substring."""
    if genuse:
        safe = genuse.replace("'", "").replace(";", "")[:50]
        where_clause = f"UPPER(GENUSE) LIKE UPPER('%{safe}%')"
    else:
        where_clause = "1=1"
    return {
        "geometry": f"{west},{south},{east},{north}",
        "geometryType": "esriGeometryEnvelope",
        "inSR": "4326",
        "outSR": "4326",
        "outFields": PARCEL_OUT_FIELDS,
        "where": where_clause,
        "f": "geojson",
        "resultRecordCount": str(limit),
    }


async def fetch_parcels_geojson(
    west: float, south: float, east: float, north: float,
    limit: int, genuse: Optional[str] = None, timeout: float = 15.0,
) -> bytes:
    """Fetch raw parcel GeoJSON from Charleston ArcGIS. Raises httpx.HTTPError on failure."""
    params = build_parcel_query_params(west, south, east, north, limit, genuse)
    async with httpx.AsyncClient(timeout=timeout) as client:
        resp = await client.get(ARCGIS_PARCELS_URL, params=params)
        resp.raise_for_status()
        return resp.content


# ─── CHARLESTON COUNTY OPPORTUNITY PARCELS ───────────────────────────────────

COUNTY_PARCELS_URL = (
    "https://gisccapps.charlestoncounty.org/arcgis/rest/services/"
    "ProVal/ParcelMap/MapServer/0/query"
)
# County class codes → the use label the frontend turns into a title.
COUNTY_CLASS_LABELS = {
    "500": "Commercial",
    "952": "Vacant Commercial",
    "910": "Commercial Development Acreage",
    "460": "Parking Lot",
}
# Tax-exempt owners (churches, the City, foundations) carry $0 assessments, so the main
# query can't see their land. These codes are fetched separately, on the Peninsula only.
EXEMPT_CLASS_LABELS = {**COUNTY_CLASS_LABELS, "905": "Vacant Residential Lot"}
EXEMPT_MIN_ACRES = 0.25
EXEMPT_MAX_ACRES = 3.0          # larger exempt tracts are parks, marsh, port and federal land
# Federal and state land isn't for sale; churches, the City and foundations sometimes are.
NOT_FOR_SALE_OWNER_RE = re.compile(
    r"UNITED STATES|\bU\s*S\s*A\b|STATE OF (SOUTH CAROLINA|SC)|STATE PORTS|"
    r"SOUTH CAROLINA (STATE|DEPT|DEPARTMENT|DIVISION|PUBLIC|DOT)|\bSC (DEPT|DOT|STATE)\b|SCDOT",
    re.IGNORECASE,
)
PENINSULA_ENVELOPE = (-79.9600, 32.7650, -79.9180, 32.8150)   # lon/lat: the Battery to the Neck
_P = "SDE.P_POLY_PARCEL."
_C = "SDE.CAMA."
COUNTY_OUT_FIELDS = ",".join([
    _P + "PID", _C + "OWNER1", _C + "PROP_ST_NO", _C + "PROP_ST_NAME", _C + "PROP_CITY",
    _C + "CLASS_CODE", _C + "LAND_APPR", _C + "IMP_APPR", _C + "APPRAISAL", _P + "ACRES_CAL",
    _C + "SALE_PRICE", _C + "DOC_DATE", _C + "RECORDED_DATE", _C + "DEED_BOOK_PAGE",
])
COUNTY_PAGE_SIZE = 1000   # the service's maxRecordCount
COUNTY_MAX_PAGES = 30     # safety stop (~4.4k rows today)
COUNTY_CACHE_SECONDS = 6 * 3600
# Common-area, marsh and HOA scraps carry token land values ($200); they aren't sites.
MIN_LAND_VALUE = 10_000

_county_cache: dict[str, Any] = {"at": 0.0, "features": None}
_county_lock = asyncio.Lock()


def county_where_clause() -> str:
    """Commercial / vacant-commercial parcels whose buildings are worth less than the land."""
    codes = " OR ".join(f"{_C}CLASS_CODE LIKE '{c}%'" for c in COUNTY_CLASS_LABELS)
    return f"({codes}) AND {_C}LAND_APPR >= {MIN_LAND_VALUE} AND {_C}IMP_APPR < {_C}LAND_APPR"


def exempt_where_clause() -> str:
    """$0-assessed parking, vacant and commercial lots of EXEMPT_MIN_ACRES or more, plus
    commercial lots the county left unassessed (blank values, e.g. the City's lot at
    129 Columbus St). Blank vacant-residential lots are new subdivision lots, not sites."""
    codes = " OR ".join(f"{_C}CLASS_CODE LIKE '{c}%'" for c in EXEMPT_CLASS_LABELS)
    blank_codes = " OR ".join(f"{_C}CLASS_CODE LIKE '{c}%'" for c in COUNTY_CLASS_LABELS)
    size = f"{_P}ACRES_CAL >= {EXEMPT_MIN_ACRES} AND {_P}ACRES_CAL <= {EXEMPT_MAX_ACRES}"
    zero = f"({codes}) AND {_C}LAND_APPR = 0 AND {_C}IMP_APPR = 0"
    blank = (f"({blank_codes}) AND ({_C}LAND_APPR IS NULL OR {_C}LAND_APPR = 0) "
             f"AND ({_C}IMP_APPR IS NULL OR {_C}IMP_APPR = 0) AND ({_C}LAND_APPR IS NULL OR {_C}IMP_APPR IS NULL)")
    return f"(({zero}) OR ({blank})) AND {size}"


def _clean(v: Any) -> str:
    return re.sub(r"\s+", " ", str(v)).strip() if v is not None else ""


# County PROP_CITY is free text with typos and variants; map them to one spelling.
_CITY_ALIASES = {
    "cityofcharleston": "Charleston",
    "ncharleston": "North Charleston", "norhtcharleston": "North Charleston",
    "northcharlesotn": "North Charleston", "northchas": "North Charleston",
    "mtpleasant": "Mount Pleasant", "mountpl": "Mount Pleasant", "mtpl": "Mount Pleasant",
    "mcclellanville": "McClellanville", "holllywood": "Hollywood",
    "chas": "Charleston", "nchas": "North Charleston",
}


def _normalize_city(v: Any) -> str:
    city = re.sub(r"\s+(sc|s\.c\.)?\s*\d{5}(-\d{4})?$|\s+sc$", "", _clean(v), flags=re.I)
    city = re.sub(r"(?<=\s)(Of|The)\b", lambda m: m.group(1).lower(), city.title())   # Isle of Palms
    key = re.sub(r"[^a-z]", "", city.lower())
    return _CITY_ALIASES.get(key, re.sub(r"^Mt\.? ", "Mount ", city))


def _centroid(geometry: Optional[dict]) -> Optional[list[float]]:
    """Vertex average of the first outer ring (same approximation the frontend used)."""
    if not geometry:
        return None
    coords = geometry.get("coordinates") or []
    if geometry.get("type") == "MultiPolygon":
        coords = coords[0] if coords else []
    ring = coords[0] if coords else []
    if not ring:
        return None
    return [sum(c[0] for c in ring) / len(ring), sum(c[1] for c in ring) / len(ring)]


# A deed counts as a real purchase (not a $5 transfer between related entities) at this price
# or more, and is recent enough to be the owner's land basis within SALE_BASIS_YEARS.
MIN_SALE_PRICE = 50_000
SALE_BASIS_YEARS = 10


def _epoch_date(v: Any) -> str:
    """ArcGIS date (epoch milliseconds) -> 'YYYY-MM-DD'; '' if missing."""
    from datetime import datetime, timezone
    if not isinstance(v, (int, float)) or isinstance(v, bool):
        return ""
    try:
        return datetime.fromtimestamp(v / 1000, tz=timezone.utc).date().isoformat()
    except (OverflowError, OSError, ValueError):
        return ""


def last_sale(props: dict, today=None) -> Optional[dict]:
    """The parcel's last deed when it was a real purchase within SALE_BASIS_YEARS:
    {"price", "date", "deed"}; else None."""
    from datetime import date
    price = _js_parse_float(props.get("SALE_PRICE"))
    when = str(props.get("SALE_DATE") or "")
    if price < MIN_SALE_PRICE or not when:
        return None
    try:
        sold = date.fromisoformat(when)
    except ValueError:
        return None
    today = today or date.today()
    if (today - sold).days > SALE_BASIS_YEARS * 365.25:
        return None
    return {"price": price, "date": when, "deed": str(props.get("DEED_BOOK") or "")}


def county_feature_to_parcel(feat: dict) -> Optional[dict]:
    """County ProVal feature → GeoJSON Point feature with the property names the app uses."""
    a = (feat or {}).get("properties") or {}
    center = _centroid((feat or {}).get("geometry"))
    tms = _clean(a.get(_P + "PID"))
    if not tms or not center:
        return None
    code = _clean(a.get(_C + "CLASS_CODE"))[:3]
    exempt = not (a.get(_C + "LAND_APPR") or 0) and not (a.get(_C + "IMP_APPR") or 0)
    unassessed = exempt and (a.get(_C + "LAND_APPR") is None or a.get(_C + "IMP_APPR") is None)
    house = _clean(a.get(_C + "PROP_ST_NO"))
    street = _clean(a.get(_C + "PROP_ST_NAME"))
    land = a.get(_C + "LAND_APPR") or 0
    imp = a.get(_C + "IMP_APPR") or 0
    return {
        "type": "Feature",
        "geometry": {"type": "Point", "coordinates": [round(center[0], 6), round(center[1], 6)]},
        "properties": {
            "TMS": tms,
            "PARCELID": tms,
            "OWNER": _clean(a.get(_C + "OWNER1")),
            "HOUSE": "" if house in ("", "0") else house,
            "STREET": "" if re.fullmatch(r"0*", street) else street,
            "CITY": _normalize_city(a.get(_C + "PROP_CITY")),
            "CLASS_CODE": code,
            "GENUSE": EXEMPT_CLASS_LABELS.get(code, "Commercial"),
            **({"EXEMPT": True} if exempt else {}),
            **({"UNASSESSED": True} if unassessed else {}),
            "LAND_APPR": land,
            "IMP_APPR": imp,
            "APPRVAL": a.get(_C + "APPRAISAL") or (land + imp),
            "GISACRES": a.get(_P + "ACRES_CAL"),
            # Last deed: price, document date (the sale; recorded date if missing) and book-page.
            "SALE_PRICE": a.get(_C + "SALE_PRICE") or 0,
            "SALE_DATE": _epoch_date(a.get(_C + "DOC_DATE")) or _epoch_date(a.get(_C + "RECORDED_DATE")),
            "DEED_BOOK": _clean(a.get(_C + "DEED_BOOK_PAGE")),
            "LON": round(center[0], 6),
            "LAT": round(center[1], 6),
            "SOURCE": "charleston-county",
        },
    }


COUNTY_DIRECT_TIMEOUT = 30.0   # seconds; the county stopped answering Railway's IP at times
COUNTY_DIRECT_ATTEMPTS = 3     # single pages sometimes take 30s+; retry before giving up
COUNTY_PROXY_TIMEOUT = 90.0


def _zenrows_key() -> str:
    import os
    key = os.environ.get("ZENROWS_API_KEY", "")
    if not key:
        try:
            from app.config import get_settings
            key = get_settings().zenrows_api_key or ""
        except Exception:
            key = ""
    return key


async def _county_page(client: httpx.AsyncClient, params: dict, state: dict) -> dict:
    """One page of county results: direct first; if the county doesn't answer
    (timeout / connection refused), retry through the ZenRows proxy and keep
    using it for the rest of this fetch."""
    if not state.get("proxy"):
        for attempt in range(1, COUNTY_DIRECT_ATTEMPTS + 1):
            try:
                resp = await client.get(COUNTY_PARCELS_URL, params=params, timeout=COUNTY_DIRECT_TIMEOUT)
                resp.raise_for_status()
                return resp.json()
            except (httpx.TimeoutException, httpx.ConnectError, httpx.RemoteProtocolError) as exc:
                if attempt < COUNTY_DIRECT_ATTEMPTS:
                    logger.info(f"County parcel page attempt {attempt} failed ({type(exc).__name__}); retrying")
                    await asyncio.sleep(2 * attempt)
                    continue
                key = _zenrows_key()
                if not key:
                    raise
                logger.warning(f"County parcel service unreachable directly ({type(exc).__name__}); using proxy")
                state["proxy"] = key
    from app.services.proxy import proxied
    target = str(httpx.URL(COUNTY_PARCELS_URL, params=params))
    resp = await proxied(client, "GET", target, timeout=COUNTY_PROXY_TIMEOUT)
    return resp.json()


async def fetch_county_parcel_features(client: Optional[httpx.AsyncClient] = None) -> list[dict]:
    """Every matching county parcel, paged by OBJECTID. Raises httpx.HTTPError on failure."""
    own = client is None
    client = client or httpx.AsyncClient(timeout=COUNTY_DIRECT_TIMEOUT)
    features: list[dict] = []
    state: dict = {}
    try:
        for page in range(COUNTY_MAX_PAGES):
            params = {
                "where": county_where_clause(),
                "outFields": COUNTY_OUT_FIELDS,
                "returnGeometry": "true",
                "outSR": "4326",
                "maxAllowableOffset": "0.0001",
                "geometryPrecision": "6",
                "orderByFields": _P + "OBJECTID",
                "resultOffset": str(page * COUNTY_PAGE_SIZE),
                "resultRecordCount": str(COUNTY_PAGE_SIZE),
                "f": "geojson",
            }
            data = await _county_page(client, params, state)
            if "error" in data:
                raise httpx.HTTPError(f"County parcel service error: {data['error']}")
            batch = data.get("features") or []
            features.extend(f for f in (county_feature_to_parcel(x) for x in batch) if f)
            if len(batch) < COUNTY_PAGE_SIZE and not data.get("exceededTransferLimit"):
                break
        try:
            features.extend(await _fetch_exempt_lots(client, state))
        except Exception as exc:   # an addition to the list; never fail the whole fetch for it
            logger.warning(f"Exempt-lot fetch failed: {type(exc).__name__}: {exc}")
    finally:
        if own:
            await client.aclose()
    if state.get("proxy"):
        logger.info(f"County parcels fetched through proxy: {len(features)}")
    features = merge_parcel_pieces(features)
    estimate_exempt_land(features)
    return features


async def _fetch_exempt_lots(client: httpx.AsyncClient, state: dict) -> list[dict]:
    xmin, ymin, xmax, ymax = PENINSULA_ENVELOPE
    data = await _county_page(client, {
        "where": exempt_where_clause(),
        "geometry": f"{xmin},{ymin},{xmax},{ymax}",
        "geometryType": "esriGeometryEnvelope", "inSR": "4326", "spatialRel": "esriSpatialRelIntersects",
        "outFields": COUNTY_OUT_FIELDS, "returnGeometry": "true", "outSR": "4326",
        "maxAllowableOffset": "0.0001", "geometryPrecision": "6",
        "resultRecordCount": str(COUNTY_PAGE_SIZE), "f": "geojson",
    }, state)
    if "error" in data:
        raise httpx.HTTPError(f"County parcel service error: {data['error']}")
    out = [f for f in (county_feature_to_parcel(x) for x in data.get("features") or [])
           if f and not NOT_FOR_SALE_OWNER_RE.search(f["properties"]["OWNER"])]
    logger.info(f"Exempt Peninsula lots: {len(out)}")
    return out


def _in_peninsula(props: dict) -> bool:
    xmin, ymin, xmax, ymax = PENINSULA_ENVELOPE
    lon, lat = props.get("LON"), props.get("LAT")
    return lon is not None and lat is not None and xmin <= lon <= xmax and ymin <= lat <= ymax


# Land per acre falls as lots get bigger, so estimates use similar-sized lots.
_SIZE_BANDS = ((0.0, 0.5), (0.5, 1.5), (1.5, 1e9))


def _band(acres: float) -> int:
    return next(i for i, (lo, hi) in enumerate(_SIZE_BANDS) if lo <= acres < hi)


def estimate_exempt_land(features: list[dict]) -> None:
    """Give $0-assessed lots a land estimate (LAND_EST) for ranking and the pro forma:
    acreage × the median assessed land value per acre of similar-sized Peninsula parcels."""
    bands: dict[int, list] = {}
    for p in (f["properties"] for f in features):
        acres = p.get("GISACRES") or 0
        if not p.get("EXEMPT") and (p.get("LAND_APPR") or 0) >= MIN_LAND_VALUE and acres > 0.02 and _in_peninsula(p):
            bands.setdefault(_band(acres), []).append(p["LAND_APPR"] / acres)
    medians = {b: sorted(v)[len(v) // 2] for b, v in bands.items() if len(v) >= 5}
    if not medians:
        return
    for f in features:
        p = f["properties"]
        acres = p.get("GISACRES") or 0
        if p.get("EXEMPT") and acres:
            b = _band(acres)
            rate = medians.get(b) or medians[min(medians, key=lambda k: abs(k - b))]
            p["LAND_EST"] = int(round(rate * acres, -3))


def merge_parcel_pieces(features: list[dict]) -> list[dict]:
    """One feature per TMS. A parcel drawn as several polygons comes back once per
    piece, each repeating the full appraisal; keep the largest piece's location and
    add up the acreage."""
    merged: dict = {}
    for f in features:
        p = f["properties"]
        tms = p["TMS"]
        if tms not in merged:
            merged[tms] = {**f, "properties": dict(p)}
            continue
        keep = merged[tms]["properties"]
        acres_keep, acres_new = keep.get("GISACRES") or 0, p.get("GISACRES") or 0
        if acres_new > acres_keep:
            merged[tms] = {**f, "properties": {**p}}
            keep = merged[tms]["properties"]
        keep["GISACRES"] = (acres_keep + acres_new) or None
    return list(merged.values())


# v2: features carry CONSTRUCTION (recent new-construction permits).
# v3: multi-piece parcels merged, token-value lots dropped, stricter construction flags.
# v4: parking lots (class 460) and $0-assessed exempt lots on the Peninsula.
# v5: last deed (SALE_PRICE, SALE_DATE, DEED_BOOK).
# Bumping the key makes the first request after deploy rebuild the saved copy.
HOME_PAYLOAD_KEY = "home-parcels:charleston-county:v5"


async def _load_saved_features() -> tuple:
    """(features, age_seconds) from the database copy, or (None, None)."""
    try:
        from datetime import datetime
        from sqlalchemy import select
        from app.models.database import CachedPayload, get_session_factory
        async with get_session_factory()() as db:
            row = (await db.execute(select(CachedPayload).where(CachedPayload.key == HOME_PAYLOAD_KEY))).scalars().first()
        if row and isinstance(row.payload, list):
            return row.payload, (datetime.utcnow() - row.fetched_at).total_seconds()
    except Exception as exc:
        logger.debug(f"Saved parcel list unavailable: {exc}")
    return None, None


async def _save_features(features: list) -> None:
    try:
        from datetime import datetime
        from sqlalchemy import select
        from app.models.database import CachedPayload, get_session_factory
        async with get_session_factory()() as db:
            row = (await db.execute(select(CachedPayload).where(CachedPayload.key == HOME_PAYLOAD_KEY))).scalars().first()
            if row:
                row.payload, row.fetched_at = features, datetime.utcnow()
            else:
                db.add(CachedPayload(key=HOME_PAYLOAD_KEY, payload=features))
            await db.commit()
    except Exception as exc:
        logger.warning(f"Could not save parcel list: {exc}")


async def fetch_home_parcel_features() -> list[dict]:
    """County opportunity parcels: memory, then the saved database copy (survives
    restarts/deploys), then the county service.

    A copy older than COUNTY_CACHE_SECONDS is still served straight away while a
    background task fetches a fresh one. Refreshing inline made the first visitor
    after each expiry wait 17s+ for the county service, which looked like an outage.
    Only a cold start with no saved copy waits for the county."""
    async with _county_lock:
        fresh = time.monotonic() - _county_cache["at"] < COUNTY_CACHE_SECONDS
        if _county_cache["features"] is not None and fresh:
            return _county_cache["features"]
        if _county_cache["features"] is None:
            saved, age = await _load_saved_features()
            if saved is not None:
                _county_cache["features"], _county_cache["at"] = saved, time.monotonic() - age
                fresh = age < COUNTY_CACHE_SECONDS
        if _county_cache["features"] is not None:
            if not fresh:
                _start_background_refresh()
            return _county_cache["features"]
        return await _refresh_from_county()


_refresh_task: dict[str, Any] = {"task": None}


def _start_background_refresh() -> None:
    task = _refresh_task["task"]
    if task is not None and not task.done():
        return

    async def run():
        # Not under _county_lock: requests keep getting the current copy meanwhile.
        try:
            if time.monotonic() - _county_cache["at"] < COUNTY_CACHE_SECONDS:
                return
            await _refresh_from_county()
        except Exception as exc:   # keep serving the copy we have
            logger.warning(f"Background parcel refresh failed: {type(exc).__name__}: {exc}")

    _refresh_task["task"] = asyncio.get_running_loop().create_task(run())


async def _refresh_from_county() -> list[dict]:
    """Fetch, flag and save a fresh list (one refresh at a time). If the county
    fails and a copy exists, keep that copy (and don't retry until the next expiry)."""
    try:
        features = await fetch_county_parcel_features()
    except httpx.HTTPError:
        if _county_cache["features"] is not None:
            logger.warning("County parcel service failed; keeping the saved copy")
            _county_cache["at"] = time.monotonic()
            return _county_cache["features"]
        raise
    await _flag_recent_construction(features)
    await _save_features(features)
    _county_cache["features"], _county_cache["at"] = features, time.monotonic()
    return features


async def _flag_recent_construction(features: list) -> None:
    """Best-effort: mark parcels with recent City new-construction permits."""
    try:
        from app.services.construction import annotate_construction, fetch_recent_construction
        n = annotate_construction(features, await fetch_recent_construction())
        logger.info(f"Flagged {n} parcels with recent new-construction permits")
    except Exception as exc:   # permits are an enhancement; never block the parcel list
        logger.warning(f"Recent-construction check failed: {type(exc).__name__}: {exc}")


def ranked_home_parcels(features: list[dict], min_score: int = MIN_OPPORTUNITY_SCORE) -> list[dict]:
    """Features scoring >= min_score, best first, with the score attached."""
    by_tms = {}
    for feat in features:
        props = feat["properties"]
        by_tms[props["TMS"]] = feat
    ranked = rank_parcels(list(by_tms.values()), min_score)
    out = []
    for props in ranked:
        feat = by_tms[props["TMS"]]
        out.append({**feat, "properties": {**props, "SCORE": opportunity_score(props)}})
    return out


# ─── SCORING (mirror of sitescan-frontend parcelOppScore) ────────────────────

_FLOAT_PREFIX = re.compile(r"^\s*[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?")


def _js_parse_float(v: Any) -> float:
    """`parseFloat(v) || 0` semantics: leading numeric prefix, else 0."""
    if v is None or isinstance(v, bool):
        return 0.0
    if isinstance(v, (int, float)):
        f = float(v)
    else:
        m = _FLOAT_PREFIX.match(str(v))
        if not m:
            return 0.0
        f = float(m.group(0))
    return 0.0 if math.isnan(f) else f


def _js_round(x: float) -> int:
    """JavaScript Math.round (half rounds up, unlike Python's banker's rounding)."""
    return math.floor(x + 0.5)


def opportunity_score(props: dict) -> int:
    """0–100: how under-improved a parcel is relative to its land value."""
    genuse = str(props.get("GENUSE") or "").lower()
    if "undevelopable" in genuse:
        return 3
    land = _js_parse_float(props.get("LAND_APPR"))
    imp = _js_parse_float(props.get("IMP_APPR"))
    if land == 0 and imp == 0:
        return 100 if props.get("EXEMPT") else 50   # exempt lots: nothing built, just not assessed
    if imp == 0:
        return 100   # vacant: no building at all is the most under-improved a parcel can be
    if land == 0:
        return 15
    imp_ratio = imp / (land + imp)
    return max(3, _js_round((1 - imp_ratio) * 100))


def rank_parcels(features: list[dict], min_score: int = MIN_OPPORTUNITY_SCORE) -> list[dict]:
    """Filter to score >= min_score and sort by score desc, then land value desc.

    Matches the frontend: value is LAND_APPR || APPRVAL; ties keep ArcGIS order
    (both sorts are stable). Returns the feature `properties` dicts.
    """
    scored = []
    for feat in features:
        props = (feat or {}).get("properties") or {}
        if str(props.get("TMS") or "") in EXCLUDED_PARCELS:
            continue
        score = opportunity_score(props)
        if score >= min_score:
            value = (_js_parse_float(props.get("LAND_APPR")) or _js_parse_float(props.get("APPRVAL"))
                     or _js_parse_float(props.get("LAND_EST")))
            scored.append((score, value, props))
    scored.sort(key=lambda t: (-t[0], -t[1]))
    return [props for _, _, props in scored]


# ─── LOOKUP: any county parcel, and why it is or isn't on the list ───────────

def _sql_text(s: str) -> str:
    return re.sub(r"[^A-Z0-9 .&'-]", "", s.upper()).replace("'", "''").strip()


def lookup_where_clause(query: str) -> Optional[str]:
    """Address ("131 Coming", "131 Coming St"), parcel ID (10 digits) or owner name."""
    q = re.sub(r"\s+", " ", query or "").strip()
    digits = re.sub(r"\D", "", q)
    if len(digits) == 10 and re.fullmatch(r"[\d\s-]+", q):
        return f"{_P}PID = '{digits}'"
    m = re.match(r"^(\d+[A-Za-z]?)\s+(.+)$", q)
    if m:
        street = re.sub(r"\b(ST|STREET|AVE|AVENUE|RD|ROAD|DR|DRIVE|BLVD|LN|LANE|HWY|CT|PL|WAY)\.?$", "",
                        m.group(2).upper()).strip()
        street = _sql_text(street)
        if street:
            return f"{_C}PROP_ST_NO = '{_sql_text(m.group(1))}' AND {_C}PROP_ST_NAME LIKE '{street}%'"
    text = _sql_text(q)
    if len(text) < 3:
        return None
    return f"({_C}OWNER1 LIKE '%{text}%' OR {_C}PROP_ST_NAME LIKE '{text}%')"


def why_not_listed(raw_attrs: dict, props: dict) -> Optional[str]:
    """Plain-language reason a parcel isn't on the underutilized list, or None if it qualifies."""
    if str(props.get("TMS") or "") in EXCLUDED_PARCELS:
        return EXCLUDED_PARCELS[str(props["TMS"])]
    cls = _clean(raw_attrs.get(_C + "CLASS_CODE"))
    code = cls[:3]
    land, imp = props.get("LAND_APPR") or 0, props.get("IMP_APPR") or 0
    acres = props.get("GISACRES") or 0
    exempt = not land and not imp
    use = cls.split(" - ", 1)[-1].title() if " - " in cls else (cls or "unknown")
    if exempt:
        if props.get("UNASSESSED") and code not in COUNTY_CLASS_LABELS:
            return (f"Not yet assessed and coded {use} ({code}); unassessed lots are only listed when "
                    "coded commercial, vacant commercial, development acreage or parking.")
        if code not in EXEMPT_CLASS_LABELS:
            return (f"Tax-exempt and coded {use} ({code}) by the county; the list only takes exempt land "
                    "coded vacant, parking or commercial, since most other exempt parcels hold a church, school or park.")
        if NOT_FOR_SALE_OWNER_RE.search(props.get("OWNER") or ""):
            return "Federal or state owner; that land isn't for sale."
        kind = "Unassessed" if props.get("UNASSESSED") else "Tax-exempt"
        if not _in_peninsula(props):
            return f"{kind} lot outside the Peninsula; lots without an assessment are only listed on the Peninsula."
        if acres < EXEMPT_MIN_ACRES:
            return f"{kind} lot of {acres:.2f} acres; lots without an assessment need at least {EXEMPT_MIN_ACRES} acres."
        if acres > EXEMPT_MAX_ACRES:
            return f"{kind} tract of {acres:.1f} acres; larger ones are usually parks, marsh or port land."
        return None
    if code not in COUNTY_CLASS_LABELS:
        return (f"Coded {use} ({code}) by the county; the list covers commercial, vacant commercial, "
                "development acreage and parking parcels.")
    if land < MIN_LAND_VALUE:
        return f"Land assessed at ${land:,.0f}; under ${MIN_LAND_VALUE:,} usually means common area or marsh."
    if imp >= land:
        return f"Buildings (${imp:,.0f}) are worth more than the land (${land:,.0f})."
    score = opportunity_score(props)
    if score < MIN_OPPORTUNITY_SCORE:
        return f"Only {score}% underutilized; the list starts at {MIN_OPPORTUNITY_SCORE}%."
    return None


async def fetch_parcels_by_tms(tms_list: list[str], batch: int = 100) -> dict[str, dict]:
    """County parcel properties for these parcel numbers (any class), by TMS. No geometry
    needed, but county_feature_to_parcel wants a centroid, so a coarse one is fetched."""
    wanted = sorted({re.sub(r"\D", "", t) for t in tms_list if re.sub(r"\D", "", t or "")})
    out: dict[str, dict] = {}
    state: dict = {}
    async with httpx.AsyncClient(timeout=COUNTY_DIRECT_TIMEOUT) as client:
        for i in range(0, len(wanted), batch):
            ids = ",".join(f"'{t}'" for t in wanted[i:i + batch])
            data = await _county_page(client, {
                "where": f"{_P}PID IN ({ids})", "outFields": COUNTY_OUT_FIELDS, "returnGeometry": "true",
                "outSR": "4326", "maxAllowableOffset": "0.001", "geometryPrecision": "5",
                "resultRecordCount": str(COUNTY_PAGE_SIZE), "f": "geojson",
            }, state)
            if "error" in data:
                raise httpx.HTTPError(f"County parcel service error: {data['error']}")
            for raw in data.get("features") or []:
                feat = county_feature_to_parcel(raw)
                if feat:
                    out[feat["properties"]["TMS"]] = feat["properties"]
    return out


async def lookup_parcels(query: str, limit: int = 10) -> list[dict]:
    """County parcels matching an address, parcel ID or owner, with `REASON` set when the
    parcel isn't on the list."""
    where = lookup_where_clause(query)
    if not where:
        return []
    async with httpx.AsyncClient(timeout=COUNTY_DIRECT_TIMEOUT) as client:
        data = await _county_page(client, {
            "where": where, "outFields": COUNTY_OUT_FIELDS, "returnGeometry": "true", "outSR": "4326",
            "maxAllowableOffset": "0.0001", "geometryPrecision": "6",
            "resultRecordCount": str(limit), "f": "geojson",
        }, {})
    if "error" in data:
        raise httpx.HTTPError(f"County parcel service error: {data['error']}")
    out = []
    for raw in data.get("features") or []:
        feat = county_feature_to_parcel(raw)
        if not feat:
            continue
        props = feat["properties"]
        props["USE"] = (_clean((raw.get("properties") or {}).get(_C + "CLASS_CODE")).split(" - ", 1)[-1]).title()
        reason = why_not_listed(raw.get("properties") or {}, props)
        if reason:
            props["REASON"] = reason
        props["SCORE"] = opportunity_score(props)
        out.append(feat)
    return out
