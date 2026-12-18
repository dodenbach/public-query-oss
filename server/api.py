"""
Public-Query REST API. One endpoint family over many kinds of public data.
Run: .venv/bin/uvicorn server.api:app --port 8077  (from public-query/)
"""
from fastapi import FastAPI, Query, HTTPException
from typing import Optional
import os
import store

app = FastAPI(title="Public-Query API",
              description="A unified query layer over clean, public government data. "
                          "Access + normalization layer; the agency remains the record of authority.",
              version="0.1.0")

# Shadow-only compiled graph surface. Default OFF, so importing or deploying this
# code cannot change the existing API until an operator explicitly enables it.
if os.environ.get("PQ_GRAPH_SHADOW") == "1":
    import graph_api
    app.include_router(graph_api.router)

@app.get("/")
def root():
    return {"product": "Public-Query", "surfaces": ["REST", "MCP"],
            "endpoints": ["/datasets", "/search", "/address", "/parcel/{id}",
                          "/entity", "/entity/{id}/owns", "/record/{id}"]}

@app.get("/datasets")
def datasets():
    return {"datasets": store.datasets()}

@app.get("/freshness")
def freshness():
    """Per-source refresh currency + silent-failure alerts."""
    return store.freshness()

@app.get("/search")
def search(q: Optional[str] = None, dataset_type: Optional[str] = None,
           jurisdiction: Optional[str] = None, key_type: Optional[str] = None,
           limit: int = Query(25, ge=1, le=200), offset: int = Query(0, ge=0, le=10_000),
           min_confidence: Optional[float] = Query(None, ge=0, le=1,
               description="keep only records with confidence >= this (0-1)")):
    try:
        rows = store.search(q, dataset_type, jurisdiction, key_type, limit, offset,
                            min_confidence=min_confidence)
    except store.QueryTimeout:
        # 503 + Retry-After: the query was interrupted, nothing was returned, and the
        # metering middleware charges nothing for a non-200.
        raise HTTPException(status_code=503, detail={
            "error": "query timeout",
            "detail": f"the search exceeded {store.QUERY_TIMEOUT_S:.0f}s and was cancelled",
            "hint": "narrow the query: add dataset_type/jurisdiction/key_type, or use a "
                    "more specific term (very broad terms scan the whole store)"},
            headers={"Retry-After": "5"})
    # PAGINATION cursor: a full page implies there may be more; give the next offset so a
    # client can page past the per-call cap (has_more is a heuristic — a full page).
    has_more = len(rows) == limit
    return {"count": len(rows), "limit": limit, "offset": offset,
            "has_more": has_more, "next_offset": (offset + limit) if has_more else None,
            "results": rows}

@app.get("/address")
def address(q: str = Query(..., description="Street address, e.g. '400 W 47TH ST'"),
            state: Optional[str] = Query(None, description="2-letter state to disambiguate")):
    return store.at_address(q, state)

@app.get("/parcel/{parcel_id:path}")
def parcel(parcel_id: str, state: Optional[str] = None, county: Optional[str] = None):
    return store.at_parcel(parcel_id, state, county)

@app.get("/entity")
def entity(q: str = Query(..., description="Business/recipient name")):
    return store.for_entity(q)

@app.get("/entity/id/{entity_id:path}")
def entity_by_id(entity_id: str, limit: int = Query(200, ge=1, le=1000),
                 tiers: str = Query("strong_id", pattern="^(all|strong_id)$",
                                    description="all = resolver edges + labelled name_unique; "
                                                "strong_id = resolver edges only"),
                 min_confidence: Optional[float] = Query(None, ge=0, le=1,
                     description="keep only records with entity_confidence >= this (0-1)"),
                 link_types: Optional[str] = Query(None,
                     description="comma list of entity_link values to keep, e.g. "
                                 "'strong-id,name+address'")):
    return store.for_canonical_entity(entity_id, limit, tiers,
                                      min_confidence=min_confidence, link_types=link_types)

@app.get("/entity/{entity_id:path}/owns")
def entity_owns(entity_id: str, limit: int = Query(200, ge=1, le=1000)):
    """What a canonical entity OWNS — the parcels resolved to it via the owns edge,
    plus its portfolio summary. entity_id like 'UEI:...', 'EIN:...', 'OWNCL:...'."""
    return store.entity_owns(entity_id, limit)

@app.get("/context")
def context(zip: Optional[str] = Query(None, description="5-digit ZIP/ZCTA"),
            county_fips: Optional[str] = Query(None, description="5-digit county FIPS"),
            county: Optional[str] = Query(None, description="county name (with state)"),
            state: Optional[str] = Query(None, description="2-letter state")):
    """Geographic CONTEXT stack for a location: ACS demographics (3 vintages),
    FEMA hazard risk + disaster declarations, BLS employment/wages, NOAA storm
    events — geo-keyed, dated, aggregates only."""
    return store.area_context(zip_code=zip, county_fips=county_fips,
                              county_name=county, state=state)

@app.get("/area/records")
def area_records(county_fips: Optional[str] = Query(None, description="5-digit county FIPS"),
                 county: Optional[str] = Query(None, description="county name (with state)"),
                 state: Optional[str] = Query(None, description="2-letter state"),
                 place_geoid: Optional[str] = Query(None, description="Census place GEOID"),
                 dataset_type: Optional[str] = Query(None, description="filter, e.g. building_permit"),
                 limit: int = Query(50, ge=1, le=200), offset: int = Query(0, ge=0, le=100_000)):
    """Everything in a county or place — the actual records located there (via the geo
    index), not just the aggregate context. Pass county_fips (or county+state) OR place_geoid.
    Page with offset (response carries has_more + next_offset)."""
    return store.records_in_area(county_fips=county_fips, county_name=county, state=state,
                                 place_geoid=place_geoid, dataset_type=dataset_type,
                                 limit=limit, offset=offset)

@app.get("/parcels/near")
def parcels_near(lat: float = Query(..., description="latitude (WGS84)"),
                 lon: float = Query(..., description="longitude (WGS84)"),
                 radius_m: int = Query(250, ge=1, le=5000),
                 limit: int = Query(50, ge=1, le=200)):
    """Parcel shapes (polygons) near a point — pilot counties. Each parcel returns its
    id, centroid, and geometry_wkt for map rendering."""
    return store.parcels_near(lat, lon, radius_m=radius_m, limit=limit)

@app.get("/record/{record_id:path}")
def record(record_id: str):
    r = store.get_record(record_id)
    return r or {"error": "not found", "record_id": record_id}
