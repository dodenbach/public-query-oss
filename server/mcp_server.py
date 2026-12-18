"""
Public-Query MCP server (the hero surface). Lets Claude/ChatGPT/agents query
many kinds of clean public government data through one connector.
Run: .venv/bin/python server/mcp_server.py   (stdio transport)
"""
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings
import store

# stateless + JSON responses: safe across horizontally-scaled containers (no
# session affinity) and lets middleware read tool results
# exactly like REST. DNS-rebinding protection is disabled:
# it exists for LOCAL servers; put it behind your own auth if you expose it.
mcp = FastMCP("public-query", stateless_http=True, json_response=True,
              transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False))

# A1 (2026-08-17): FastMCP swallows tool exceptions into CallToolResult(isError) over
# HTTP 200, so the FastAPI IndexNotReady->503 handler NEVER fires on /mcp (the hero
# surface). So the FTS-dependent tools must catch IndexNotReady THEMSELVES and return the
# SAME retriable WARMING envelope as the REST 503 — parity for agents. (retry_after 15s:
# the cold-warm is ~115s; 2s would burn ~50 retries.)
_WARMING = {"code": "WARMING", "cause": "search index loading on a cold instance",
            "next_action": "retry", "retry_after": 15}
# #1 (2026-08-17): a query that overruns the time budget on a cold/heavy path raises
# store.QueryTimeout. FastMCP swallows tool exceptions into a 200 isError, so the FastAPI
# QueryTimeout->503 handler never fires on /mcp — the two FTS tools must return the same
# retriable envelope themselves (parity with REST). An agent retries this; a 200-empty it can't.
_BUSY = {"code": "BUSY", "cause": "query exceeded the time budget on a cold/heavy path",
         "next_action": "retry", "retry_after": 10}


def _not_ready_envelope():
    """Parity with the hosted index-warming's honesty contract: IndexNotReady fires for both
    cold and degraded. cold -> WARMING (retry soon); degraded -> DEGRADED (a shard failed to
    attach; back off long, retrying won't heal it until a redeploy)."""
    st = store.fts_state()
    if st == "degraded":
        fs = store._FTS_STATE
        return {"code": "DEGRADED",
                "cause": (f"search index degraded: {fs['attached']}/{fs['expected']} shards attached"
                          + (f"; failed: {fs['failures'][:3]}" if fs.get("failures") else "")),
                "next_action": "retry_later", "retry_after": 120}
    if st == "records_warming":   # FTS ready, 'complete' not yet earned by the canary
        return {"code": "WARMING", "cause": "fetch path warming — 'complete' not yet earned by a live query",
                "next_action": "retry", "retry_after": 15}
    if st == "complete":   # records-partition guard: index loaded, a partition wasn't present yet
        return {"code": "WARMING", "cause": "records partitions warming (index loaded, fetch cold)",
                "next_action": "retry", "retry_after": 15}
    return dict(_WARMING)

@mcp.tool()
def list_datasets() -> dict:
    """List every public dataset available through Public-Query, with row counts,
    jurisdiction, key type (place|entity), date coverage, and the source license.
    Call this first to see what can be queried."""
    return {"datasets": store.datasets()}

@mcp.tool()
def search_records(query: str = "", dataset_type: str = "", jurisdiction: str = "",
                   key_type: str = "", limit: int = 25, offset: int = 0,
                   min_confidence: float = 0.0) -> dict:
    """Free-text search across ALL public datasets at once (title, entity name,
    address). Optionally filter by dataset_type (e.g. 'building_permit',
    'food_inspection', 'business_license', 'service_request', 'federal_award'),
    jurisdiction (e.g. 'Chicago'), or key_type ('place' or 'entity'). Page with offset;
    min_confidence (0-1) keeps only records at/above that confidence. Response carries
    has_more + next_offset for paging past the per-call cap."""
    try:
        rows = store.search(query or None, dataset_type or None, jurisdiction or None,
                            key_type or None, limit, offset,
                            min_confidence=(min_confidence or None))
    except store.IndexNotReady:
        return _not_ready_envelope()
    except store.QueryTimeout:
        return dict(_BUSY)
    has_more = len(rows) == limit
    return {"count": len(rows), "offset": offset, "has_more": has_more,
            "next_offset": (offset + limit) if has_more else None, "results": rows}

@mcp.tool()
def records_at_address(address: str, state: str = "", limit: int = 25) -> dict:
    """Everything on record at a physical address, unified via the parcel spine
    (the universal join key). Resolves the address to its parcel, then returns the
    public assessor OWNER plus every place record (permits, inspections, 311,
    licenses) AND every entity record (business, nonprofit, provider, facility)
    whose address resolves to that same parcel. Pass state (2-letter) to
    disambiguate the same street across states. Example: '400 W 47TH ST', 'IL'.
    Returns up to `limit` records (default 25, max 200) so a dense address does not
    flood the caller; raise `limit` for more.
    Note: entity addresses are HQ/registered, not necessarily operating sites."""
    return store.at_address(address, state or None, max(1, min(int(limit), 200)))

@mcp.tool()
def records_at_parcel(parcel_id: str, state: str = "", county: str = "") -> dict:
    """Everything at ONE parcel by its parcel_id (the universal spine key): the
    public assessor owner (read-only lake) + every place and entity record whose
    address resolves to that parcel. Get a parcel_id from any record's parcel_id
    field or from records_at_address."""
    return store.at_parcel(parcel_id, state or None, county or None)

@mcp.tool()
def records_for_entity(name: str) -> dict:
    """Records for a business/org by NAME, canonical-entity aware. Returns the
    records plus `distinct_canonical_entities`: if >1, the name spans multiple
    distinct legal entities (each strong-ID/EIN-separated, e.g. national bodies
    with per-chapter EINs are NOT collapsed). Records sharing a canonical_entity_id
    are the same real org. Use get_canonical_entity for one precise entity."""
    try:
        return store.for_entity(name)
    except store.IndexNotReady:
        return _not_ready_envelope()
    except store.QueryTimeout:
        return dict(_BUSY)

@mcp.tool()
def get_canonical_entity(canonical_entity_id: str, tiers: str = "strong_id",
                         min_confidence: float = 0.0, link_types: str = "") -> dict:
    """All records for ONE canonical entity (id like 'EIN:123456789', 'CIK:...',
    'NPI:...'), linked by a shared strong identifier or a shared name+address, not
    by name alone. The precise unified-entity view. Also reports owns_parcel_count —
    the parcels this entity OWNS (assessor roll resolved into the graph); call
    what_entity_owns for the parcel list. Filters: tiers ('strong_id' resolver edges only,
    or 'all' to add labelled name_unique); min_confidence (0-1) drops records below that
    entity_confidence; link_types (comma list, e.g. 'strong-id,name+address') keeps only
    those edge types."""
    return store.for_canonical_entity(canonical_entity_id,
                                      tiers=("all" if tiers == "all" else "strong_id"),
                                      min_confidence=(min_confidence or None),
                                      link_types=(link_types or None))

@mcp.tool()
def what_entity_owns(entity_id: str, limit: int = 200) -> dict:
    """What a canonical entity OWNS — the parcels its assessor-roll ownership resolves
    to (the persisted `owns` edge), joined by OWNERSHIP, not co-location. Pass a
    canonical_entity_id: a strong-ID entity ('UEI:...', 'EIN:...', 'CIK:...'), an
    owner-cluster ('OWNCL:<state>:<hash>' — many shell/variant LLC names at one
    mailing address folded into one entity, the beneficial-ownership/portfolio
    signal), or a name+address entity ('NA:...'). Returns the portfolio summary
    (parcel count, folded owner-name count, states) plus the owned parcels. For a
    strong-ID entity, get_canonical_entity returns its full dossier
    (SAM/PPP/litigation/...) on the SAME id — so one entity shows BOTH what it owns
    and its public-record footprint. Get an id from a record's canonical_entity_id,
    from records_for_entity, or from a parcel's owner_entity field."""
    return store.entity_owns(entity_id, limit)

@mcp.tool()
def area_context(zip: str = "", county_fips: str = "", county: str = "", state: str = "") -> dict:
    """The geographic CONTEXT stack for a location — official federal area data
    keyed by geography and DATED (spatiotemporal): Census ACS demographics/economics
    (ZCTA + county + state, vintages 2013/2018/2023 — median income, home value,
    rent, poverty, unemployment, ownership), FEMA National Risk Index (county
    hazard risk incl. flood/wildfire/tornado/hurricane), FEMA disaster declarations
    (dated events), BLS QCEW employment + wages (county time series), NOAA
    storm events (dated, with damage), and EIA energy (state retail electricity
    price by sector + net generation mix by fuel, annual series). These are
    AGGREGATES, never entities and never person-level. Pass a 5-digit zip and/or county (name + 2-letter state, or
    county_fips). Every records_at_parcel response also carries a compact
    area_context stack automatically."""
    return store.area_context(zip_code=zip or None, county_fips=county_fips or None,
                              county_name=county or None, state=state or None)

@mcp.tool()
def records_in_area(county_fips: str = "", county: str = "", state: str = "",
                    place_geoid: str = "", dataset_type: str = "", limit: int = 50,
                    offset: int = 0) -> dict:
    """Everything in a county or place — the ACTUAL public records located there (permits,
    licenses, inspections, property assessments, businesses, ...), not just the aggregate
    area_context. Backed by the sorted geo index so it's a pruned lookup, and returns the
    true total_records count plus a bounded sample. Pass county_fips (or county name +
    2-letter state) OR a Census place_geoid; optionally filter by dataset_type
    (building_permit, business_license, food_inspection, property_assessment, ...)."""
    return store.records_in_area(county_fips=county_fips or None, county_name=county or None,
                                 state=state or None, place_geoid=place_geoid or None,
                                 dataset_type=dataset_type or None, limit=limit, offset=offset)

@mcp.tool()
def parcels_near(lat: float, lon: float, radius_m: int = 250, limit: int = 50) -> dict:
    """Parcel shapes (polygons) near a lat/lon point — each parcel returns its id,
    centroid, and geometry_wkt (EPSG:4326) for map rendering / spatial context. Pilot
    coverage (Cuyahoga OH, Polk MN); expands as more counties are harvested. Also,
    records_at_parcel now returns the parcel's geometry when available."""
    return store.parcels_near(lat, lon, radius_m=radius_m, limit=limit)

@mcp.tool()
def get_record(record_id: str) -> dict:
    """Fetch one full normalized record by its id, including source lineage
    (source_dataset, source_url, source_license) and its confidence/provenance."""
    return store.get_record(record_id) or {"error": "not found"}

@mcp.tool()
def data_freshness() -> dict:
    """Per-source refresh currency for the whole store: when each source was last
    refreshed, rows added, max record date, cadence, and any staleness/failure
    alerts. Honest: last_refreshed is when THIS platform last pulled the source;
    the publisher's own lag is upstream. """
    return store.freshness()

if __name__ == "__main__":
    mcp.run()
