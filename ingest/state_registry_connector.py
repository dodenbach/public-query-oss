#!/usr/bin/env python3
"""
STATE-REGISTRY (Secretary-of-State) connector — build #2 off SOURCE_MAP.md, the
business_entity KEYSTONE. SoS filings are the operating-business population that
shares NAME+ADDRESS with city licenses + federal facilities/contractors, so this
is where cross-source linking should finally materialize via the resolver's
MEDIUM tier (name+address) — SoS data has no federal strong ID (EIN/CIK/NPI).

HETEROGENEITY REALITY (like ArcGIS Hub): 50 registries = 50 systems. Many are
search-only or ToS-prohibit scraping; third-party aggregators (OpenCorporates
bulk) are ToS-EXCLUDED. So we INGEST only states with clean, open, OFFICIAL
bulk/API business-entity data (verified live) and DEFER the rest with reasons.
Report honest coverage (X of 50). Never claim national.

Pipeline (same gates, none bypassed): per-state adapter fetch -> SOURCE-AUTHORITY
gate (official SoS only) -> COMPLIANCE gate (business-level; ENTITY-CENTRIC, we
do NOT build a person index from agent/officer names) -> schema-map -> QUALITY
gate -> normalize (+lineage+confidence). Canonical resolution + parcel-spine join
run after via resolver.py + spine.py. Bounded LABELED samples this pass; states
with full bulk noted for a later Modal pass (not bulk-loaded now).

Usage: python state_registry_connector.py [ingest]
"""
import os, sys, json, datetime
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import socrata_connector as S

RAW = os.path.join(S.ROOT, "data", "raw_state_sos"); os.makedirs(RAW, exist_ok=True)
SAMPLE_DEFAULT = 4000   # bounded, LABELED sample per state

def _j(*xs):
    return " ".join(str(x).strip() for x in xs if x and str(x).strip())

# ---------------- per-state ADAPTERS (verified live 2026-07-27) ----------------
# Each maps one official-SoS Socrata row -> the unified row shape. Entity = the
# BUSINESS name only; agent/officer person-names are kept as filing metadata in
# attrs, never surfaced as a searchable entity (entity-centric, no person index).

def m_co(r):  # Colorado Dept of State (CDOS) — full entity registry
    return dict(rid=r.get("entityid"), entity_raw=r.get("entityname"),
        address_raw=_j(r.get("principaladdress1"), r.get("principalcity"), r.get("principalstate"), r.get("principalzipcode")),
        lat=None, lon=None, date_raw=r.get("entityformdate"), status=r.get("entitystatus"),
        title_raw=r.get("entitytype") or "Business entity",
        attrs={"reg_number": r.get("entityid"), "entity_type": r.get("entitytype"),
               "status": r.get("entitystatus"), "formation_jurisdiction": r.get("jurisdictonofformation"),
               "registered_agent": _j(r.get("agentfirstname"), r.get("agentlastname")) or None,
               "agent_address": _j(r.get("agentprincipaladdress1"), r.get("agentprincipalcity"),
                                   r.get("agentprincipalstate"), r.get("agentprincipalzipcode")) or None})

def m_ny(r):  # NY Dept of State, Division of Corporations — Active Corporations
    return dict(rid=r.get("dos_id"), entity_raw=r.get("current_entity_name"),
        address_raw=_j(r.get("dos_process_address_1"), r.get("dos_process_city"), r.get("dos_process_state"), r.get("dos_process_zip")),
        lat=None, lon=None, date_raw=(r.get("initial_dos_filing_date") or "")[:10], status="Active",
        title_raw=r.get("entity_type") or "Business entity",
        attrs={"reg_number": r.get("dos_id"), "entity_type": r.get("entity_type"),
               "status": "Active", "formation_jurisdiction": r.get("jurisdiction"),
               "county": r.get("county"), "dos_process_name": r.get("dos_process_name")})

def m_or(r):  # OR SoS Corporation Division — Active Businesses ALL
    return dict(rid=r.get("registry_number"), entity_raw=r.get("business_name"),
        address_raw=_j(r.get("address"), r.get("city"), r.get("state"), r.get("zip")),
        lat=None, lon=None, date_raw=(r.get("registry_date") or "")[:10], status="Active",
        title_raw=r.get("entity_type") or "Business entity",
        attrs={"reg_number": r.get("registry_number"), "entity_type": r.get("entity_type"),
               "status": "Active", "formation_jurisdiction": r.get("jurisdiction"),
               "name_type": r.get("associated_name_type")})

def m_pa(r):  # PA Dept of State — Registered Businesses (current)
    ll = r.get("georeferenced_latitude__longitude") or {}
    coords = (ll.get("coordinates") if isinstance(ll, dict) else None) or [None, None]
    return dict(rid=r.get("filing_number"), entity_raw=r.get("business_name"),
        address_raw=_j(r.get("address_line1"), r.get("city"), r.get("state"), r.get("zip")),
        lat=coords[1], lon=coords[0], date_raw=(r.get("creationdate") or "")[:10], status=None,
        title_raw=r.get("typeofbusinessregistration") or "Business entity",
        attrs={"reg_number": r.get("filing_number"), "entity_type": r.get("typeofbusinessregistration"),
               "county": r.get("shortcountyname")})
        # NB: PA rows carry officer party_type/first_name/last_name — deliberately DROPPED (no person index)

def m_wa(r):  # WA Dept of Revenue — UBI (business name + city only; no street)
    return dict(rid=_j(r.get("ubi"), r.get("locationid")) or r.get("businessid"), entity_raw=r.get("businessname"),
        address_raw=_j(r.get("city"), "WA") or None,   # city-only; no street address published
        lat=None, lon=None, date_raw=None, status=None, title_raw="Registered business (UBI)",
        attrs={"reg_number": r.get("ubi"), "legal_name": r.get("legalname"), "city": r.get("city")})

# state, domain, dataset, official authority (source-authority gate), mapper, sample cap, has-street-addr
INGEST = [
  {"st":"CO","name":"Colorado","dom":"data.colorado.gov","ds":"4ykn-tg5h","prov":"Colorado Department of State (CDOS)","map":m_co,"cap":6000,"street":True,"bulk":"data.colorado.gov 4ykn-tg5h (full CSV/API export available)"},
  {"st":"NY","name":"New York","dom":"data.ny.gov","ds":"n9v6-gdp6","prov":"New York State Department of State, Division of Corporations","map":m_ny,"cap":4000,"street":True,"bulk":"data.ny.gov n9v6-gdp6 (full export available)"},
  {"st":"OR","name":"Oregon","dom":"data.oregon.gov","ds":"tckn-sxa6","prov":"Oregon Secretary of State, Corporation Division","map":m_or,"cap":3000,"street":True,"bulk":"data.oregon.gov tckn-sxa6 (full export available)"},
  {"st":"PA","name":"Pennsylvania","dom":"data.pa.gov","ds":"xvd7-5r2c","prov":"Pennsylvania Department of State","map":m_pa,"cap":3000,"street":True,"bulk":"data.pa.gov xvd7-5r2c (full export available)"},
  {"st":"WA","name":"Washington","dom":"data.wa.gov","ds":"5t5b-7yy4","prov":"Washington State Department of Revenue (business registry)","map":m_wa,"cap":2000,"street":False,"bulk":"data.wa.gov 5t5b-7yy4 (full export available)"},
]

# DEFERRED (verified live or documented) — honest coverage accounting, X of 50
DEFERRED = [
  {"st":"CT","name":"Connecticut","reason":"data.ct.gov ah3s-bes7 is a filing-EVENT log (Annual Reports etc.); the name field is a filing number, no business name or address -> not an entity registry. Defer until an entity-level CT dataset is found."},
  {"st":"TX","name":"Texas","reason":"No official open bulk/API business-entity data on data.texas.gov; TX SOSDirect is search-only + fee-per-search. Defer (search-only)."},
  {"st":"IL","name":"Illinois","reason":"No SoS business-entity dataset on data.illinois.gov / Socrata; IL cyberdriveillinois is search-only. Defer."},
  {"st":"FL","name":"Florida","reason":"Sunbiz publishes bulk data files (SFTP/quarterly), not a Socrata/JSON API; official + open -> a Modal bulk-download candidate, not a live-API adapter this pass. Defer to bulk pass."},
  {"st":"CA","name":"California","reason":"CA SoS bizfile bulk is a flat-file download (not Socrata/JSON API); official but not a live adapter this pass. Defer to bulk pass."},
  {"st":"DC","name":"District of Columbia","reason":"opendata.dc.gov is ArcGIS Hub (not Socrata catalog here); business licensing (DLCP) is separate. Defer to a targeted adapter."},
  {"st":"MD","name":"Maryland","reason":"opendata.maryland.gov SDAT dataset is an AGGREGATE business COUNT, not an entity-level registry. Defer."},
  {"st":"__rest__","name":"remaining ~42 states","reason":"No official open bulk/API business-entity dataset surfaced via the Socrata catalog this pass; most SoS registries are search-only portals or ToS-prohibit bulk/scraping. Third-party aggregators (OpenCorporates bulk) are ToS-EXCLUDED per SOURCE_MAP.md. Deferred pending per-state official-source verification."},
]

def normalize(rawp, st, name, prov):
    con = S._con()
    jur = f"{name} (SoS)"
    con.execute(f"""CREATE OR REPLACE TABLE t AS
    WITH r AS (SELECT unnest(rows) x FROM read_json('{rawp}', maximum_object_size=800000000, columns={{'rows':
      'STRUCT(rid VARCHAR, entity_raw VARCHAR, address_raw VARCHAR, lat VARCHAR, lon VARCHAR, date_raw VARCHAR, status VARCHAR, title_raw VARCHAR, attrs VARCHAR)[]'}})),
    e AS (SELECT x.rid rid, x.entity_raw ent, x.address_raw addr, TRY_CAST(x.lat AS DOUBLE) lat,
                 TRY_CAST(x.lon AS DOUBLE) lon, x.date_raw dr, x.status stt, x.title_raw ttl, x.attrs attrs FROM r
          WHERE x.entity_raw IS NOT NULL AND trim(x.entity_raw)<>'')
    SELECT 'state_sos:{st}:'||e.rid record_id, 'state_sos:{st}' dataset, 'business_entity' dataset_type,
      '{jur}' jurisdiction, 'entity' key_type,
      collapse(coalesce(nullif(e.ttl,''),'Business entity'))||' — '||collapse(e.ent) title,
      TRY_CAST(e.dr AS DATE) event_date, collapse(e.addr) address, base(e.addr) address_base,
      NULL parcel, e.lat, e.lon, collapse(e.ent) entity_name, entkey(e.ent) entity_key,
      collapse(e.stt) status, NULL::DOUBLE amount, e.attrs attributes, '{st}_sos' source_dataset,
      'https://{[x['dom'] for x in INGEST if x['st']==st][0]}/d/{[x['ds'] for x in INGEST if x['st']==st][0]}' source_url,
      '{prov.replace(chr(39),chr(32))}' source_license,
      CASE WHEN e.addr IS NOT NULL THEN 'entity+registered_address' ELSE 'entity_name' END provenance,
      CASE WHEN e.addr IS NOT NULL THEN 0.9 ELSE 0.8 END confidence, '{S.NOW}' pulled_at
    FROM e""")
    con.execute(f"COPY t TO '{S.OUT}/sos_{st}.parquet' (FORMAT PARQUET)")
    return con.execute("SELECT count(*) FROM t").fetchone()[0]

def run():
    manifest = []
    deep = os.environ.get("SOS_DEEP")   # deepen ALL states to this cap (full where < cap)
    for spec in INGEST:
        st, name, dom, ds, prov, mp = (spec["st"], spec["name"], spec["dom"], spec["ds"], spec["prov"], spec["map"])
        cap = int(deep) if deep else spec.get("cap", SAMPLE_DEFAULT)
        # SOURCE-AUTHORITY GATE: official SoS / state business-registry only
        if not any(k in prov.lower() for k in ["secretary of state", "department of state", "corporation", "department of revenue", "cdos"]):
            manifest.append({"state": st, "ingested": 0, "note": f"source-authority REJECT: '{prov}' not an official SoS/registry"}); continue
        # COMPLIANCE GATE (business_entity is business-level -> clean; run it anyway)
        v, why = S.compliance("business entity registration corporation", "business_entity", [], list(mp({}).get("attrs", {}).keys()))
        if v != "accept":
            manifest.append({"state": st, "ingested": 0, "note": f"compliance {v}: {why}"}); print(f"  GATED {st}: {v}"); continue
        rows = S.soda_pull(dom, ds, None, cap)
        if not rows:
            manifest.append({"state": st, "ingested": 0, "note": "empty pull"}); print(f"  {st}: empty"); continue
        mapped = []
        for i, r in enumerate(rows):
            m = mp(r)
            if not (m.get("entity_raw") and str(m["entity_raw"]).strip()):
                continue  # QUALITY GATE: must carry a business name
            # unique record id: registries repeat a reg number across name-type/address rows
            m["rid"] = f"{m.get('rid') or 'na'}-{i}"
            m["attrs"] = json.dumps({k: v for k, v in (m.get("attrs") or {}).items() if v}, default=str)
            mapped.append(m)
        kept = len(mapped)
        if kept < 0.30 * len(rows):
            manifest.append({"state": st, "ingested": 0, "note": f"QUALITY REJECT: only {kept}/{len(rows)} carried a business name"}); continue
        rawp = f"{RAW}/{st}.json"; json.dump({"rows": mapped}, open(rawp, "w"))
        n = normalize(rawp, st, name, prov)
        with_addr = sum(1 for m in mapped if m.get("address_raw"))
        manifest.append({"state": st, "dataset": f"state_sos:{st}", "provider": prov, "ingested": n,
                         "pulled": len(rows), "with_street_address": with_addr,
                         "sample": True, "bulk_available": spec.get("bulk")})
        print(f"  {st} {name:14} {prov[:38]:38} kept {n}/{len(rows)} (addr {with_addr})")
    out = {"generated": S.NOW, "ingested_states": [m for m in manifest if m.get("ingested", 0) > 0],
           "gated_states": [m for m in manifest if m.get("ingested", 0) == 0],
           "deferred_states": DEFERRED,
           "coverage_note": f"{sum(1 for m in manifest if m.get('ingested',0)>0)} of 50 states ingested (official-SoS, open, entity-level, verified live); rest deferred with reasons. NOT national."}
    json.dump(out, open(f"{S.MAN}/state_sos_manifest.json", "w"), indent=1)
    print(f"\nCOVERAGE: {out['coverage_note']}")
    S.rebuild_store()

if __name__ == "__main__":
    run()
