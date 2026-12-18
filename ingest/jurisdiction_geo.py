#!/usr/bin/env python3
"""
CANONICAL GEOGRAPHY — Level 1 (dataset/jurisdiction -> state + GEOID), 2026-08-13.

Every dataset carries ONE free-text `jurisdiction`; there are only ~143 distinct
strings across all 913 datasets, and ~130 of the messy ones are BARE DOMAINS
(honolulu.gov, kcmo.org) that neither the serve nor the marketing layer could map
to a state without a hand-built recovery table. This resolver is that table, done
ONCE at the source: jurisdiction -> {state_abbr, state_fips, scope}. It kills the
marketing session's private domain->state map and the serve's jurisdiction
inconsistency in one move. NO Modal — a tiny local crosswalk. (Level 2, the
record-level lat/lon -> place/county FIPS PIP, is the separate Modal step.)

Output: data/served/jurisdiction_geo.parquet  (jurisdiction -> geo).
"""
import os, sys, json
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "scripts"))
import coverage_map as CM   # existing classifier resolves ~98/143 (STATE_NAMES + LOCALITY_STATE)

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

STATE_FIPS = {"AL":"01","AK":"02","AZ":"04","AR":"05","CA":"06","CO":"08","CT":"09","DE":"10","FL":"12",
 "GA":"13","HI":"15","ID":"16","IL":"17","IN":"18","IA":"19","KS":"20","KY":"21","LA":"22","ME":"23",
 "MD":"24","MA":"25","MI":"26","MN":"27","MS":"28","MO":"29","MT":"30","NE":"31","NV":"32","NH":"33",
 "NJ":"34","NM":"35","NY":"36","NC":"37","ND":"38","OH":"39","OK":"40","OR":"41","PA":"42","RI":"44",
 "SC":"45","SD":"46","TN":"47","TX":"48","UT":"49","VT":"50","VA":"51","WA":"53","WV":"54","WI":"55",
 "WY":"56","DC":"11"}

# US-federal / nationwide sources: NO single state (correctly).
FEDERAL = {"US Federal", "bts.gov", "cdc.gov", "fcc.gov", "datahub.hhs.gov",
           "datahub.transportation.gov", "datahub.usac.org", "permits.performance.gov"}

# explicit bare-domain -> state map (verified per source; accuracy over cleverness).
DOMAIN_STATE = {
    "bayareametro.gov": "CA", "bloomington.in.gov": "IN", "brla.gov": "LA",
    "bythenumbers.sco.ca.gov": "CA", "cityofgainesville.org": "FL", "cityoforlando.net": "FL",
    "controllerdata.lacity.org": "CA", "cstx.gov": "TX", "datacatalog.cookcountyil.gov": "IL",
    "datahub.smcgov.org": "CA", "datainsights.encinitasca.gov": "CA", "dumfriesva.gov": "VA",
    "educationtocareer.data.mass.gov": "MA", "everettwa.gov": "WA", "fiscalfocus.pittsburghpa.gov": "PA",
    "framinghamma.gov": "MA", "fultoncountyga.gov": "GA", "health.data.ny.gov": "NY",
    "honolulu.gov": "HI", "howardcountymd.gov": "MD", "kcmo.org": "MO", "macoupincountyil.gov": "IL",
    "modestogov.com": "CA", "napacounty.gov": "CA", "oaklandca.gov": "CA",
    "open.piercecountywa.gov": "WA", "orcities.org": "OR", "performance.fultoncountyga.gov": "GA",
    "performance.princegeorgescountymd.gov": "MD", "providenceri.gov": "RI", "ramseycountymn.gov": "MN",
    "somervillema.gov": "MA", "sonomacounty.ca.gov": "CA",
    "transparentrichmond.org": "CA",   # Richmond, California's open-data portal
    "weho.org": "CA",                  # West Hollywood, CA
    # leaked dataset-id-as-jurisdiction (ingest artifact) -> Cook County IL
    "arcgisrec:parcel:gis_cookcountyil_b7c2bc": "IL",
    "arcgisrec:record:gis_cookcountyil_1bd848": "IL",
}


def resolve(jurisdiction: str):
    """-> dict {jurisdiction, state_abbr, state_fips, scope}. scope in
    {federal, statewide, local, other}. state_abbr None for federal/unknown."""
    j = (jurisdiction or "").strip()
    if j in FEDERAL:
        return {"jurisdiction": j, "state_abbr": None, "state_fips": None, "scope": "federal"}
    if j in DOMAIN_STATE:
        st = DOMAIN_STATE[j]
        return {"jurisdiction": j, "state_abbr": st, "state_fips": STATE_FIPS.get(st), "scope": "local"}
    scope, states = CM.classify("", j)   # existing classifier (statewide/local/nationwide_federal)
    if scope == "nationwide_federal":
        return {"jurisdiction": j, "state_abbr": None, "state_fips": None, "scope": "federal"}
    if states:
        st = states[0]
        return {"jurisdiction": j, "state_abbr": st, "state_fips": STATE_FIPS.get(st),
                "scope": scope if scope in ("statewide", "local") else "local"}
    return {"jurisdiction": j, "state_abbr": None, "state_fips": None, "scope": "other"}


def build(jurisdictions):
    import duckdb
    rows = [resolve(j) for j in jurisdictions]
    con = duckdb.connect()
    con.execute("""CREATE TABLE g(jurisdiction VARCHAR, state_abbr VARCHAR, state_fips VARCHAR, scope VARCHAR)""")
    con.executemany("INSERT INTO g VALUES (?,?,?,?)",
                    [(r["jurisdiction"], r["state_abbr"], r["state_fips"], r["scope"]) for r in rows])
    out = os.path.join(ROOT, "data", "served", "jurisdiction_geo.parquet")
    os.makedirs(os.path.dirname(out), exist_ok=True)
    con.execute(f"COPY g TO '{out}' (FORMAT PARQUET)")
    return rows, out


if __name__ == "__main__":
    cov = json.load(open(os.path.join(ROOT, "data", "coverage_map.json")))
    jur = sorted({dd["jurisdiction"] for v in cov["by_type"].values()
                  for dd in v["datasets"] if dd.get("jurisdiction")})
    rows, out = build(jur)
    from collections import Counter
    unknown = [r["jurisdiction"] for r in rows if r["scope"] == "other"]
    sc = Counter(r["scope"] for r in rows)
    st = Counter(r["state_abbr"] for r in rows if r["state_abbr"])
    print(f"resolved {len(rows)} jurisdictions -> {out}")
    print(f"scope mix: {dict(sc)}")
    print(f"distinct states covered: {len(st)}")
    print(f"UNRESOLVED (scope=other, want 0): {len(unknown)}")
    for u in unknown:
        print("   ", u)
