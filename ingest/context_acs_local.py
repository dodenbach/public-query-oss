#!/usr/bin/env python3
"""
CONTEXT LAYER 1 — Census ACS 5-year (the backbone). Area demographics + economics
at ZCTA / county / state, THREE vintages (2013, 2018, 2023) so the context is
time-stamped and has a historical axis. CONTEXT data: aggregates keyed by
geography, never entities, never person-level (ACS is already aggregate-only).

Key: CENSUS_API_KEY BY NAME from ../.env.local (never printed). Runs locally
(cheap: ~9 API calls), writes data/raw_federal_bulk/ctx_census_acs5.parquet +
a county NAME->FIPS crosswalk (for joining the spine's county names), then
`modal volume put` both.

Run: .venv/bin/python ingest/context_acs_local.py
"""
import os, sys, json, urllib.request, urllib.parse
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import socrata_connector as S
import duckdb

OUT = os.path.join(S.ROOT, "data", "raw_federal_bulk")
os.makedirs(OUT, exist_ok=True)

def _key():
    for p in [os.path.join(S.ROOT, "..", ".env.local")]:
        if os.path.exists(p):
            for line in open(p):
                if line.startswith("CENSUS_API_KEY="):
                    return line.split("=", 1)[1].strip()
    return None

# compact, high-value ACS variable set (all aggregate):
VARS = {
    "B01003_001E": "population",
    "B01002_001E": "median_age",
    "B19013_001E": "median_household_income",
    "B25077_001E": "median_home_value",
    "B25064_001E": "median_gross_rent",
    "B23025_003E": "labor_force",
    "B23025_005E": "unemployed",
    "B17001_001E": "poverty_universe",
    "B17001_002E": "below_poverty",
    "B25003_001E": "occupied_units",
    "B25003_002E": "owner_occupied_units",
}
VINTAGES = [2023, 2018, 2013]
LEVELS = {  # geo_level -> for-clause
    "zcta": "zip code tabulation area:*",
    "county": "county:*",
    "state": "state:*",
}

def pull(vintage, level, forq, key):
    get = "NAME," + ",".join(VARS)
    u = (f"https://api.census.gov/data/{vintage}/acs/acs5?get={get}"
         f"&for={urllib.parse.quote(forq)}&key={key}")
    with urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "public-query research"}), timeout=300) as r:
        rows = json.load(r)
    hdr = rows[0]
    out = []
    for row in rows[1:]:
        d = dict(zip(hdr, row))
        if level == "zcta":
            gid = d.get("zip code tabulation area")
        elif level == "county":
            gid = (d.get("state") or "") + (d.get("county") or "")
        else:
            gid = d.get("state")
        metrics = {}
        for var, name in VARS.items():
            v = d.get(var)
            try:
                fv = float(v)
                metrics[name] = None if fv < 0 else fv   # Census sentinel negatives -> null
            except (TypeError, ValueError):
                metrics[name] = None
        # derived rates (guarded)
        lf, un = metrics.get("labor_force"), metrics.get("unemployed")
        pu, bp = metrics.get("poverty_universe"), metrics.get("below_poverty")
        ou, oo = metrics.get("occupied_units"), metrics.get("owner_occupied_units")
        metrics["unemployment_rate_pct"] = round(100 * un / lf, 1) if lf and un is not None else None
        metrics["poverty_rate_pct"] = round(100 * bp / pu, 1) if pu and bp is not None else None
        metrics["owner_occupied_pct"] = round(100 * oo / ou, 1) if ou and oo is not None else None
        out.append({"geo_level": level, "geo_id": gid, "geo_name": d.get("NAME"),
                    "source": "census_acs5", "context_type": "area_demographics",
                    "period": str(vintage), "attributes": json.dumps(metrics)})
    return out

def main():
    key = _key()
    print("CENSUS_API_KEY present:", bool(key))
    if not key:
        sys.exit("no key")
    all_rows, xwalk = [], []
    for vin in VINTAGES:
        for level, forq in LEVELS.items():
            try:
                rows = pull(vin, level, forq, key)
            except Exception as e:
                print(f"  {vin} {level}: FAIL {str(e)[:80]}"); continue
            all_rows += rows
            print(f"  {vin} {level:6}: {len(rows):,} geos")
            if vin == VINTAGES[0] and level == "county":
                for r in rows:  # county NAME->FIPS crosswalk (latest vintage)
                    nm = (r["geo_name"] or "").split(",")
                    xwalk.append({"county_fips": r["geo_id"],
                                  "county_name": nm[0].strip().upper()
                                  .replace(" COUNTY", "").replace(" PARISH", "").replace(" MUNICIPIO", ""),
                                  "state_name": (nm[1].strip().upper() if len(nm) > 1 else None)})
    con = duckdb.connect()
    con.execute("CREATE TABLE t (geo_level VARCHAR, geo_id VARCHAR, geo_name VARCHAR, source VARCHAR, context_type VARCHAR, period VARCHAR, attributes VARCHAR)")
    con.executemany("INSERT INTO t VALUES (?,?,?,?,?,?,?)",
                    [(r["geo_level"], r["geo_id"], r["geo_name"], r["source"], r["context_type"], r["period"], r["attributes"]) for r in all_rows])
    con.execute(f"COPY t TO '{OUT}/ctx_census_acs5.parquet' (FORMAT PARQUET)")
    con.execute("CREATE TABLE x (county_fips VARCHAR, county_name VARCHAR, state_name VARCHAR)")
    con.executemany("INSERT INTO x VALUES (?,?,?)", [(r["county_fips"], r["county_name"], r["state_name"]) for r in xwalk])
    con.execute(f"COPY x TO '{OUT}/ctx_county_xwalk.parquet' (FORMAT PARQUET)")
    print(f"\nwrote ctx_census_acs5.parquet: {len(all_rows):,} rows | county xwalk: {len(xwalk):,}")

if __name__ == "__main__":
    main()
