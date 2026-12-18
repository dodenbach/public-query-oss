"""
NYC PLUTO -> serving-lake parcel layer (ENRICH THE CORE Part 3.5B). Pulls the
official NYC Dept of City Planning PLUTO tax-lot dataset (NYC Open Data
64uk-42ks, ~858k lots) through the portal's documented SODA API and writes a
LAKE-SCHEMA parquet so NYC joins the parcel spine like every other state layer:

  state='NY', county=<borough>, parcel=BBL (digits, the exact tax-lot key),
  situs_addr/situs_city/situs_zip, owner=OwnerName, lat/lon.

The 571k staged NYC DOF sales carry BBL -> they attach by EXACT BBL KEY (better
than geometry; geometry stays the fallback for non-BBL sources).

COMPLIANCE: PLUTO OwnerName includes individual owners (public assessor record).
They are kept as the parcel's display owner (same as every assessor roll in the
lake) but is_entity=false -> the ownership bridge NEVER indexes them as a person
(standing person-level exclusion). is_entity=true only for clearly-business
names (the same business-token rule the recorder connector uses). PLUTO has no
mailing address -> mail_* are NULL (no mailing clusters for NYC; noted).

Run:  modal run --detach ingest/modal_nyc_pluto.py::pull
Then: modal volume get pq-federal-bulk lake_nyc_pluto.parquet ...  (local lake)
      modal volume put YOUR-R2-BUCKET ... parcels/NY/NYC_pluto.parquet  (bridge lake)
"""
import modal

app = modal.App("pq-nyc-pluto")
img = modal.Image.debian_slim().pip_install("duckdb==1.1.3")
vol = modal.Volume.from_name("pq-federal-bulk")

BORO = {"MN": "New York", "BX": "Bronx", "BK": "Kings", "QN": "Queens", "SI": "Richmond"}
BIZ = (r"\b(LLC|L L C|INC|INCORPORATED|CORP|CORPORATION|CO|COMPANY|LP|LLP|LTD|TRUST|BANK|N A|"
       r"ASSOCIATES?|PARTNERS|HOLDINGS|GROUP|ENTERPRISES|PROPERTIES|REALTY|CAPITAL|FUND|"
       r"DEVELOPMENT|HOMES|BUILDERS|CHURCH|AUTHORITY|CITY OF|HOUSING)\b")


@app.function(image=img, volumes={"/out": vol}, timeout=5400, cpu=4.0, memory=16384)
def pull(cap: int = 0):
    import os, json, time, urllib.request, urllib.parse, duckdb
    dom, ds = "data.cityofnewyork.us", "64uk-42ks"
    fields = ["bbl", "address", "borough", "zipcode", "ownername", "latitude", "longitude"]
    cu = f"https://{dom}/resource/{ds}.json?$select=count(1)"
    with urllib.request.urlopen(urllib.request.Request(cu, headers={"User-Agent": "public-query research"}), timeout=60) as r:
        total = int(list(json.load(r)[0].values())[0])
    if cap:
        total = min(total, cap)
    print(f"PLUTO: {total:,} tax lots to pull", flush=True)
    page = 50000; off = 0; jl = "/tmp/pluto.jsonl"; got = 0
    with open(jl, "w") as fh:
        while off < total:
            p = {"$limit": min(page, total - off), "$offset": off, "$order": ":id",
                 "$select": ",".join(fields)}
            u = f"https://{dom}/resource/{ds}.json?" + urllib.parse.urlencode(p)
            d = None
            for _ in range(6):
                try:
                    with urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "public-query research"}), timeout=180) as r:
                        d = json.load(r); break
                except Exception:
                    time.sleep(3)
            if not d:
                break
            for row in d:
                fh.write(json.dumps(row) + "\n")
            got += len(d)
            if len(d) < p["$limit"]:
                break
            off += len(d)
            if got % 250000 == 0:
                print(f"  ...{got:,}", flush=True)
    print(f"  fetched {got:,}", flush=True)
    con = duckdb.connect(); con.execute("PRAGMA threads=4")
    con.execute(f"""CREATE OR REPLACE TABLE lines AS SELECT line FROM
      read_csv('{jl}', delim=chr(31), header=false, quote='', columns={{'line':'VARCHAR'}}, ignore_errors=true)""")
    proj = ", ".join(f"json_extract_string(line,'$.{f}') {f}" for f in fields)
    con.execute(f"CREATE OR REPLACE TABLE raw AS SELECT {proj} FROM lines")
    boro_case = " ".join(f"WHEN '{k}' THEN '{v}'" for k, v in BORO.items())
    con.execute(f"""CREATE OR REPLACE TABLE t AS
      SELECT 'NY' state,
        CASE upper(borough) {boro_case} ELSE borough END county,
        regexp_replace(bbl,'\\..*$','') parcel,
        upper(trim(address)) situs_addr,
        CASE upper(borough) WHEN 'MN' THEN 'NEW YORK' WHEN 'BX' THEN 'BRONX' WHEN 'BK' THEN 'BROOKLYN'
             WHEN 'QN' THEN 'QUEENS' WHEN 'SI' THEN 'STATEN ISLAND' ELSE borough END situs_city,
        zipcode situs_zip,
        upper(trim(ownername)) "owner",
        NULL mail_addr, NULL mail_city, NULL mail_state, NULL mail_zip,
        (ownername IS NOT NULL AND regexp_matches(upper(ownername), '{BIZ}')) is_entity,
        false excluded_owner,
        TRY_CAST(latitude AS DOUBLE) lat, TRY_CAST(longitude AS DOUBLE) lon
      FROM raw
      WHERE bbl IS NOT NULL AND regexp_replace(bbl,'\\..*$','') <> ''""")
    con.execute("COPY t TO '/out/lake_nyc_pluto.parquet' (FORMAT PARQUET)")
    vol.commit()
    n, ne, na = con.execute("""SELECT count(*), sum(is_entity::INT),
        sum((situs_addr IS NOT NULL AND situs_addr<>'')::INT) FROM t""").fetchone()
    print(f"wrote /out/lake_nyc_pluto.parquet: {n:,} parcels | business-owner {ne:,} | with situs {na:,}", flush=True)
    return {"parcels": n, "business_owner": ne, "with_situs": na}


@app.local_entrypoint()
def main(cap: int = 0):
    import json
    print(json.dumps(pull.remote(cap=cap), indent=1))
