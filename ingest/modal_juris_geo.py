"""
#4 address->geography (name-crosswalk tier, no geocoding): resolve county FIPS from
the record `jurisdiction` field ("County, ST") via ctx_county_xwalk. Covers the huge
address-bearing majority that has no lat/lon (assessor parcels + county-jurisdiction
records) so they enter the "everything in my county" query surface. PIP (coordinate)
county always wins: this only fills record_ids NOT already in geo_county.

Writes served_p/geo_county partitions (provenance = jurisdiction). Resumable per
dataset (skips datasets whose geo already covers them + those with a _jdone marker).
  MODAL_PROFILE=YOUR_MODAL_PROFILE modal run ingest/modal_juris_geo.py::run
"""
import os
import modal, os

app = modal.App("pq-juris-geo")
img = (modal.Image.debian_slim(python_version="3.12")
       .apt_install("wget", "unzip")
       .pip_install("duckdb==1.1.3", "boto3", "requests", "certifi"))
R2 = modal.Secret.from_name("r2-credentials")

STATE_ABBR_NAME = {
    "AL": "ALABAMA", "AK": "ALASKA", "AZ": "ARIZONA", "AR": "ARKANSAS", "CA": "CALIFORNIA",
    "CO": "COLORADO", "CT": "CONNECTICUT", "DE": "DELAWARE", "DC": "DISTRICT OF COLUMBIA",
    "FL": "FLORIDA", "GA": "GEORGIA", "HI": "HAWAII", "ID": "IDAHO", "IL": "ILLINOIS",
    "IN": "INDIANA", "IA": "IOWA", "KS": "KANSAS", "KY": "KENTUCKY", "LA": "LOUISIANA",
    "ME": "MAINE", "MD": "MARYLAND", "MA": "MASSACHUSETTS", "MI": "MICHIGAN", "MN": "MINNESOTA",
    "MS": "MISSISSIPPI", "MO": "MISSOURI", "MT": "MONTANA", "NE": "NEBRASKA", "NV": "NEVADA",
    "NH": "NEW HAMPSHIRE", "NJ": "NEW JERSEY", "NM": "NEW MEXICO", "NY": "NEW YORK",
    "NC": "NORTH CAROLINA", "ND": "NORTH DAKOTA", "OH": "OHIO", "OK": "OKLAHOMA", "OR": "OREGON",
    "PA": "PENNSYLVANIA", "RI": "RHODE ISLAND", "SC": "SOUTH CAROLINA", "SD": "SOUTH DAKOTA",
    "TN": "TENNESSEE", "TX": "TEXAS", "UT": "UTAH", "VT": "VERMONT", "VA": "VIRGINIA",
    "WA": "WASHINGTON", "WV": "WEST VIRGINIA", "WI": "WISCONSIN", "WY": "WYOMING", "PR": "PUERTO RICO",
}


@app.function(image=img, secrets=[R2], timeout=10800, cpu=8.0, memory=32768)
def juris():
    import duckdb, os, hashlib, boto3
    os.makedirs("/tmp/spill", exist_ok=True)
    con = duckdb.connect(config={"threads": 8})
    con.execute("SET memory_limit='24GB'; SET temp_directory='/tmp/spill'; SET preserve_insertion_order=false;")
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"SET s3_endpoint='{os.environ['R2_ENDPOINT'].replace('https://','')}';")
    con.execute(f"SET s3_access_key_id='{os.environ['R2_ACCESS_KEY_ID']}';")
    con.execute(f"SET s3_secret_access_key='{os.environ['R2_SECRET_ACCESS_KEY']}';")
    con.execute("SET s3_url_style='path'; SET s3_use_ssl=true;")
    b = os.environ.get("R2_BUCKET", "YOUR-R2-BUCKET")
    s3 = boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"], aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"], aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])
    pg = s3.get_paginator("list_objects_v2")

    # county lookup: (state_abbr, COUNTY_UPPER) -> (county_fips, state_abbr). ctx_county_xwalk
    # is (county_fips, county_name UPPER, state_name FULL); invert the state name.
    name2abbr = ",".join(f"('{n}','{a}')" for a, n in STATE_ABBR_NAME.items())
    con.execute(f"CREATE TABLE sabbr(state_name VARCHAR, abbr VARCHAR); INSERT INTO sabbr VALUES {name2abbr};")
    con.execute(f"""CREATE TABLE cxw AS
        SELECT s.abbr AS st, upper(x.county_name) AS cty, x.county_fips
        FROM read_parquet('s3://{b}/pubquery/context/ctx_county_xwalk.parquet') x
        JOIN sabbr s ON s.state_name = upper(x.state_name)""")
    ncx = con.execute("SELECT count(*) FROM cxw").fetchone()[0]
    con.execute("CREATE INDEX cxi ON cxw (st, cty)")
    print(f"county xwalk: {ncx}", flush=True)

    # dataset partitions to process = records datasets. Skip a dataset if it already has a
    # _jdone marker (resumable). geo_county PIP partitions are per-dataset; we exclude
    # record_ids already present there so PIP county always wins.
    parts = []
    for page in pg.paginate(Bucket=b, Prefix="pubquery/served_p/records/", Delimiter="/"):
        parts += [cp["Prefix"].split("dataset=", 1)[1].rstrip("/") for cp in page.get("CommonPrefixes", []) if "dataset=" in cp["Prefix"]]
    jdone = set()
    for page in pg.paginate(Bucket=b, Prefix="pubquery/staging/geo/_jdone/"):
        jdone |= {o["Key"].rsplit("/", 1)[-1] for o in page.get("Contents", [])}
    print(f"record datasets: {len(parts)} | jdone: {len(jdone)}", flush=True)

    total = 0; nparts = 0; processed = 0; errs = 0
    for i, ds in enumerate(parts):
        tag = hashlib.md5(ds.encode()).hexdigest()[:12]
        if tag in jdone:
            continue
        enc = "dataset=" + ds.replace(":", "%3A")
        # skip datasets that already have PIP geo_county (merging into a partial partition
        # is a riskier follow-on); write only for datasets with NO geo_county -> the bulk
        # (assessor + other no-coord datasets), as clean NEW partitions (no overwrite).
        if s3.list_objects_v2(Bucket=b, Prefix=f"pubquery/served_p/geo_county/{enc}/", MaxKeys=1).get("KeyCount", 0) > 0:
            s3.put_object(Bucket=b, Key=f"pubquery/staging/geo/_jdone/{tag}", Body=b""); processed += 1; continue
        rec = f"read_parquet('s3://{b}/pubquery/served_p/records/{enc}/*.parquet', union_by_name=1)"
        local = "/tmp/jgc.parquet"
        try:
            n = con.execute(f"""COPY (
                SELECT r.record_id, r.dataset, c.county_fips, c.st AS county_state
                FROM (SELECT record_id, dataset,
                        upper(trim(regexp_extract(jurisdiction,'^(.*),\\s*([A-Z]{{2}})$',1))) cty,
                        regexp_extract(jurisdiction,'^(.*),\\s*([A-Z]{{2}})$',2) st
                      FROM {rec}
                      WHERE regexp_matches(jurisdiction,'^.*,\\s*[A-Z]{{2}}$')) r
                JOIN cxw c ON c.st = r.st AND c.cty = r.cty
                -- MULTI-COUNTY CITY GUARD: a city whose name collides with ONE county but
                -- which spans SEVERAL must NOT get a juris-text county — it would stamp that
                -- one county on every address citywide. NYC ('New York, NY' / 'New York City,
                -- NY') spans 5 counties; matching 'NEW YORK' -> New York County (36061) wrongly
                -- put Manhattan on Bronx/Brooklyn/Queens/Staten Island addresses. Better NULL
                -- than wrong; PIP still assigns the correct borough where coords exist.
                WHERE NOT (r.st = 'NY' AND r.cty IN ('NEW YORK', 'NEW YORK CITY'))
            ) TO '{local}' (FORMAT PARQUET)""").fetchone()
            m = n[0] if n else 0
            if m > 0:
                s3.upload_file(local, b, f"pubquery/served_p/geo_county/{enc}/data.parquet")
                total += m; nparts += 1
            if os.path.exists(local):
                os.remove(local)
        except Exception as e:
            errs += 1; print(f"[{i}] {ds[:40]} ERR {str(e)[:140]}", flush=True)
        s3.put_object(Bucket=b, Key=f"pubquery/staging/geo/_jdone/{tag}", Body=b"")
        processed += 1
        if processed % 50 == 0:
            print(f"progress {i}/{len(parts)} processed={processed} matched={total:,} parts={nparts} errs={errs}", flush=True)
    print(f"DONE juris-county {total:,} rows / {nparts} datasets / errs={errs}", flush=True)
    return {"rows": total, "datasets": nparts, "errs": errs}


@app.local_entrypoint()
def run():
    import json
    print("JURIS_GEO:", json.dumps(juris.remote(), default=str))
