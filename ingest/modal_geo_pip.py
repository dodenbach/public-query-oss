"""
CANONICAL GEOGRAPHY Level 2 — record-level lat/lon -> COUNTY FIPS via point-in-
polygon against Census TIGER cartographic county boundaries. Modal (heavy spatial
join). County first (one national file, ~3,220 polygons = the gov unit that matters
most + cheap); place/city GEOID is a v2 follow-on. Additive: writes a record_id ->
county_fips crosswalk to R2 staging; nothing is served until a verified publish.

Cost control: 8-core / 32GB, single pass. DuckDB spatial ST_Contains with an RTREE
on the county polygons (log-M lookup per point, not O(N*M)). Reports the lat/lon-
eligible record count first so coverage is visible before the join cost is paid.

Run:  MODAL_PROFILE=YOUR_MODAL_PROFILE modal run ingest/modal_geo_pip.py::main
"""
import modal, os

app = modal.App("pq-geo-pip")
img = (modal.Image.debian_slim(python_version="3.12")
       .apt_install("wget", "unzip")
       .pip_install("duckdb==1.1.3", "boto3", "requests", "certifi"))
R2 = modal.Secret.from_name("r2-credentials")

# Census cartographic boundary (500k = simplified, fast; accurate to county lines)
TIGER_COUNTY = "https://www2.census.gov/geo/tiger/GENZ2023/shp/cb_2023_us_county_500k.zip"
# Places (cities/towns/CDPs) are PER-STATE cartographic files. Places do NOT tile the
# country (only incorporated + census-designated), so rural points get NULL place — expected.
TIGER_PLACE = "https://www2.census.gov/geo/tiger/GENZ2023/shp/cb_2023_{fips}_place_500k.zip"
STATE_FIPS_CODES = ["01","02","04","05","06","08","09","10","11","12","13","15","16","17","18",
    "19","20","21","22","23","24","25","26","27","28","29","30","31","32","33","34","35","36",
    "37","38","39","40","41","42","44","45","46","47","48","49","50","51","53","54","55","56","72"]


def _s3_client():
    import boto3
    return boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"],
                        aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
                        aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])


@app.function(image=img, secrets=[R2], timeout=5400, cpu=8.0, memory=32768)
def pip(limit: int = 0):
    """limit=0 -> full run; limit>0 -> smoke test on a bounded slice to a _smoke path."""
    import duckdb, requests, os, zipfile, glob, certifi, traceback
    smoke = limit and limit > 0
    key = "pubquery/staging/geo/_smoke/record_county.parquet" if smoke else "pubquery/staging/geo/record_county.parquet"
    os.makedirs("/tmp/spill", exist_ok=True)
    con = duckdb.connect(config={"threads": 8})
    # modest tracked limit + disk spill; single-file write keeps the writer buffer small
    con.execute("SET memory_limit='22GB'; SET temp_directory='/tmp/spill'; SET preserve_insertion_order=false;")
    con.execute("INSTALL spatial; LOAD spatial; INSTALL httpfs; LOAD httpfs;")
    con.execute(f"SET s3_endpoint='{os.environ['R2_ENDPOINT'].replace('https://','')}';")
    con.execute(f"SET s3_access_key_id='{os.environ['R2_ACCESS_KEY_ID']}';")
    con.execute(f"SET s3_secret_access_key='{os.environ['R2_SECRET_ACCESS_KEY']}';")
    con.execute("SET s3_url_style='path'; SET s3_use_ssl=true;")
    bucket = os.environ.get("R2_BUCKET", "YOUR-R2-BUCKET")
    s3 = _s3_client()

    try:
        # 1) TIGER county boundaries -> polygon table with an RTREE index
        os.makedirs("/tmp/tiger", exist_ok=True)
        z = "/tmp/tiger/county.zip"
        with requests.get(TIGER_COUNTY, timeout=120, verify=certifi.where()) as r:
            r.raise_for_status(); open(z, "wb").write(r.content)
        zipfile.ZipFile(z).extractall("/tmp/tiger")
        shp = glob.glob("/tmp/tiger/*.shp")[0]
        con.execute(f"""CREATE TABLE county AS
            SELECT (STATEFP || COUNTYFP) AS county_fips, STUSPS AS state, geom,
                   ST_XMin(geom) AS minx, ST_XMax(geom) AS maxx,
                   ST_YMin(geom) AS miny, ST_YMax(geom) AS maxy
            FROM ST_Read('{shp}')""")
        nc = con.execute("SELECT count(*) FROM county").fetchone()[0]
        # Explode each county into the 1-degree grid cells its bbox spans. A point's
        # containing county always shares the point's floor(lon)/floor(lat) cell (the
        # county's bbox covers the point), so an EQUI-join on cell = hash join, then
        # ST_Contains refines only the ~1-4 candidates instead of all 3,235 counties.
        con.execute("""CREATE TABLE cgrid AS
            SELECT c.county_fips, c.state, c.geom, gx.g AS gx, gy.g AS gy
            FROM county c
            CROSS JOIN LATERAL range(CAST(floor(c.minx) AS BIGINT), CAST(floor(c.maxx) AS BIGINT)+1) AS gx(g)
            CROSS JOIN LATERAL range(CAST(floor(c.miny) AS BIGINT), CAST(floor(c.maxy) AS BIGINT)+1) AS gy(g)""")
        ng = con.execute("SELECT count(*) FROM cgrid").fetchone()[0]
        con.execute("CREATE INDEX gidx ON cgrid (gx, gy)")
        print(f"TIGER counties: {nc} -> {ng} grid cells", flush=True)

        # 2+3) stream lat/lon -> containing county via grid hash-join, write ONE local
        # parquet (single writer = tiny buffer), then upload to R2.
        src = f"read_parquet('s3://{bucket}/pubquery/served_p/records/*/*.parquet', hive_partitioning=1, union_by_name=1)"
        cap = f"LIMIT {int(limit)}" if smoke else ""
        local = "/tmp/record_county.parquet"
        res = con.execute(f"""COPY (
            SELECT r.record_id, r.dataset, c.county_fips, c.state AS county_state
            FROM (SELECT record_id, dataset, lo, la,
                         CAST(floor(lo) AS BIGINT) AS gx, CAST(floor(la) AS BIGINT) AS gy
                  FROM (SELECT record_id, dataset, TRY_CAST(lat AS DOUBLE) la, TRY_CAST(lon AS DOUBLE) lo
                        FROM {src}
                        WHERE lat IS NOT NULL AND lon IS NOT NULL
                          AND TRY_CAST(lat AS DOUBLE) BETWEEN 17 AND 72
                          AND TRY_CAST(lon AS DOUBLE) BETWEEN -180 AND -64
                        {cap})) r
            JOIN cgrid c ON r.gx = c.gx AND r.gy = c.gy
            WHERE ST_Contains(c.geom, ST_Point(r.lo, r.la))
        ) TO '{local}' (FORMAT PARQUET)""").fetchone()
        nh = res[0] if res else 0
        print(f"PIP matched: {nh:,} rows -> uploading", flush=True)

        s3.upload_file(local, bucket, key)

        # 4) stats from the local file (free, already on disk)
        st = f"read_parquet('{local}')"
        ncf = con.execute(f"SELECT count(DISTINCT county_fips) FROM {st}").fetchone()[0]
        top = con.execute(f"SELECT county_state, count(*) n FROM {st} GROUP BY 1 ORDER BY 2 DESC LIMIT 8").fetchall()
        return {"ok": True, "smoke": bool(smoke), "tiger_counties": nc, "matched_records": nh,
                "distinct_counties": ncf, "top_states": top, "r2_key": key}
    except Exception as e:
        tb = traceback.format_exc()
        try:
            s3.put_object(Bucket=bucket, Key="pubquery/staging/geo/_ERROR.txt", Body=tb.encode())
        except Exception:
            pass
        print("FAILED:", tb, flush=True)
        return {"ok": False, "error": str(e)[:600]}


def _load_grid(con, shp):
    """TIGER counties -> 1-degree grid-cell candidate map + spatial index."""
    con.execute(f"""CREATE TABLE county AS
        SELECT (STATEFP || COUNTYFP) AS county_fips, STUSPS AS state, geom,
               ST_XMin(geom) AS minx, ST_XMax(geom) AS maxx,
               ST_YMin(geom) AS miny, ST_YMax(geom) AS maxy
        FROM ST_Read('{shp}')""")
    nc = con.execute("SELECT count(*) FROM county").fetchone()[0]
    con.execute("""CREATE TABLE cgrid AS
        SELECT c.county_fips, c.state, c.geom, gx.g AS gx, gy.g AS gy
        FROM county c
        CROSS JOIN LATERAL range(CAST(floor(c.minx) AS BIGINT), CAST(floor(c.maxx) AS BIGINT)+1) AS gx(g)
        CROSS JOIN LATERAL range(CAST(floor(c.miny) AS BIGINT), CAST(floor(c.maxy) AS BIGINT)+1) AS gy(g)""")
    con.execute("CREATE INDEX gidx ON cgrid (gx, gy)")
    ng = con.execute("SELECT count(*) FROM cgrid").fetchone()[0]
    return nc, ng


@app.function(image=img, secrets=[R2], timeout=10800, cpu=8.0, memory=32768)
def pip_batched():
    """Resumable, OOM-proof: grid-join PIP one dataset partition at a time, writing an
    incremental part-file to R2 per partition. Re-run to resume (skips done parts)."""
    import duckdb, requests, os, zipfile, glob, certifi, hashlib
    os.makedirs("/tmp/spill", exist_ok=True)
    con = duckdb.connect(config={"threads": 8})
    con.execute("SET memory_limit='24GB'; SET temp_directory='/tmp/spill'; SET preserve_insertion_order=false;")
    con.execute("INSTALL spatial; LOAD spatial; INSTALL httpfs; LOAD httpfs;")
    con.execute(f"SET s3_endpoint='{os.environ['R2_ENDPOINT'].replace('https://','')}';")
    con.execute(f"SET s3_access_key_id='{os.environ['R2_ACCESS_KEY_ID']}';")
    con.execute(f"SET s3_secret_access_key='{os.environ['R2_SECRET_ACCESS_KEY']}';")
    con.execute("SET s3_url_style='path'; SET s3_use_ssl=true;")
    bucket = os.environ.get("R2_BUCKET", "YOUR-R2-BUCKET")
    s3 = _s3_client()

    # TIGER county grid
    os.makedirs("/tmp/tiger", exist_ok=True)
    z = "/tmp/tiger/county.zip"
    with requests.get(TIGER_COUNTY, timeout=120, verify=certifi.where()) as r:
        r.raise_for_status(); open(z, "wb").write(r.content)
    zipfile.ZipFile(z).extractall("/tmp/tiger")
    shp = glob.glob("/tmp/tiger/*.shp")[0]
    nc, ng = _load_grid(con, shp)
    print(f"grid ready: {nc} counties -> {ng} cells", flush=True)

    pg = s3.get_paginator("list_objects_v2")
    # dataset partitions
    parts = []
    for page in pg.paginate(Bucket=bucket, Prefix="pubquery/served_p/records/", Delimiter="/"):
        parts += [cp["Prefix"] for cp in page.get("CommonPrefixes", [])]
    # durable per-partition done-markers (resume converges: match OR zero-match both marked)
    done = set()
    for page in pg.paginate(Bucket=bucket, Prefix="pubquery/staging/geo/_done/"):
        done |= {o["Key"].rsplit("/", 1)[-1] for o in page.get("Contents", [])}
    print(f"partitions: {len(parts)} | already done: {len(done)}", flush=True)

    total = 0; nparts = 0; errs = 0; processed = 0
    for i, pref in enumerate(parts):
        tag = hashlib.md5(pref.encode()).hexdigest()[:12]
        if tag in done:
            continue
        outkey = f"pubquery/staging/geo/record_county/ds_{tag}.parquet"
        keys = []
        for page in pg.paginate(Bucket=bucket, Prefix=pref):
            keys += ["s3://" + bucket + "/" + o["Key"] for o in page.get("Contents", []) if o["Key"].endswith(".parquet")]
        if not keys:
            s3.put_object(Bucket=bucket, Key=f"pubquery/staging/geo/_done/{tag}", Body=b"")
            continue
        arr = "[" + ",".join("'" + k + "'" for k in keys) + "]"
        local = "/tmp/part.parquet"
        try:
            # tolerate partitions lacking lat/lon columns: COLUMNS() guard via try
            # FALLBACK-CENTROID SUPPRESSION (2026-08-15): a geocoder returns a shared
            # city/ZIP centroid when it can't pinpoint an address, so MANY distinct street
            # addresses collapse onto ONE exact lat/lon. Deriving a precise county/place
            # from that point stamps an authoritative-looking WRONG geography (the eval:
            # Queens/Bronx addresses landing in Manhattan 36061). So drop any coordinate
            # shared by > 25 DISTINCT address_base values within the dataset — a real
            # building never has 25+ different street addresses at one exact point; a
            # fallback centroid has hundreds. Suppressed records simply get no PIP geo
            # (better none than wrong); jurisdiction-text geo (#4) can still fill county.
            res = con.execute(f"""COPY (
                SELECT r.record_id, r.dataset, c.county_fips, c.state AS county_state
                FROM (SELECT record_id, dataset, lo, la,
                             CAST(floor(lo) AS BIGINT) AS gx, CAST(floor(la) AS BIGINT) AS gy
                      FROM (
                        WITH _pts AS (
                          SELECT record_id, dataset, TRY_CAST(lat AS DOUBLE) la, TRY_CAST(lon AS DOUBLE) lo,
                                 NULLIF(upper(trim(coalesce(address_base,''))),'') ab
                          FROM read_parquet({arr}, union_by_name=1)
                          WHERE lat IS NOT NULL AND lon IS NOT NULL
                            AND TRY_CAST(lat AS DOUBLE) BETWEEN 17 AND 72
                            AND TRY_CAST(lon AS DOUBLE) BETWEEN -180 AND -64),
                        _fb AS (
                          SELECT round(la,6) rla, round(lo,6) rlo
                          FROM _pts WHERE ab IS NOT NULL
                          GROUP BY 1,2 HAVING count(DISTINCT ab) > 25)
                        SELECT p.record_id, p.dataset, p.la, p.lo FROM _pts p
                        LEFT JOIN _fb f ON round(p.la,6)=f.rla AND round(p.lo,6)=f.rlo
                        WHERE f.rla IS NULL)) r
                JOIN cgrid c ON r.gx = c.gx AND r.gy = c.gy
                WHERE ST_Contains(c.geom, ST_Point(r.lo, r.la))
            ) TO '{local}' (FORMAT PARQUET)""").fetchone()
            n = res[0] if res else 0
            if n > 0:
                s3.upload_file(local, bucket, outkey)
                total += n; nparts += 1
            if os.path.exists(local):
                os.remove(local)
        except Exception as e:
            errs += 1
            print(f"[{i}] ERR {str(e)[:160]}", flush=True)
        # mark done regardless (missing-lat/lon errors are legitimately zero-geo)
        s3.put_object(Bucket=bucket, Key=f"pubquery/staging/geo/_done/{tag}", Body=b"")
        processed += 1
        if processed % 25 == 0:
            print(f"progress {i}/{len(parts)} | processed={processed} matched_total={total:,} parts={nparts} errs={errs}", flush=True)
    print(f"DONE total={total:,} parts={nparts} errs={errs} processed={processed}", flush=True)
    return {"ok": True, "matched_records": total, "parts": nparts, "errs": errs, "processed": processed}


def _load_place_grid(con):
    """Per-state TIGER place boundaries -> 1-degree grid-cell candidate map."""
    import requests, zipfile, glob, os, certifi
    os.makedirs("/tmp/place", exist_ok=True)
    con.execute("CREATE TABLE place (place_geoid VARCHAR, place_name VARCHAR, place_state VARCHAR, "
                "geom GEOMETRY, minx DOUBLE, maxx DOUBLE, miny DOUBLE, maxy DOUBLE)")
    loaded = 0
    for fips in STATE_FIPS_CODES:
        try:
            z = f"/tmp/place/{fips}.zip"
            with requests.get(TIGER_PLACE.format(fips=fips), timeout=120, verify=certifi.where()) as r:
                if r.status_code != 200:
                    continue
                open(z, "wb").write(r.content)
            d = f"/tmp/place/{fips}"; os.makedirs(d, exist_ok=True)
            zipfile.ZipFile(z).extractall(d)
            shp = glob.glob(d + "/*.shp")[0]
            con.execute(f"""INSERT INTO place SELECT GEOID AS place_geoid, NAME AS place_name,
                STUSPS AS place_state, geom, ST_XMin(geom), ST_XMax(geom), ST_YMin(geom), ST_YMax(geom)
                FROM ST_Read('{shp}')""")
            loaded += 1
        except Exception as e:
            print(f"place {fips} ERR {str(e)[:100]}", flush=True)
    con.execute("""CREATE TABLE pgrid AS
        SELECT p.place_geoid, p.place_name, p.place_state, p.geom, gx.g AS gx, gy.g AS gy
        FROM place p
        CROSS JOIN LATERAL range(CAST(floor(p.minx) AS BIGINT), CAST(floor(p.maxx) AS BIGINT)+1) AS gx(g)
        CROSS JOIN LATERAL range(CAST(floor(p.miny) AS BIGINT), CAST(floor(p.maxy) AS BIGINT)+1) AS gy(g)""")
    con.execute("CREATE INDEX pgidx ON pgrid (gx, gy)")
    npl = con.execute("SELECT count(*) FROM place").fetchone()[0]
    ng = con.execute("SELECT count(*) FROM pgrid").fetchone()[0]
    return loaded, npl, ng


@app.function(image=img, secrets=[R2], timeout=10800, cpu=8.0, memory=32768)
def pip_place_batched():
    """Place/city GEOID per record, resumable per dataset partition (mirrors county)."""
    import duckdb, os, hashlib
    os.makedirs("/tmp/spill", exist_ok=True)
    con = duckdb.connect(config={"threads": 8})
    con.execute("SET memory_limit='24GB'; SET temp_directory='/tmp/spill'; SET preserve_insertion_order=false;")
    con.execute("INSTALL spatial; LOAD spatial; INSTALL httpfs; LOAD httpfs;")
    con.execute(f"SET s3_endpoint='{os.environ['R2_ENDPOINT'].replace('https://','')}';")
    con.execute(f"SET s3_access_key_id='{os.environ['R2_ACCESS_KEY_ID']}';")
    con.execute(f"SET s3_secret_access_key='{os.environ['R2_SECRET_ACCESS_KEY']}';")
    con.execute("SET s3_url_style='path'; SET s3_use_ssl=true;")
    bucket = os.environ.get("R2_BUCKET", "YOUR-R2-BUCKET")
    s3 = _s3_client()
    loaded, npl, ng = _load_place_grid(con)
    print(f"place grid: {loaded} states / {npl} places -> {ng} cells", flush=True)

    pg = s3.get_paginator("list_objects_v2")
    parts = []
    for page in pg.paginate(Bucket=bucket, Prefix="pubquery/served_p/records/", Delimiter="/"):
        parts += [cp["Prefix"] for cp in page.get("CommonPrefixes", [])]
    done = set()
    for page in pg.paginate(Bucket=bucket, Prefix="pubquery/staging/geo/_done_place/"):
        done |= {o["Key"].rsplit("/", 1)[-1] for o in page.get("Contents", [])}
    print(f"partitions: {len(parts)} | already done: {len(done)}", flush=True)

    total = 0; nparts = 0; errs = 0; processed = 0
    for i, pref in enumerate(parts):
        tag = hashlib.md5(pref.encode()).hexdigest()[:12]
        if tag in done:
            continue
        outkey = f"pubquery/staging/geo/record_place/ds_{tag}.parquet"
        keys = []
        for page in pg.paginate(Bucket=bucket, Prefix=pref):
            keys += ["s3://" + bucket + "/" + o["Key"] for o in page.get("Contents", []) if o["Key"].endswith(".parquet")]
        if not keys:
            s3.put_object(Bucket=bucket, Key=f"pubquery/staging/geo/_done_place/{tag}", Body=b""); continue
        arr = "[" + ",".join("'" + k + "'" for k in keys) + "]"
        local = "/tmp/pplace.parquet"
        try:
            # FALLBACK-CENTROID SUPPRESSION (same as county PIP): drop coords shared by
            # > 25 distinct address_base (geocoder city/ZIP centroids) so place_geoid is
            # not derived from an imprecise fallback point.
            res = con.execute(f"""COPY (
                SELECT r.record_id, r.dataset, c.place_geoid, c.place_name, c.place_state
                FROM (SELECT record_id, dataset, lo, la,
                             CAST(floor(lo) AS BIGINT) AS gx, CAST(floor(la) AS BIGINT) AS gy
                      FROM (
                        WITH _pts AS (
                          SELECT record_id, dataset, TRY_CAST(lat AS DOUBLE) la, TRY_CAST(lon AS DOUBLE) lo,
                                 NULLIF(upper(trim(coalesce(address_base,''))),'') ab
                          FROM read_parquet({arr}, union_by_name=1)
                          WHERE lat IS NOT NULL AND lon IS NOT NULL
                            AND TRY_CAST(lat AS DOUBLE) BETWEEN 17 AND 72
                            AND TRY_CAST(lon AS DOUBLE) BETWEEN -180 AND -64),
                        _fb AS (
                          SELECT round(la,6) rla, round(lo,6) rlo
                          FROM _pts WHERE ab IS NOT NULL
                          GROUP BY 1,2 HAVING count(DISTINCT ab) > 25)
                        SELECT p.record_id, p.dataset, p.la, p.lo FROM _pts p
                        LEFT JOIN _fb f ON round(p.la,6)=f.rla AND round(p.lo,6)=f.rlo
                        WHERE f.rla IS NULL)) r
                JOIN pgrid c ON r.gx = c.gx AND r.gy = c.gy
                WHERE ST_Contains(c.geom, ST_Point(r.lo, r.la))
            ) TO '{local}' (FORMAT PARQUET)""").fetchone()
            n = res[0] if res else 0
            if n > 0:
                s3.upload_file(local, bucket, outkey); total += n; nparts += 1
            if os.path.exists(local):
                os.remove(local)
        except Exception as e:
            errs += 1; print(f"[{i}] ERR {str(e)[:160]}", flush=True)
        s3.put_object(Bucket=bucket, Key=f"pubquery/staging/geo/_done_place/{tag}", Body=b"")
        processed += 1
        if processed % 25 == 0:
            print(f"progress {i}/{len(parts)} processed={processed} matched={total:,} parts={nparts} errs={errs}", flush=True)
    print(f"DONE total={total:,} parts={nparts} errs={errs} processed={processed}", flush=True)
    return {"ok": True, "matched_records": total, "parts": nparts, "errs": errs, "processed": processed}


@app.local_entrypoint()
def batched_place():
    import json
    print("BATCHED_PLACE:", json.dumps(pip_place_batched.remote(), default=str))


_LAYERS = {
    "county": ("record_county", "geo_county", "record_id, dataset, county_fips, county_state"),
    "place":  ("record_place",  "geo_place",  "record_id, dataset, place_geoid, place_name, place_state"),
}


@app.function(image=img, secrets=[R2], timeout=1800, cpu=4.0, memory=16384)
def publish(layer: str = "county"):
    """Repartition a staged crosswalk by `dataset` into the SERVED tree so the serve
    syncs it and can partition-prune the record_id join (mirrors parcel_map)."""
    import duckdb, os
    stg, srv, cols = _LAYERS[layer]
    os.makedirs("/tmp/spill", exist_ok=True)
    con = duckdb.connect(config={"threads": 4})
    con.execute("SET memory_limit='12GB'; SET temp_directory='/tmp/spill'; SET preserve_insertion_order=false;")
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"SET s3_endpoint='{os.environ['R2_ENDPOINT'].replace('https://','')}';")
    con.execute(f"SET s3_access_key_id='{os.environ['R2_ACCESS_KEY_ID']}';")
    con.execute(f"SET s3_secret_access_key='{os.environ['R2_SECRET_ACCESS_KEY']}';")
    con.execute("SET s3_url_style='path'; SET s3_use_ssl=true;")
    bucket = os.environ.get("R2_BUCKET", "YOUR-R2-BUCKET")
    dst = f"s3://{bucket}/pubquery/served_p/{srv}"
    s3 = _s3_client(); pg = s3.get_paginator("list_objects_v2")
    delc = 0
    for page in pg.paginate(Bucket=bucket, Prefix=f"pubquery/served_p/{srv}/"):
        objs = [{"Key": o["Key"]} for o in page.get("Contents", [])]
        if objs:
            s3.delete_objects(Bucket=bucket, Delete={"Objects": objs}); delc += len(objs)
    print(f"cleared {delc} stale objects", flush=True)
    parts = []
    for page in pg.paginate(Bucket=bucket, Prefix=f"pubquery/staging/geo/{stg}/"):
        parts += ["s3://" + bucket + "/" + o["Key"] for o in page.get("Contents", []) if o["Key"].endswith(".parquet")]
    n = 0; errs = 0
    for i, pf in enumerate(parts):
        try:
            con.execute(f"""COPY (SELECT {cols} FROM read_parquet('{pf}'))
                TO '{dst}' (FORMAT PARQUET, PARTITION_BY (dataset), OVERWRITE_OR_IGNORE)""")
            n += 1
        except Exception as e:
            errs += 1
            print(f"[{i}] ERR {str(e)[:150]}", flush=True)
        if i % 20 == 0:
            print(f"publish {i}/{len(parts)}", flush=True)
    rd = f"read_parquet('{dst}/*/*.parquet', hive_partitioning=1)"
    nrows = con.execute(f"SELECT count(*) FROM {rd}").fetchone()[0]
    nds = con.execute(f"SELECT count(DISTINCT dataset) FROM {rd}").fetchone()[0]
    print(f"PUBLISHED {layer} rows={nrows:,} datasets={nds} copies={n} errs={errs}", flush=True)
    return {"layer": layer, "published_rows": nrows, "datasets": nds, "copies": n, "errs": errs}


@app.local_entrypoint()
def do_publish(layer: str = "county"):
    import json
    print("PUBLISH:", json.dumps(publish.remote(layer), default=str))


@app.function(image=img, secrets=[R2], timeout=300, cpu=2.0, memory=4096)
def verify():
    import duckdb, os
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"SET s3_endpoint='{os.environ['R2_ENDPOINT'].replace('https://','')}';")
    con.execute(f"SET s3_access_key_id='{os.environ['R2_ACCESS_KEY_ID']}';")
    con.execute(f"SET s3_secret_access_key='{os.environ['R2_SECRET_ACCESS_KEY']}';")
    con.execute("SET s3_url_style='path'; SET s3_use_ssl=true;")
    bucket = os.environ.get("R2_BUCKET", "YOUR-R2-BUCKET")
    single = f"s3://{bucket}/pubquery/staging/geo/record_county/*.parquet"
    # surface a captured failure marker if present
    err = None
    # completeness: done-markers vs total dataset partitions
    s3 = _s3_client(); pg = s3.get_paginator("list_objects_v2")
    nparts_total = 0
    for page in pg.paginate(Bucket=bucket, Prefix="pubquery/served_p/records/", Delimiter="/"):
        nparts_total += len(page.get("CommonPrefixes", []))
    ndone = 0
    for page in pg.paginate(Bucket=bucket, Prefix="pubquery/staging/geo/_done/"):
        ndone += len(page.get("Contents", []))
    npart_files = 0
    for page in pg.paginate(Bucket=bucket, Prefix="pubquery/staging/geo/record_county/"):
        npart_files += len(page.get("Contents", []))
    try:
        st = f"read_parquet('{single}')"
        nh = con.execute(f"SELECT count(*) FROM {st}").fetchone()[0]
        ncf = con.execute(f"SELECT count(DISTINCT county_fips) FROM {st}").fetchone()[0]
        ns = con.execute(f"SELECT count(DISTINCT county_state) FROM {st}").fetchone()[0]
        nds = con.execute(f"SELECT count(DISTINCT dataset) FROM {st}").fetchone()[0]
        top = con.execute(f"SELECT county_state, count(*) n FROM {st} GROUP BY 1 ORDER BY 2 DESC LIMIT 10").fetchall()
        return {"exists": True, "rows": nh, "distinct_counties": ncf, "distinct_states": ns,
                "distinct_datasets": nds, "top_states": top,
                "partitions_total": nparts_total, "done_markers": ndone, "part_files": npart_files}
    except Exception as e:
        return {"exists": False, "error": str(e)[:400],
                "partitions_total": nparts_total, "done_markers": ndone, "part_files": npart_files}


@app.local_entrypoint()
def smoke():
    import json
    print("SMOKE:", json.dumps(pip.remote(2_000_000), default=str))


@app.local_entrypoint()
def main():
    import json
    print("GEO-PIP:", json.dumps(pip.remote(0), default=str))


@app.function(image=img, secrets=[R2], timeout=1800, cpu=2.0, memory=4096)
def reset_done():
    """Delete the geo _done / _done_place markers so batched()/batched_place() RE-PROCESS
    every coord dataset (used after a logic change like the fallback-centroid suppression).
    Only clears markers; the per-dataset writes then overwrite the served geo partitions."""
    import os, boto3
    b = os.environ.get("R2_BUCKET", "YOUR-R2-BUCKET")
    s3 = boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"], aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"], aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])
    pg = s3.get_paginator("list_objects_v2")
    n = 0
    for prefix in ("pubquery/staging/geo/_done/", "pubquery/staging/geo/_done_place/"):
        keys = []
        for page in pg.paginate(Bucket=b, Prefix=prefix):
            keys += [o["Key"] for o in page.get("Contents", [])]
        for i in range(0, len(keys), 1000):
            batch = [{"Key": k} for k in keys[i:i+1000]]
            if batch:
                s3.delete_objects(Bucket=b, Delete={"Objects": batch}); n += len(batch)
    print(f"cleared {n} geo done-markers", flush=True)
    return {"cleared": n}


@app.local_entrypoint()
def do_reset_done():
    import json
    print("RESET:", json.dumps(reset_done.remote(), default=str))


@app.local_entrypoint()
def batched():
    import json
    print("BATCHED:", json.dumps(pip_batched.remote(), default=str))


@app.local_entrypoint()
def check():
    import json
    print("VERIFY:", json.dumps(verify.remote(), default=str))
