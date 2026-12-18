"""
#6 FULL-BASE parcel-polygon harvest — parallel over the ~586 usable ArcGIS parcel
layers (~88.5M parcels). I/O-bound, so Modal fans out one container per layer (cheap,
reliable, survives the laptop sleeping). Each layer: probe its parcel-id field + page
size, paginate polygons (geojson, EPSG:4326) -> parcel_id + WKT + centroid, write a
staging parquet (RESUMABLE — skip layers already staged). combine() derives state from
the centroid and writes served_p/parcel_geometry partitioned by state, sorted by parcel_id.

  MODAL_PROFILE=YOUR_MODAL_PROFILE modal run ingest/modal_parcel_harvest.py::run       # parallel harvest
  MODAL_PROFILE=YOUR_MODAL_PROFILE modal run ingest/modal_parcel_harvest.py::do_combine # publish
"""
import os
import modal, os, json

app = modal.App("pq-parcel-harvest")
HERE = os.path.dirname(os.path.abspath(__file__))
LIST = os.environ.get("PQ_WORK_DIR", "./work/harvest_gold.json")
img = (modal.Image.debian_slim(python_version="3.12").pip_install("duckdb==1.1.3", "boto3")
       .add_local_file(LIST, "/data/harvest_list.json", copy=True))
R2 = modal.Secret.from_name("r2-credentials")
STG = "pubquery/staging/parcel_harvest"

# rough US state bounding boxes (minlon, minlat, maxlon, maxlat) — for partitioning the
# geometry by state from its centroid. Border mis-assignment only affects which partition
# a parcel lands in (pruning), never correctness; parcels_near reads by lat/lon anyway.
STATE_BBOX = {
 "AL":(-88.5,30.1,-84.9,35.1),"AZ":(-114.9,31.3,-109.0,37.1),"AR":(-94.7,33.0,-89.6,36.6),
 "CA":(-124.5,32.5,-114.1,42.1),"CO":(-109.1,36.9,-102.0,41.1),"CT":(-73.8,40.9,-71.7,42.1),
 "DE":(-75.8,38.4,-75.0,39.9),"FL":(-87.7,24.4,-79.9,31.1),"GA":(-85.7,30.3,-80.8,35.1),
 "ID":(-117.3,41.9,-111.0,49.1),"IL":(-91.6,36.9,-87.0,42.6),"IN":(-88.1,37.7,-84.7,41.8),
 "IA":(-96.7,40.3,-90.1,43.6),"KS":(-102.1,36.9,-94.6,40.1),"KY":(-89.6,36.4,-81.9,39.2),
 "LA":(-94.1,28.9,-88.8,33.1),"ME":(-71.2,42.9,-66.9,47.5),"MD":(-79.5,37.8,-75.0,39.8),
 "MA":(-73.6,41.2,-69.9,42.9),"MI":(-90.5,41.6,-82.3,48.3),"MN":(-97.3,43.4,-89.4,49.5),
 "MS":(-91.7,30.1,-88.0,35.1),"MO":(-95.8,35.9,-89.0,40.7),"MT":(-116.1,44.3,-104.0,49.1),
 "NE":(-104.1,39.9,-95.2,43.1),"NV":(-120.1,35.0,-114.0,42.1),"NH":(-72.6,42.6,-70.6,45.4),
 "NJ":(-75.6,38.9,-73.9,41.4),"NM":(-109.1,31.3,-103.0,37.1),"NY":(-79.8,40.4,-71.8,45.1),
 "NC":(-84.4,33.8,-75.4,36.6),"ND":(-104.1,45.9,-96.5,49.1),"OH":(-84.9,38.3,-80.5,42.1),
 "OK":(-103.1,33.6,-94.4,37.1),"OR":(-124.6,41.9,-116.4,46.3),"PA":(-80.6,39.7,-74.6,42.3),
 "RI":(-71.9,41.1,-71.1,42.1),"SC":(-83.4,32.0,-78.5,35.3),"SD":(-104.1,42.4,-96.4,45.9),
 "TN":(-90.4,34.9,-81.6,36.7),"TX":(-106.7,25.8,-93.5,36.6),"UT":(-114.1,36.9,-109.0,42.1),
 "VT":(-73.5,42.7,-71.5,45.1),"VA":(-83.7,36.5,-75.2,39.5),"WA":(-124.9,45.5,-116.9,49.1),
 "WV":(-82.7,37.1,-77.7,40.7),"WI":(-92.9,42.4,-86.8,47.1),"WY":(-111.1,40.9,-104.0,45.1),
}


def _state_of(lat, lon):
    if lat is None or lon is None:
        return "XX"
    for st, (mnx, mny, mxx, mxy) in STATE_BBOX.items():
        if mnx <= lon <= mxx and mny <= lat <= mxy:
            return st
    return "XX"


def _to_wkt(geom):
    t = geom.get("type"); c = geom.get("coordinates")
    if not c:
        return None, None, None
    def ring(r):
        return "(" + ",".join(f"{p[0]} {p[1]}" for p in r if len(p) >= 2) + ")"
    pts = []
    if t == "Polygon":
        wkt = "POLYGON (" + ",".join(ring(r) for r in c) + ")"; pts = c[0] if c else []
    elif t == "MultiPolygon":
        wkt = "MULTIPOLYGON (" + ",".join("(" + ",".join(ring(r) for r in poly) + ")" for poly in c) + ")"
        for poly in c:
            if poly:
                pts += poly[0]
    else:
        return None, None, None
    if not pts:
        return wkt, None, None
    return wkt, sum(p[1] for p in pts) / len(pts), sum(p[0] for p in pts) / len(pts)


@app.function(image=img, secrets=[R2], timeout=9000, cpu=1.0, memory=4096, retries=1,
              max_containers=40)
def harvest_layer(layer):
    """One ArcGIS parcel layer -> staging parquet (parcel_id, geometry_wkt, lat, lon,
    src_url). Resumable: skip if already staged. Error-tolerant (returns a status)."""
    import urllib.request, urllib.parse, hashlib, boto3, duckdb, os, time, ssl
    # many gov ArcGIS servers present cert chains the container can't verify; these are
    # public read-only geo endpoints, so harvest with an unverified context.
    _ctx = ssl._create_unverified_context()
    url = layer["url"]
    tag = hashlib.md5(url.encode()).hexdigest()[:16]
    b = os.environ.get("R2_BUCKET", "YOUR-R2-BUCKET")
    s3 = boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"], aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"], aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])
    key = f"{STG}/{tag}.parquet"
    try:
        s3.head_object(Bucket=b, Key=key)
        return {"url": url, "status": "skip"}
    except Exception:
        pass

    def get(u, timeout=60, tries=3):
        for i in range(tries):
            try:
                with urllib.request.urlopen(u, timeout=timeout, context=_ctx) as r:
                    return json.loads(r.read())
            except Exception:
                if i == tries - 1:
                    raise
                time.sleep(2 * (i + 1))

    try:
        meta = get(url + "?f=json", timeout=40)
    except Exception as e:
        return {"url": url, "status": "meta_fail", "err": str(e)[:80]}
    if meta.get("geometryType") != "esriGeometryPolygon":
        return {"url": url, "status": "not_polygon"}
    fields = [f["name"] for f in meta.get("fields", [])]
    import re
    pid_field = next((f for f in fields if re.search(r"(?i)^(parcel_?id|apn|pin|ppn|gpin|parid|tms|prop_?id|parcelpin|parcel_?num|ain)$", f)), None) \
        or next((f for f in fields if re.search(r"(?i)parcel|apn|\bpin\b", f)), None)
    if not pid_field:
        return {"url": url, "status": "no_pid_field", "fields": fields[:12]}
    page = max(500, min(int(meta.get("maxRecordCount") or 1000), 2000))
    rows = []; offset = 0
    while True:
        q = url + "/query?" + urllib.parse.urlencode({
            "where": "1=1", "outFields": pid_field, "returnGeometry": "true",
            "outSR": "4326", "f": "geojson", "resultOffset": offset, "resultRecordCount": page})
        try:
            d = get(q, timeout=90)
        except Exception:
            break
        feats = d.get("features", [])
        if not feats:
            break
        for f in feats:
            g = f.get("geometry") or {}
            pid = (f.get("properties") or {}).get(pid_field)
            if pid is None:
                continue
            wkt, la, lo = _to_wkt(g)
            if wkt:
                rows.append((str(pid), wkt, la, lo, url))
        offset += len(feats)
        if not d.get("exceededTransferLimit") and len(feats) < page:
            break
        if offset > 12_000_000:   # safety bound per layer
            break
    if not rows:
        return {"url": url, "status": "no_rows"}
    local = f"/tmp/{tag}.parquet"
    con = duckdb.connect()
    con.execute("CREATE TABLE g(parcel_id VARCHAR, geometry_wkt VARCHAR, lat DOUBLE, lon DOUBLE, src_url VARCHAR)")
    con.executemany("INSERT INTO g VALUES (?,?,?,?,?)", rows)
    con.execute(f"COPY g TO '{local}' (FORMAT PARQUET)")
    s3.upload_file(local, b, key)
    return {"url": url, "status": "ok", "parcels": len(rows), "pid_field": pid_field}


@app.function(image=img, secrets=[R2], timeout=7200, cpu=1.0, memory=4096, retries=1, max_containers=16)
def harvest_shard(job):
    """One OFFSET RANGE of a mega-layer (e.g. FL statewide 10.4M) -> staging parquet.
    Splitting a giant layer into ~1M-row shards keeps each container under the timeout.
    job = {url, pid_field, start, end, tag}. Resumable (skip if staged)."""
    import urllib.request, urllib.parse, hashlib, boto3, duckdb, os, time, ssl, json as _j
    _ctx = ssl._create_unverified_context()
    url, pid_field, start, end, tag = job["url"], job["pid_field"], job["start"], job["end"], job["tag"]
    b = os.environ.get("R2_BUCKET", "YOUR-R2-BUCKET")
    s3 = boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"], aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"], aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])
    key = f"{STG}/{tag}.parquet"
    try:
        s3.head_object(Bucket=b, Key=key); return {"tag": tag, "status": "skip"}
    except Exception:
        pass

    def get(u, timeout=90, tries=3):
        for i in range(tries):
            try:
                with urllib.request.urlopen(u, timeout=timeout, context=_ctx) as r:
                    return _j.loads(r.read())
            except Exception:
                if i == tries - 1:
                    raise
                time.sleep(2 * (i + 1))

    page = 1000
    rows = []; offset = start
    while offset < end:
        q = url + "/query?" + urllib.parse.urlencode({
            "where": "1=1", "outFields": pid_field, "returnGeometry": "true",
            "outSR": "4326", "f": "geojson", "resultOffset": offset, "resultRecordCount": page})
        try:
            d = get(q)
        except Exception:
            break
        feats = d.get("features", [])
        if not feats:
            break
        for f in feats:
            pid = (f.get("properties") or {}).get(pid_field)
            if pid is None:
                continue
            wkt, la, lo = _to_wkt(f.get("geometry") or {})
            if wkt:
                rows.append((str(pid), wkt, la, lo, url))
        offset += len(feats)
        if not d.get("exceededTransferLimit") and len(feats) < page:
            break
    if not rows:
        return {"tag": tag, "status": "no_rows", "range": [start, end]}
    local = f"/tmp/{tag}.parquet"
    con = duckdb.connect()
    con.execute("CREATE TABLE g(parcel_id VARCHAR, geometry_wkt VARCHAR, lat DOUBLE, lon DOUBLE, src_url VARCHAR)")
    con.executemany("INSERT INTO g VALUES (?,?,?,?,?)", rows)
    con.execute(f"COPY g TO '{local}' (FORMAT PARQUET)")
    s3.upload_file(local, b, key)
    return {"tag": tag, "status": "ok", "parcels": len(rows)}


@app.function(image=img, secrets=[R2], timeout=14400, cpu=1.0, memory=8192, retries=1,
              max_containers=24)
def harvest_keyset(layer):
    """Harvest a big layer via OBJECTID KEYSET paging (where OBJECTID > last, ordered) —
    O(1) per page, so it doesn't hit the deep-resultOffset crawl that timed out the
    statewide giants (FL/NJ/MN). Same staging tag as harvest_layer so combine dedups.
    Resumable: skip if already staged."""
    import urllib.request, urllib.parse, hashlib, boto3, duckdb, os, time, ssl, re
    _ctx = ssl._create_unverified_context()
    url = layer["url"]
    tag = hashlib.md5(url.encode()).hexdigest()[:16]
    b = os.environ.get("R2_BUCKET", "YOUR-R2-BUCKET")
    s3 = boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"], aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"], aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])
    key = f"{STG}/{tag}.parquet"
    try:
        s3.head_object(Bucket=b, Key=key); return {"url": url, "status": "skip"}
    except Exception:
        pass

    def get(u, timeout=120, tries=4):
        for i in range(tries):
            try:
                with urllib.request.urlopen(u, timeout=timeout, context=_ctx) as r:
                    return json.loads(r.read())
            except Exception:
                if i == tries - 1:
                    raise
                time.sleep(2 * (i + 1))

    try:
        meta = get(url + "?f=json", timeout=40)
    except Exception as e:
        return {"url": url, "status": "meta_fail", "err": str(e)[:80]}
    if meta.get("geometryType") != "esriGeometryPolygon":
        return {"url": url, "status": "not_polygon"}
    oid_field = meta.get("objectIdFieldName") or "OBJECTID"
    fields = [f["name"] for f in meta.get("fields", [])]
    pid_field = next((f for f in fields if re.search(r"(?i)^(parcel_?id|apn|pin|ppn|gpin|parid|tms|prop_?id|parcelpin|parcel_?num|ain|parcelno)$", f)), None) \
        or next((f for f in fields if re.search(r"(?i)parcel|apn|\bpin\b", f)), None)
    if not pid_field:
        return {"url": url, "status": "no_pid_field"}
    page = max(500, min(int(meta.get("maxRecordCount") or 1000), 2000))
    rows = []; last = -1
    while True:
        q = url + "/query?" + urllib.parse.urlencode({
            "where": f"{oid_field} > {last}", "outFields": f"{oid_field},{pid_field}",
            "orderByFields": oid_field, "returnGeometry": "true", "outSR": "4326",
            "f": "geojson", "resultRecordCount": page})
        try:
            d = get(q)
        except Exception:
            break
        feats = d.get("features", [])
        if not feats:
            break
        maxoid = last
        for f in feats:
            props = f.get("properties") or {}
            oid = props.get(oid_field)
            if oid is not None and oid > maxoid:
                maxoid = oid
            pid = props.get(pid_field)
            wkt, la, lo = _to_wkt(f.get("geometry") or {})
            if pid is not None and wkt:
                rows.append((str(pid), wkt, la, lo, url))
        if maxoid <= last:      # no forward progress -> stop (avoids infinite loop)
            break
        last = maxoid
        if len(feats) < page and not d.get("exceededTransferLimit"):
            break
    if not rows:
        return {"url": url, "status": "no_rows"}
    local = f"/tmp/{tag}.parquet"
    con = duckdb.connect()
    con.execute("CREATE TABLE g(parcel_id VARCHAR, geometry_wkt VARCHAR, lat DOUBLE, lon DOUBLE, src_url VARCHAR)")
    con.executemany("INSERT INTO g VALUES (?,?,?,?,?)", rows)
    con.execute(f"COPY g TO '{local}' (FORMAT PARQUET)")
    s3.upload_file(local, b, key)
    return {"url": url, "status": "ok", "parcels": len(rows), "oid_field": oid_field}


@app.function(image=img, secrets=[R2], timeout=10800, cpu=1.0, memory=8192, retries=1,
              max_containers=16)
def harvest_keyset_range(job):
    """One OBJECTID RANGE of a giant layer via keyset paging (WHERE oid > last AND oid <=
    hi). Shards a statewide giant (FL 10.4M) across containers so it finishes in minutes.
    job = {url, pid_field, oid_field, lo, hi, tag}."""
    import urllib.request, urllib.parse, boto3, duckdb, os, time, ssl
    _ctx = ssl._create_unverified_context()
    url, pidf, oidf, lo, hi, tag = job["url"], job["pid_field"], job["oid_field"], job["lo"], job["hi"], job["tag"]
    b = os.environ.get("R2_BUCKET", "YOUR-R2-BUCKET")
    s3 = boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"], aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"], aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])
    key = f"{STG}/{tag}.parquet"
    try:
        s3.head_object(Bucket=b, Key=key); return {"tag": tag, "status": "skip"}
    except Exception:
        pass

    def get(u, timeout=120, tries=4):
        for i in range(tries):
            try:
                with urllib.request.urlopen(u, timeout=timeout, context=_ctx) as r:
                    return json.loads(r.read())
            except Exception:
                if i == tries - 1:
                    raise
                time.sleep(2 * (i + 1))

    rows = []; last = lo - 1
    while last < hi:
        q = url + "/query?" + urllib.parse.urlencode({
            "where": f"{oidf} > {last} AND {oidf} <= {hi}", "outFields": f"{oidf},{pidf}",
            "orderByFields": oidf, "returnGeometry": "true", "outSR": "4326",
            "f": "geojson", "resultRecordCount": 1000})
        try:
            d = get(q)
        except Exception:
            break
        feats = d.get("features", [])
        if not feats:
            break
        maxoid = last
        for f in feats:
            props = f.get("properties") or {}
            oid = props.get(oidf)
            if oid is not None and oid > maxoid:
                maxoid = oid
            pid = props.get(pidf)
            wkt, la, lo2 = _to_wkt(f.get("geometry") or {})
            if pid is not None and wkt:
                rows.append((str(pid), wkt, la, lo2, url))
        if maxoid <= last:
            break
        last = maxoid
    if not rows:
        return {"tag": tag, "status": "no_rows"}
    local = f"/tmp/{tag}.parquet"
    con = duckdb.connect()
    con.execute("CREATE TABLE g(parcel_id VARCHAR, geometry_wkt VARCHAR, lat DOUBLE, lon DOUBLE, src_url VARCHAR)")
    con.executemany("INSERT INTO g VALUES (?,?,?,?,?)", rows)
    con.execute(f"COPY g TO '{local}' (FORMAT PARQUET)")
    s3.upload_file(local, b, key)
    return {"tag": tag, "status": "ok", "parcels": len(rows)}


@app.function(image=img, secrets=[R2], timeout=14400, cpu=8.0, memory=196608)
def combine():
    """Combine all staged layers -> served_p/parcel_geometry partitioned by state (from
    centroid), sorted by parcel_id. Dedup per (state, parcel_id)."""
    import duckdb, os
    con = duckdb.connect(config={"threads": 8})
    con.execute("SET memory_limit='170GB'; SET preserve_insertion_order=false; SET temp_directory='/tmp';")
    con.execute("SET max_temp_directory_size='400GiB';")
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"SET s3_endpoint='{os.environ['R2_ENDPOINT'].replace('https://','')}';")
    con.execute(f"SET s3_access_key_id='{os.environ['R2_ACCESS_KEY_ID']}';")
    con.execute(f"SET s3_secret_access_key='{os.environ['R2_SECRET_ACCESS_KEY']}';")
    con.execute("SET s3_url_style='path'; SET s3_use_ssl=true;")
    b = os.environ.get("R2_BUCKET", "YOUR-R2-BUCKET")
    # register the state-from-centroid function
    rng = ",".join(f"('{s}',{v[0]},{v[1]},{v[2]},{v[3]})" for s, v in STATE_BBOX.items())
    con.execute(f"CREATE TABLE sb(st VARCHAR, mnx DOUBLE, mny DOUBLE, mxx DOUBLE, mxy DOUBLE); INSERT INTO sb VALUES {rng};")
    src = f"read_parquet('s3://{b}/{STG}/*.parquet')"
    # DEDUP KEY FIX: many source layers carry a JUNK parcel-id ('0', ' ', '--', 'No', 'Yes',
    # '', '0001'...). Deduping on (state, parcel_id) collapsed millions of DISTINCT real
    # polygons that shared a junk id down to one-per-state. Null the junk id and fall back to
    # the geometry itself, so distinct polygons are never merged; a real parcel_id still wins
    # (keeps stacked/condo APNs on a shared footprint distinct). Loses nothing.
    con.execute(f"""CREATE TABLE pg AS
        WITH c AS (
          SELECT coalesce(sb.st,'XX') AS state,
                 CASE WHEN g.parcel_id IS NULL OR length(trim(g.parcel_id)) < 4
                        OR upper(trim(g.parcel_id)) IN ('--','NO','YES','NULL','NONE','N/A','UNKNOWN','0000','0001')
                        OR regexp_full_match(trim(g.parcel_id), '[0 ]+')
                      THEN NULL ELSE trim(g.parcel_id) END AS pid,
                 g.geometry_wkt, g.lat, g.lon, g.src_url
          FROM {src} g
          LEFT JOIN sb ON g.lon BETWEEN sb.mnx AND sb.mxx AND g.lat BETWEEN sb.mny AND sb.mxy
          WHERE g.geometry_wkt IS NOT NULL)
        SELECT state, pid AS parcel_id, geometry_wkt, lat, lon
        FROM c
        QUALIFY row_number() OVER (PARTITION BY state, coalesce(pid, md5(geometry_wkt))
                ORDER BY (pid IS NOT NULL) DESC, src_url) = 1""")
    n = con.execute("SELECT count(*) FROM pg").fetchone()[0]
    byst = con.execute("SELECT state, count(*) FROM pg GROUP BY 1 ORDER BY 2 DESC LIMIT 12").fetchall()
    con.execute(f"""COPY (SELECT * FROM pg ORDER BY state, parcel_id)
        TO 's3://{b}/pubquery/served_p/parcel_geometry'
        (FORMAT PARQUET, PARTITION_BY (state), OVERWRITE_OR_IGNORE, COMPRESSION ZSTD, ROW_GROUP_SIZE 50000)""")
    out = {"parcels": n, "top_states": byst}
    print(f"PARCEL_GEOMETRY_FULL {out}", flush=True)
    return out


@app.local_entrypoint()
def run():
    layers = json.load(open("/data/harvest_list.json")) if os.path.exists("/data/harvest_list.json") else json.load(open(LIST))
    print(f"harvesting {len(layers)} layers (parallel)...", flush=True)
    res = list(harvest_layer.map(layers, order_outputs=False, return_exceptions=True))
    from collections import Counter
    st = Counter(r.get("status", "exc") if isinstance(r, dict) else "exc" for r in res)
    tot = sum(r.get("parcels", 0) for r in res if isinstance(r, dict))
    print("HARVEST DONE:", json.dumps({"layers": len(layers), "status": dict(st), "parcels": tot}, default=str))


@app.local_entrypoint()
def test(n: int = 6):
    layers = json.load(open(LIST))
    sample = layers[:n]
    res = list(harvest_layer.map(sample, order_outputs=False, return_exceptions=True))
    for r in res:
        print(" ", json.dumps(r, default=str)[:160])


@app.local_entrypoint()
def run_big():
    # FL statewide cadastral (10.37M) sharded into ~1M ranges (each < the timeout).
    FL = "https://ca.dep.state.fl.us/arcgis/rest/services/Map_Direct/Boundaries/MapServer/16"
    jobs = [{"url": FL, "pid_field": "PARCELNO", "start": i * 1_000_000,
             "end": (i + 1) * 1_000_000, "tag": f"fl_cad_{i:02d}"} for i in range(11)]
    res = list(harvest_shard.map(jobs, order_outputs=False, return_exceptions=True))
    from collections import Counter
    st = Counter(r.get("status", "exc") if isinstance(r, dict) else "exc" for r in res)
    tot = sum(r.get("parcels", 0) for r in res if isinstance(r, dict))
    print("SHARD DONE:", json.dumps({"shards": len(jobs), "status": dict(st), "parcels": tot}, default=str))


@app.local_entrypoint()
def run_giants():
    # every >1M layer (prone to the deep-offset timeout) + FL statewide, via keyset paging.
    layers = json.load(open(LIST))
    giants = [e for e in layers if (e.get("rows") or 0) > 1_000_000]
    giants.append({"url": "https://ca.dep.state.fl.us/arcgis/rest/services/Map_Direct/Boundaries/MapServer/16"})
    print(f"keyset-harvesting {len(giants)} giant layers...", flush=True)
    res = list(harvest_keyset.map(giants, order_outputs=False, return_exceptions=True))
    from collections import Counter
    st = Counter(r.get("status", "exc") if isinstance(r, dict) else "exc" for r in res)
    tot = sum(r.get("parcels", 0) for r in res if isinstance(r, dict))
    print("GIANTS DONE:", json.dumps({"layers": len(giants), "status": dict(st), "parcels": tot}, default=str))


@app.local_entrypoint()
def run_fl():
    # FL statewide (10,368,870 parcels, OBJECTID 1..10368870) sharded 12 ways, keyset
    # within each range -> parallel, finishes in minutes instead of hours in one box.
    FL = "https://ca.dep.state.fl.us/arcgis/rest/services/Map_Direct/Boundaries/MapServer/16"
    MAX = 10_368_870; N = 12; step = MAX // N + 1
    jobs = [{"url": FL, "pid_field": "PARCELNO", "oid_field": "OBJECTID",
             "lo": i * step + 1, "hi": min((i + 1) * step, MAX), "tag": f"fl_ks_{i:02d}"}
            for i in range(N)]
    res = list(harvest_keyset_range.map(jobs, order_outputs=False, return_exceptions=True))
    from collections import Counter
    st = Counter(r.get("status", "exc") if isinstance(r, dict) else "exc" for r in res)
    tot = sum(r.get("parcels", 0) for r in res if isinstance(r, dict))
    print("FL DONE:", json.dumps({"shards": N, "status": dict(st), "parcels": tot}, default=str))


@app.local_entrypoint()
def run_gold():
    """GOLD-list geometry harvest (#6 net-new). Routes the 12 giants (>1M rows, prone to
    the deep-offset timeout) to keyset paging and the rest to offset paging, in ONE
    resumable run. Staging-only (no serve impact); combine() publishes later."""
    layers = json.load(open("/data/harvest_list.json")) if os.path.exists("/data/harvest_list.json") else json.load(open(LIST))

    def _rows(e):
        try:
            return int(e.get("rows") or 0)
        except (TypeError, ValueError):
            return 0
    giants = [e for e in layers if _rows(e) > 1_000_000]
    rest = [e for e in layers if _rows(e) <= 1_000_000]
    print(f"GOLD harvest: {len(layers)} layers -> {len(rest)} offset + {len(giants)} keyset(giants)", flush=True)
    from collections import Counter
    # giants via keyset (concurrent with the rest starting after)
    gres = list(harvest_keyset.map(giants, order_outputs=False, return_exceptions=True))
    ores = list(harvest_layer.map(rest, order_outputs=False, return_exceptions=True))
    res = list(gres) + list(ores)
    st = Counter(r.get("status", "exc") if isinstance(r, dict) else "exc" for r in res)
    tot = sum(r.get("parcels", 0) for r in res if isinstance(r, dict))
    fails = [r for r in res if isinstance(r, dict) and r.get("status") not in ("ok", "skip")]
    print("GOLD DONE:", json.dumps({"layers": len(layers), "status": dict(st),
          "parcels": tot, "fail_sample": fails[:8]}, default=str))


@app.function(image=img, secrets=[R2], timeout=3600, cpu=4.0, memory=8192)
def backup_geom(label: str):
    """Rollback floor: server-side COPY of the current served parcel_geometry to a
    timestamped backup prefix BEFORE combine overwrites it. Returns counts so the caller
    can confirm the floor exists."""
    import boto3, os
    b = os.environ.get("R2_BUCKET", "YOUR-R2-BUCKET")
    s3 = boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"],
                      aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
                      aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])
    src = "pubquery/served_p/parcel_geometry/"
    dst = f"pubquery/served_p/_backup/parcel_geometry_{label}/"
    tok = None; n = 0; mb = 0.0
    while True:
        kw = {"Bucket": b, "Prefix": src}
        if tok:
            kw["ContinuationToken"] = tok
        r = s3.list_objects_v2(**kw)
        for o in r.get("Contents", []):
            key = o["Key"]
            newkey = dst + key[len(src):]
            s3.copy_object(Bucket=b, CopySource={"Bucket": b, "Key": key}, Key=newkey)
            n += 1; mb += o["Size"] / 1e6
        if r.get("IsTruncated"):
            tok = r["NextContinuationToken"]
        else:
            break
    out = {"backed_up_files": n, "mb": round(mb), "backup_prefix": dst}
    print(f"BACKUP {out}", flush=True)
    return out


@app.local_entrypoint()
def do_backup(label: str = "pre_gold"):
    print("BACKUP:", json.dumps(backup_geom.remote(label), default=str))


@app.local_entrypoint()
def do_combine():
    print("COMBINE:", json.dumps(combine.remote(), default=str))
