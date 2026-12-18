"""
GEOMETRY TIER for the place spine, ON MODAL. Adds the geocode->nearest-parcel-centroid
recovery the spike proved (80%->97% at 50m) for the address-string MISSES. Three steps,
precision-first, appended to the existing key/address tiers:
  1. CENTROIDS: give spine parcels a lat/long. Cook (IL) from the Assessor Parcel
     Universe (nj4t-kc8j: pin->lat/lon) — the exact source the spike used; other states
     re-pulled from the lake's own ArcGIS endpoints (state-configs.json). On the volume.
  2. GEOCODE MISSES: batch-geocode the (place-record) address-string misses via the FREE
     US Census Batch Geocoder (no key, 10k/batch). Cached on the volume, re-runnable.
  3. NEAREST-CENTROID JOIN: geocoded point -> nearest parcel centroid, grid-binned;
     HIGH <=50m, MEDIUM <=100m, NO attach beyond (never false-attach).

Compliance: parcels/centroids/owner = public property records; Census = public. No
person-level resolution. Lake READ-ONLY (cache written to the pq volume, not YOUR-R2-BUCKET).

Run: modal run ingest/modal_geocode.py::centroids_cook
     modal run ingest/modal_geocode.py::geocode_join --state IL
"""
import modal
app = modal.App("pq-geocode")
img = modal.Image.debian_slim().pip_install("duckdb==1.1.3")
fed = modal.Volume.from_name("pq-federal-bulk")   # records.parquet + parcel_map_v2 + our cache
UA = {"User-Agent": "public-query research"}

# ---------------- 1) CENTROIDS ----------------
@app.function(image=img, volumes={"/fed": fed}, timeout=3600, cpu=4.0, memory=16384)
def centroids_cook():
    """Cook County (IL) parcel centroids: pin -> lat/lon from Assessor Parcel Universe."""
    import duckdb, json, urllib.request, urllib.parse, os
    rows = []; off = 0; page = 50000
    while True:
        p = {"$select": "pin,lat,lon,year", "$where": "lat IS NOT NULL AND year='2025.0'",
             "$limit": page, "$offset": off, "$order": ":id"}
        u = "https://datacatalog.cookcountyil.gov/resource/nj4t-kc8j.json?" + urllib.parse.urlencode(p)
        d = None
        for _ in range(5):
            try:
                with urllib.request.urlopen(urllib.request.Request(u, headers=UA), timeout=120) as r:
                    d = json.load(r); break
            except Exception: import time; time.sleep(3)
        if not d: break
        rows += d
        if len(d) < page: break
        off += len(d)
        if len(rows) % 200000 == 0: print(f"  ...{len(rows):,}", flush=True)
    os.makedirs("/fed/pq_spine", exist_ok=True)
    jl = "/fed/pq_spine/_cook_centroids.jsonl"
    with open(jl, "w") as f:
        for r in rows: f.write(json.dumps(r) + "\n")
    con = duckdb.connect()
    con.execute(f"""COPY (
      SELECT parcel_id, lat, lon FROM (
        SELECT json_extract_string(line,'$.pin') parcel_id,
               TRY_CAST(json_extract_string(line,'$.lat') AS DOUBLE) lat,
               TRY_CAST(json_extract_string(line,'$.lon') AS DOUBLE) lon
        FROM read_csv('{jl}', delim=chr(31), header=false, quote='', columns={{'line':'VARCHAR'}})
        WHERE TRY_CAST(json_extract_string(line,'$.lat') AS DOUBLE) IS NOT NULL)
      QUALIFY row_number() OVER (PARTITION BY parcel_id ORDER BY 1)=1
    ) TO '/fed/pq_spine/centroids_IL.parquet' (FORMAT PARQUET)""")
    os.remove(jl); fed.commit()
    n = con.execute("SELECT count(*) FROM read_parquet('/fed/pq_spine/centroids_IL.parquet')").fetchone()[0]
    print(f"wrote centroids_IL.parquet: {n:,} Cook parcel centroids", flush=True)
    return {"state": "IL", "centroids": n}

# ---------------- 1b) CENTROIDS FROM THE LAKE'S OWN ARCGIS SOURCES ----------------
# Per-state re-pull of parcel centroids from the SAME endpoints the lake was built from
# (state-configs.json / the lake-build scripts), WITH geometry this time (the lake dropped
# it). Only parcels NEAR that state's geocoded place-record misses are pulled (envelope-
# around-misses), so this is bounded (thousands of misses -> a handful of city cells), not
# a full statewide download. parcel_id carries the SAME id the lake ingested, so centroids
# link back to parcel_index_v2. Lake untouched; centroids cached on the pq volume.
SRC = {
  # NY: state's OWN centroid-POINTS layer (geometry already a point). PRINT_KEY = lake APN
  # upstate/suburban; NYC boroughs leave PRINT_KEY null and carry the id in SBL -> coalesce.
  "NY": {"layer": "https://gisservices.its.ny.gov/arcgis/rest/services/NYS_Tax_Parcel_Centroid_Points/FeatureServer/0",
         "idf": "PRINT_KEY,SBL", "mode": "point", "spatial": True},
  # CO: statewide public parcels polygons — returnCentroid supported; parcel_id = lake APN.
  "CO": {"layer": "https://gis.colorado.gov/public/rest/services/Address_and_Parcel/Colorado_Public_Parcels/FeatureServer/0",
         "idf": "parcel_id", "mode": "centroid", "spatial": True},
  # CA: lake covers 4 CA counties; centroid sources wired for the two that carry misses —
  # LA (AIN) + San Diego (APN). Both polygon layers (no returnCentroid) -> centroid from ring.
  # Alameda/Contra Costa misses are negligible (~58) and left as honest ceiling. `bbox` limits
  # the cells queried to LA+SD envelopes — the other ~2,650 CA misses are in counties the lake
  # doesn't hold (Marin/Solano...), so querying their cells is wasted (empty) work.
  # CA: the CA STATEWIDE Parcels Public View covers ALL counties (Marin/Riverside/Orange/... where
  # the misses actually are) in one source — PARCEL_APN + SITE_ADDR + COUNTYNAME + returnCentroid.
  # Replaces the LA+SD county-only sources. bbox = all of CA so every miss point is queried.
  "CA": {"spatial": True, "bbox": [(-124.55, 32.45, -114.05, 42.05)],
     "sublayers": [
     {"layer": "https://bz1uwWPKUInZBK94.svcs5.arcgis.com/bz1uwWPKUInZBK94/arcgis/rest/services/CA_Statewide_Parcels_Public_view/FeatureServer/0",
      "idf": "PARCEL_APN", "mode": "centroid"}]},
  # CT: statewide CAMA polygons — NO spatial-query support -> pull by Town_Name; returnCentroid ok. Parcel_ID = lake pid.
  "CT": {"layer": "https://services3.arcgis.com/3FL1kr7L4LvwA2Kb/arcgis/rest/services/Connecticut_CAMA_and_Parcel_Layer_2024/FeatureServer/0",
         "idf": "Parcel_ID", "mode": "centroid", "spatial": False, "townField": "Town_Name"},
  # NJ: official NJOGIS statewide parcels (Cadastral MapServer). PAMS_PIN; MapServer has no
  # returnCentroid -> mode geometry (ring centroid), envelope-around-misses works.
  "NJ": {"spatial": True, "bbox": [(-75.60, 38.90, -73.88, 41.36)],
     "sublayers": [{"layer": "https://maps.nj.gov/arcgis/rest/services/Framework/Cadastral/MapServer/0",
                    "idf": "PAMS_PIN", "mode": "geometry"}]},
  # TX: StratMap statewide parcels. Prop_ID; returnCentroid ok (but rejects geometryPrecision).
  "TX": {"spatial": True, "bbox": [(-106.65, 25.84, -93.51, 36.50)],
     "sublayers": [{"layer": "https://services1.arcgis.com/1mtXwieMId59thmg/arcgis/rest/services/2019_Texas_Parcels_StratMap/FeatureServer/0",
                    "idf": "Prop_ID", "mode": "centroid"}]},
  # WA: WAGeoservices Current Parcels statewide. PARCEL_ID_NR; no returnCentroid -> mode geometry.
  "WA": {"spatial": True, "bbox": [(-124.85, 45.54, -116.92, 49.00)],
     "sublayers": [{"layer": "https://services.arcgis.com/jsIt88o09Q0r1j8h/arcgis/rest/services/Current_Parcels/FeatureServer/0",
                    "idf": "PARCEL_ID_NR", "mode": "geometry"}]},
}

def _arcgis_get(url, t=120):
    import urllib.request, json
    for _ in range(5):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=t) as r:
                return json.loads(r.read().decode("utf-8", "replace"))
        except Exception:
            import time; time.sleep(3)
    return None

def _ring_centroid(geom):
    """Approx polygon centroid = mean of exterior-ring vertices (parcels are small; fine at <=100m)."""
    try:
        ring = geom["rings"][0]
        xs = [p[0] for p in ring]; ys = [p[1] for p in ring]
        return (sum(ys) / len(ys), sum(xs) / len(xs))
    except Exception:
        return None

def _pull_features(cfg, where, geom_env=None):
    """Page a layer/query, yield (parcel_id, lat, lon). Handles point / centroid / geometry modes.
    idf may be a comma-list of candidate id fields (coalesced in order); if all null, the id is
    synthesized from the centroid coords so a real parcel is never dropped for lacking an id."""
    import urllib.parse
    idf = cfg["idf"]; mode = cfg["mode"]; layer = cfg["layer"]
    idfields = [f.strip() for f in idf.split(",")]
    want_geom = "true" if mode in ("point", "geometry") else "false"
    want_cen = "true" if mode == "centroid" else "false"
    base = (f"{layer}/query?where={urllib.parse.quote(where)}&outFields={urllib.parse.quote(idf)}"
            f"&returnGeometry={want_geom}&returnCentroid={want_cen}&outSR=4326"
            f"&resultRecordCount=1000&f=json")   # NOTE: no geometryPrecision — TX StratMap rejects it
    if geom_env is not None:
        xmin, ymin, xmax, ymax = geom_env
        g = urllib.parse.quote('{"xmin":%f,"ymin":%f,"xmax":%f,"ymax":%f}' % (xmin, ymin, xmax, ymax))
        base += (f"&geometry={g}&geometryType=esriGeometryEnvelope&inSR=4326"
                 f"&spatialRel=esriSpatialRelIntersects")
    out = []; offset = 0
    while True:
        j = _arcgis_get(base + f"&resultOffset={offset}")
        if not j or "features" not in j:
            break
        feats = j["features"]
        for f in feats:
            attrs = f.get("attributes") or {}
            if mode == "point":
                gm = f.get("geometry") or {}
                la, lo = gm.get("y"), gm.get("x")
            elif mode == "centroid":
                cn = f.get("centroid") or {}
                la, lo = cn.get("y"), cn.get("x")
            else:  # geometry
                c = _ring_centroid(f.get("geometry") or {})
                la, lo = (c if c else (None, None))
            if la is None or lo is None:
                continue
            pid = next((str(attrs[k]) for k in idfields if attrs.get(k) not in (None, "")), None)
            if pid is None:
                pid = "GEO:%.6f,%.6f" % (la, lo)   # real parcel here, id absent in source layer
            out.append((pid, float(la), float(lo)))
        if len(feats) < 1000 or not j.get("exceededTransferLimit"):
            break
        offset += len(feats)
    return out

@app.function(image=img, volumes={"/fed": fed}, timeout=10800, cpu=8.0, memory=32768)
def centroids_ca_pointwise(box: float = 0.0018):
    """CA-specific FAST path: the lake holds only 4 CA counties and CA's misses scatter
    statewide, so cell-pulling dense LA/San Diego metro tiles is prohibitively slow for a
    ~940-record payoff. Instead query a tight ~200m box around ONLY the geocoded points that
    fall in a covered county, hitting just the matching county layer. Bounded = one small
    request per in-lake point. Writes centroids_CA.parquet."""
    import duckdb, os, json
    cfg = SRC["CA"]; subs = cfg["sublayers"]; bboxes = cfg["bbox"]   # [LA, SD] aligned to subs order
    con = duckdb.connect(); con.execute("SET threads=8")
    pts = con.execute("SELECT record_id, lat, lon FROM read_parquet('/fed/pq_spine/geocode_cache_CA.parquet') WHERE lat IS NOT NULL").fetchall()
    def which(la, lo):
        for i, (x0, y0, x1, y1) in enumerate(bboxes):
            if x0 <= lo <= x1 and y0 <= la <= y1: return i
        return None
    targets = [(la, lo, which(la, lo)) for _, la, lo in pts]
    inlake = [(la, lo, i) for la, lo, i in targets if i is not None]
    print(f"CA: {len(pts):,} geocoded points, {len(inlake):,} in a covered county (LA/SD) -> point-pull", flush=True)
    seen = {}
    for n, (la, lo, i) in enumerate(inlake):
        env = (lo - box, la - box, lo + box, la + box)
        for pid, cla, clo in _pull_features(subs[i], "1=1", geom_env=env):
            seen[pid] = (cla, clo)
        if (n + 1) % 100 == 0: print(f"  ...{n+1}/{len(inlake)} points, {len(seen):,} centroids", flush=True)
    os.makedirs("/fed/pq_spine", exist_ok=True)
    jl = "/fed/pq_spine/_cn_CA.jsonl"
    with open(jl, "w") as f:
        for pid, (la, lo) in seen.items(): f.write(json.dumps({"parcel_id": pid, "lat": la, "lon": lo}) + "\n")
    con.execute("""COPY (SELECT json_extract_string(line,'$.parcel_id') parcel_id,
        TRY_CAST(json_extract_string(line,'$.lat') AS DOUBLE) lat, TRY_CAST(json_extract_string(line,'$.lon') AS DOUBLE) lon
      FROM read_csv('/fed/pq_spine/_cn_CA.jsonl', delim=chr(31), header=false, quote='', columns={'line':'VARCHAR'})
      WHERE TRY_CAST(json_extract_string(line,'$.lat') AS DOUBLE) IS NOT NULL)
      TO '/fed/pq_spine/centroids_CA.parquet' (FORMAT PARQUET)""")
    os.remove(jl); fed.commit()
    n = con.execute("SELECT count(*) FROM read_parquet('/fed/pq_spine/centroids_CA.parquet')").fetchone()[0]
    print(f"wrote centroids_CA.parquet: {n:,} parcel centroids (point-pull, {len(inlake):,} in-lake pts)", flush=True)
    return {"state": "CA", "centroids": n, "in_lake_pts": len(inlake), "total_pts": len(pts)}

@app.function(image=img, volumes={"/fed": fed}, timeout=10800, cpu=8.0, memory=32768)
def centroids_arcgis(state: str = "NY", cell: float = 0.02, pad: float = 0.003):
    """Re-pull parcel centroids near the state's geocoded place-record misses, from the
    lake's OWN source endpoint. Writes centroids_{state}.parquet (parcel_id, lat, lon)."""
    import duckdb, os, json
    cfg = SRC[state]
    con = duckdb.connect(); con.execute("SET threads=8")
    GC = f"/fed/pq_spine/geocode_cache_{state}.parquet"
    if not os.path.exists(GC):
        return {"state": state, "error": "no geocode cache — run geocode_misses first"}
    seen = {}
    if cfg["spatial"]:
        sublayers = cfg.get("sublayers") or [cfg]   # >1 layer for multi-county states (CA)
        cells = con.execute(f"""SELECT DISTINCT floor(lat/{cell}) gy, floor(lon/{cell}) gx
          FROM read_parquet('{GC}') WHERE lat IS NOT NULL""").fetchall()
        bbox = cfg.get("bbox")   # only query cells within covered-county envelopes (skip out-of-lake misses)
        if bbox:
            def _in(gy, gx):
                cx, cy = (gx + 0.5) * cell, (gy + 0.5) * cell
                return any(x0 <= cx <= x1 and y0 <= cy <= y1 for (x0, y0, x1, y1) in bbox)
            n0 = len(cells); cells = [c for c in cells if _in(c[0], c[1])]
            print(f"{state}: bbox-filtered cells {n0} -> {len(cells)} (dropped out-of-lake misses)", flush=True)
        print(f"{state}: {len(cells)} miss cells x {len(sublayers)} layer(s) to cover", flush=True)
        for i, (gy, gx) in enumerate(cells):
            env = (gx*cell - pad, gy*cell - pad, (gx+1)*cell + pad, (gy+1)*cell + pad)
            for sub in sublayers:
                for pid, la, lo in _pull_features(sub, "1=1", geom_env=env):
                    seen[pid] = (la, lo)
            if (i+1) % 20 == 0: print(f"  ...{i+1}/{len(cells)} cells, {len(seen):,} centroids", flush=True)
    else:
        # CT: layer has NO spatial-query support -> pull by Town_Name. The jurisdiction is a
        # useless "Connecticut (statewide)" and the town is the trailing token(s) of the mashed
        # address, so match address suffixes against the layer's OWN Town_Name list (1-3 words).
        import urllib.parse
        tf = cfg["townField"]
        jd = _arcgis_get(f"{cfg['layer']}/query?where=1%3D1&outFields={tf}&returnDistinctValues=true&returnGeometry=false&f=json")
        town_by_up = {}
        for f in (jd or {}).get("features", []):
            nm = (f.get("attributes") or {}).get(tf)
            if nm: town_by_up[nm.upper().strip()] = nm
        addrs = con.execute(f"""SELECT DISTINCT upper(trim(r.address)) a
          FROM read_parquet('/fed/records.parquet') r
          JOIN read_parquet('/fed/pq_spine/parcel_map_v2.parquet') m USING(record_id)
          WHERE r.key_type='place' AND m.parcel_state='{state}' AND m.match_method='unmatched'
            AND r.address IS NOT NULL AND r.address<>''""").fetchall()
        want = set()
        for (a,) in addrs:
            t = a.split()
            for k in (3, 2, 1):                       # prefer longest town-name suffix match
                if len(t) > k and " ".join(t[-k:]) in town_by_up:
                    want.add(town_by_up[" ".join(t[-k:])]); break
        towns = sorted(want)
        print(f"{state}: {len(towns)} miss towns matched -> {towns[:40]}", flush=True)
        for i, tn in enumerate(towns):
            safe = tn.upper().replace("'", "''")
            for pid, la, lo in _pull_features(cfg, f"UPPER({tf})='{safe}'"):
                seen[pid] = (la, lo)
            if (i+1) % 10 == 0: print(f"  ...{i+1}/{len(towns)} towns, {len(seen):,} centroids", flush=True)
    os.makedirs("/fed/pq_spine", exist_ok=True)
    jl = f"/fed/pq_spine/_cn_{state}.jsonl"
    with open(jl, "w") as f:
        for pid, (la, lo) in seen.items(): f.write(json.dumps({"parcel_id": pid, "lat": la, "lon": lo}) + "\n")
    con.execute(f"""COPY (SELECT json_extract_string(line,'$.parcel_id') parcel_id,
        TRY_CAST(json_extract_string(line,'$.lat') AS DOUBLE) lat, TRY_CAST(json_extract_string(line,'$.lon') AS DOUBLE) lon
      FROM read_csv('{jl}', delim=chr(31), header=false, quote='', columns={{'line':'VARCHAR'}})
      WHERE TRY_CAST(json_extract_string(line,'$.lat') AS DOUBLE) IS NOT NULL)
      TO '/fed/pq_spine/centroids_{state}.parquet' (FORMAT PARQUET)""")
    os.remove(jl); fed.commit()
    n = con.execute(f"SELECT count(*) FROM read_parquet('/fed/pq_spine/centroids_{state}.parquet')").fetchone()[0]
    print(f"wrote centroids_{state}.parquet: {n:,} parcel centroids (near misses)", flush=True)
    return {"state": state, "centroids": n}

# ---------------- 2) GEOCODE MISSES (Census Batch) ----------------
def _census_batch(records):
    """records = list of (id, street, city, state, zip). Returns {id: (lat,lon)}."""
    import urllib.request
    b = "----pqb"
    csv = "".join(f'{i},"{st}","{ci}","{s}","{z}"\n' for (i, st, ci, s, z) in records)
    parts = []
    parts.append(("--" + b).encode()); parts.append(b'Content-Disposition: form-data; name="addressFile"; filename="a.csv"'); parts.append(b'Content-Type: text/csv'); parts.append(b''); parts.append(csv.encode())
    parts.append(("--" + b).encode()); parts.append(b'Content-Disposition: form-data; name="benchmark"'); parts.append(b''); parts.append(b'Public_AR_Current')
    parts.append(("--" + b + "--").encode()); parts.append(b'')
    data = b"\r\n".join(parts)
    req = urllib.request.Request("https://geocoding.geo.census.gov/geocoder/locations/addressbatch",
                                 data=data, headers={**UA, "Content-Type": "multipart/form-data; boundary=" + b})
    import csv as _csv, io
    out = {}
    with urllib.request.urlopen(req, timeout=600) as r:
        txt = r.read().decode("utf-8", "replace")
    for row in _csv.reader(io.StringIO(txt)):
        if len(row) >= 6 and row[2] == "Match" and row[5]:
            lon, lat = row[5].split(",")[:2]
            out[row[0]] = (float(lat), float(lon))
    return out

def _run_batches(records, state, cache):
    """records = [(rid, street, city, zip)]; geocode not-yet-cached ones, update cache in place."""
    todo = [r for r in records if r[0] not in cache and r[1]]
    for i in range(0, len(todo), 9000):
        batch = [(rid, st.replace('"', ' '), (ci or "").replace('"', ' '), state, z or "")
                 for rid, st, ci, z in todo[i:i+9000]]
        try:
            cache.update(_census_batch(batch))
        except Exception as e:
            print("  batch err", str(e)[:80], flush=True)
    return cache

_STATE_FULL = {"IL":"ILLINOIS","CO":"COLORADO","CT":"CONNECTICUT","CA":"CALIFORNIA","NY":"NEW YORK",
  "TX":"TEXAS","WA":"WASHINGTON","NJ":"NEW JERSEY","MA":"MASSACHUSETTS","FL":"FLORIDA"}
def _prep_addr(addr, state):
    """Normalize a raw address string -> (street_and_city, zip). Extracts a trailing 5-digit
    zip and strips a trailing state abbr / full state name, leaving 'STREET ... CITY' whose
    trailing token(s) are the city (both the mashed 'STREET CITY' and 'STREET CITY ST ZIP'
    formats)."""
    import re
    a = re.sub(r'\s+', ' ', (addr or "").strip().upper()).strip(" ,")
    z = ""
    m = re.search(r'\b(\d{5})(-\d{4})?$', a)
    if m:
        z = m.group(1); a = a[:m.start()].strip(" ,")
    a = re.sub(r'[ ,]+' + re.escape(state) + r'$', '', a).strip(" ,")
    full = _STATE_FULL.get(state)
    if full:
        a = re.sub(r'[ ,]+' + re.escape(full) + r'$', '', a).strip(" ,")
    return a, z

@app.function(image=img, volumes={"/fed": fed}, timeout=7200, cpu=4.0, memory=16384)
def geocode_misses(state: str = "IL", city_default: str = "", limit: int = 0):
    """Geocode place-record address-string MISSES in `state`. Robust to the 'STREET CITY'
    mashed recorder format (no delimiter, useless jurisdiction): pass H uses a real city
    hint (attributes.city / clean jurisdiction); passes 1 & 2 strip the trailing 1 then 2
    tokens of the address as the city (handles 1- and 2-word city names). Cache on volume."""
    import duckdb, os, json
    con = duckdb.connect()
    lim = f"LIMIT {limit}" if limit else ""
    cd = f"'{city_default}'" if city_default else "NULL"
    miss = con.execute(f"""
      SELECT r.record_id,
        upper(trim(r.address)) street,
        coalesce(
          nullif(upper(trim(json_extract_string(r.attributes,'$.city'))),''),
          CASE WHEN lower(r.jurisdiction) LIKE '%statewide%' OR lower(r.jurisdiction) LIKE '%(state%'
               THEN NULL ELSE nullif(regexp_replace(upper(r.jurisdiction),',.*',''),'') END,
          {cd}) city_hint
      FROM read_parquet('/fed/records.parquet') r
      JOIN read_parquet('/fed/pq_spine/parcel_map_v2.parquet') m USING(record_id)
      WHERE r.key_type='place' AND m.parcel_state='{state}' AND m.match_method='unmatched'
        AND r.address IS NOT NULL AND r.address<>'' {lim}""").fetchall()
    print(f"{state}: {len(miss):,} place-record misses to geocode", flush=True)
    # prep once: strip trailing zip + state -> (street_and_city, zip); keep any real city hint
    prepped = {rid: _prep_addr(addr, state) for rid, addr, _ in miss}   # rid -> (a, zip)
    hints = {rid: (hint if hint and hint != _STATE_FULL.get(state) else None) for rid, _, hint in miss}
    def strip_tail(a, k):
        t = a.split()
        return (" ".join(t[:-k]), " ".join(t[-k:])) if len(t) > k else (None, None)
    cache = {}
    # pass H: records that carry a real city hint -> (street, hint, zip)
    _run_batches([(rid, prepped[rid][0], hints[rid], prepped[rid][1]) for rid in prepped if hints[rid]], state, cache)
    print(f"  pass H (city hint): {len(cache):,}/{len(miss):,}", flush=True)
    # passes 1 & 2: trailing 1 then 2 tokens of the street-and-city as the city
    for k in (1, 2):
        pk = []
        for rid in prepped:
            if rid in cache: continue
            a, z = prepped[rid]; street, city = strip_tail(a, k)
            if street: pk.append((rid, street, city, z))
        _run_batches(pk, state, cache)
        print(f"  pass {k} (tail-{k} city): {len(cache):,}/{len(miss):,}", flush=True)
    os.makedirs("/fed/pq_spine", exist_ok=True)
    jl = f"/fed/pq_spine/_gc_{state}.jsonl"
    with open(jl, "w") as f:
        for rid, (la, lo) in cache.items(): f.write(json.dumps({"record_id": rid, "lat": la, "lon": lo}) + "\n")
    con.execute(f"""COPY (SELECT json_extract_string(line,'$.record_id') record_id,
        TRY_CAST(json_extract_string(line,'$.lat') AS DOUBLE) lat, TRY_CAST(json_extract_string(line,'$.lon') AS DOUBLE) lon
      FROM read_csv('{jl}', delim=chr(31), header=false, quote='', columns={{'line':'VARCHAR'}}))
      TO '/fed/pq_spine/geocode_cache_{state}.parquet' (FORMAT PARQUET)""")
    os.remove(jl); fed.commit()
    print(f"wrote geocode_cache_{state}.parquet: {len(cache):,} geocoded (of {len(miss):,} misses)", flush=True)
    return {"state": state, "misses": len(miss), "geocoded": len(cache)}

# ---------------- 3) NEAREST-CENTROID JOIN + MEASURE ----------------
@app.function(image=img, volumes={"/fed": fed}, timeout=3600, cpu=8.0, memory=32768)
def geocode_join(state: str = "IL"):
    """Geocoded misses -> nearest parcel centroid (grid-binned); <=50m HIGH, <=100m MEDIUM."""
    import duckdb
    con = duckdb.connect(); con.execute("SET threads=8")
    GC = f"/fed/pq_spine/geocode_cache_{state}.parquet"; CN = f"/fed/pq_spine/centroids_{state}.parquet"
    # grid cell ~0.0015 deg (~150m); join record to centroids in same + neighbor cells, exact haversine
    con.execute(f"""CREATE OR REPLACE TABLE gc AS
      SELECT record_id, lat, lon, floor(lat/0.0015) gy, floor(lon/0.0015) gx FROM read_parquet('{GC}')""")
    con.execute(f"""CREATE OR REPLACE TABLE cn AS
      SELECT parcel_id, lat, lon, floor(lat/0.0015) gy, floor(lon/0.0015) gx FROM read_parquet('{CN}')""")
    con.execute("""CREATE OR REPLACE TABLE nn AS
      WITH cand AS (
        SELECT g.record_id, g.lat glat, g.lon glon, c.parcel_id, c.lat clat, c.lon clon,
          6371000*2*asin(sqrt(pow(sin(radians(c.lat-g.lat)/2),2)
            + cos(radians(g.lat))*cos(radians(c.lat))*pow(sin(radians(c.lon-g.lon)/2),2))) dist_m
        FROM gc g JOIN cn c ON c.gy BETWEEN g.gy-1 AND g.gy+1 AND c.gx BETWEEN g.gx-1 AND g.gx+1)
      SELECT record_id, parcel_id, dist_m,
             row_number() OVER (PARTITION BY record_id ORDER BY dist_m) rn
      FROM cand QUALIFY rn=1""")
    res = con.execute("""SELECT
        count(*) FILTER(WHERE dist_m<=50) high, count(*) FILTER(WHERE dist_m>50 AND dist_m<=100) med,
        count(*) FILTER(WHERE dist_m>100) far, count(*) total FROM nn""").fetchone()
    con.execute(f"""COPY (SELECT record_id, parcel_id, dist_m,
        CASE WHEN dist_m<=50 THEN 0.85 WHEN dist_m<=100 THEN 0.6 END confidence, 'geocode' match_method
      FROM nn WHERE dist_m<=100) TO '/fed/pq_spine/geocode_attach_{state}.parquet' (FORMAT PARQUET)""")
    fed.commit()
    print(f"{state} geocode-tier: <=50m {res[0]:,} | 50-100m {res[1]:,} | >100m(no attach) {res[2]:,} | of {res[3]:,} geocoded", flush=True)
    return {"state": state, "attach_50m": res[0], "attach_100m": res[1], "no_attach": res[2], "geocoded_pts": res[3]}

@app.function(image=img, volumes={"/fed": fed}, timeout=3600, cpu=8.0, memory=32768)
def measure(geocode_states: str = "IL"):
    """PLACE-records join BEFORE (address tier) vs AFTER (+geocode tier), overall + per-state."""
    import duckdb, os
    con = duckdb.connect(); con.execute("SET threads=8")
    gstates = [s.strip() for s in geocode_states.split(",") if s.strip()]
    gfiles = [f"/fed/pq_spine/geocode_attach_{s}.parquet" for s in gstates if os.path.exists(f"/fed/pq_spine/geocode_attach_{s}.parquet")]
    ga = " UNION ALL ".join(f"SELECT record_id FROM read_parquet('{f}')" for f in gfiles) or "SELECT NULL record_id WHERE 1=0"
    con.execute(f"CREATE OR REPLACE TABLE geo AS SELECT DISTINCT record_id FROM ({ga})")
    con.execute("""CREATE OR REPLACE TABLE place AS
      SELECT r.record_id, m.parcel_state st,
             CASE WHEN m.match_method IN ('address_unique','address_ambiguous') THEN 1 ELSE 0 END addr_hit
      FROM read_parquet('/fed/records.parquet') r JOIN read_parquet('/fed/pq_spine/parcel_map_v2.parquet') m USING(record_id)
      WHERE r.key_type='place' AND r.address IS NOT NULL AND r.address<>''""")
    con.execute("""CREATE OR REPLACE TABLE placej AS
      SELECT p.*, CASE WHEN p.addr_hit=1 OR g.record_id IS NOT NULL THEN 1 ELSE 0 END after_hit
      FROM place p LEFT JOIN geo g USING(record_id)""")
    ov = con.execute("SELECT count(*), sum(addr_hit), sum(after_hit) FROM placej").fetchone()
    per = con.execute("""SELECT st, count(*) n, sum(addr_hit) n_before, sum(after_hit) n_after
      FROM placej WHERE st IS NOT NULL GROUP BY 1 ORDER BY n DESC LIMIT 20""").fetchall()
    print(f"PLACE-records: {ov[0]:,} | BEFORE(address) {ov[1]:,} ({100*ov[1]/ov[0]:.1f}%) | AFTER(+geocode) {ov[2]:,} ({100*ov[2]/ov[0]:.1f}%)", flush=True)
    return {"place_total": ov[0], "before": ov[1], "after": ov[2],
            "per_state": [{"st": s, "n": n, "before": b, "after": a} for s, n, b, a in per]}

@app.local_entrypoint()
def main(step: str = "", state: str = "IL", geocode_states: str = "IL", city_default: str = ""):
    import json
    if step == "centroids": print(json.dumps(centroids_cook.remote(), default=str))
    elif step == "centroids_src": print("CENTROIDS " + json.dumps(centroids_arcgis.remote(state=state), default=str))
    elif step == "centroids_ca": print("CENTROIDS " + json.dumps(centroids_ca_pointwise.remote(), default=str))
    elif step == "geocode": print("GEOCODE " + json.dumps(geocode_misses.remote(state=state, city_default=city_default), default=str))
    elif step == "join": print(json.dumps(geocode_join.remote(state=state), default=str))
    elif step == "measure": print("MEASURE " + json.dumps(measure.remote(geocode_states=geocode_states), default=str))
    elif step == "demo": print("DEMO " + json.dumps(demo.remote(state=state), default=str))


@app.function(image=img, volumes={"/fed": fed}, timeout=900, cpu=4.0, memory=16384)
def demo(state: str = "IL"):
    """A record that ONLY attached via the geocode tier (address-string missed): show its
    geocode-matched parcel + owner + the record types at that address."""
    import duckdb
    con = duckdb.connect(); con.execute("SET threads=4")
    GA = f"/fed/pq_spine/geocode_attach_{state}.parquet"
    # a geocode-attached record whose parcel now co-locates several record types
    row = con.execute(f"""
      WITH ga AS (SELECT record_id, parcel_id, dist_m FROM read_parquet('{GA}') WHERE dist_m<=50),
      p+ AS (SELECT ga.parcel_id, r.dataset_type, r.address
             FROM ga JOIN read_parquet('/fed/records.parquet') r USING(record_id))
      SELECT parcel_id, count(DISTINCT dataset_type) nt, list(DISTINCT dataset_type) tl, any_value(address) addr
      FROM p+ GROUP BY 1 ORDER BY nt DESC LIMIT 1""".replace("p+", "pp")).fetchone()
    if not row: return {"state": state, "found": False}
    pid = row[0]
    owner = con.execute(f"""SELECT any_value("owner"), any_value(situs_addr), any_value(situs_city)
      FROM read_parquet('/fed/pq_spine/parcel_index_v2.parquet') WHERE parcel_id='{pid}' AND state='{state}'""").fetchone()
    return {"state": state, "parcel_id": pid, "n_types": row[1], "type_list": row[2],
            "record_address": row[3], "owner": owner[0], "situs": f"{owner[1]}, {owner[2]}"}
