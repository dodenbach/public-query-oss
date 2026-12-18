#!/usr/bin/env python3
"""#6 pilot — LOCAL parcel-polygon harvest (no Modal). Paginate an ArcGIS parcel layer
(geojson, returnGeometry), extract parcel_id + polygon -> WKT + centroid, write a parquet.
  python harvest_parcels.py <url> <state> <county> <parcel_id_field> <out.parquet>
"""
import sys, json, time, urllib.request, urllib.parse, duckdb

def fetch(url, params, tries=4):
    q = url + "/query?" + urllib.parse.urlencode(params)
    for i in range(tries):
        try:
            with urllib.request.urlopen(q, timeout=60) as r:
                return json.loads(r.read())
        except Exception as e:
            if i == tries - 1:
                raise
            time.sleep(2 * (i + 1))

def ring_wkt(coords):
    # coords: list of [ [ [lon,lat],... ] (exterior), [holes]... ] for Polygon
    def ring(r):
        return "(" + ",".join(f"{p[0]} {p[1]}" for p in r) + ")"
    return "(" + ",".join(ring(r) for r in coords) + ")"

def to_wkt(geom):
    t = geom.get("type"); c = geom.get("coordinates")
    if not c:
        return None
    if t == "Polygon":
        return "POLYGON " + ring_wkt(c)
    if t == "MultiPolygon":
        return "MULTIPOLYGON (" + ",".join(ring_wkt(poly) for poly in c) + ")"
    return None

def centroid(geom):
    # rough centroid = mean of all exterior-ring vertices (a map pin, not area centroid)
    t = geom.get("type"); c = geom.get("coordinates")
    pts = []
    if t == "Polygon":
        pts = c[0]
    elif t == "MultiPolygon":
        for poly in c:
            pts += poly[0]
    if not pts:
        return None, None
    return sum(p[1] for p in pts) / len(pts), sum(p[0] for p in pts) / len(pts)

def main():
    url, state, county, pid_field, out = sys.argv[1:6]
    rows = []
    # page size = the server's own maxRecordCount (hardcoding 2000 broke servers capped
    # lower, which return fewer rows and falsely trip the "last page" check).
    try:
        meta = json.loads(urllib.request.urlopen(url + "?f=json", timeout=30).read())
        page = int(meta.get("maxRecordCount") or 1000)
    except Exception:
        page = 1000
    page = max(500, min(page, 2000))
    offset = 0
    while True:
        d = fetch(url, {"where": "1=1", "outFields": pid_field, "returnGeometry": "true",
                        "outSR": "4326", "f": "geojson",
                        "resultOffset": offset, "resultRecordCount": page})
        feats = d.get("features", [])
        if not feats:
            break
        for f in feats:
            g = f.get("geometry") or {}
            props = f.get("properties") or {}
            pid = props.get(pid_field)
            wkt = to_wkt(g)
            if pid is None or not wkt:
                continue
            lat, lon = centroid(g)
            rows.append((state, county, str(pid), wkt, lat, lon))
        offset += len(feats)
        print(f"  {county}: {offset} parcels", flush=True)
        # stop only when the server signals no more (exceededTransferLimit false/absent)
        # AND this page was short — avoids both early-stop and infinite loops.
        if not d.get("exceededTransferLimit") and len(feats) < page:
            break
    con = duckdb.connect()
    con.execute("CREATE TABLE g(state VARCHAR, county VARCHAR, parcel_id VARCHAR, geometry_wkt VARCHAR, lat DOUBLE, lon DOUBLE)")
    con.executemany("INSERT INTO g VALUES (?,?,?,?,?,?)", rows)
    con.execute(f"COPY (SELECT * FROM g WHERE parcel_id IS NOT NULL) TO '{out}' (FORMAT PARQUET)")
    print(f"WROTE {out}: {len(rows)} parcels", flush=True)

if __name__ == "__main__":
    main()
