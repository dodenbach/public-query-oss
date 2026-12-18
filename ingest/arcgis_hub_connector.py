#!/usr/bin/env python3
"""
ArcGIS Hub PLATFORM connector for Public-Query. Same gated pipeline as the
Socrata connector, second platform, GEOMETRY-keyed: every feature carries a
geometry -> lat/lon -> the geocode/point-in-polygon path to the parcel spine
(the ~97% join from the feasibility spike). Reuses the Socrata connector's
compliance gate, deterministic mapper, normalize + rebuild. Isolated, bounded.

Discovery: ArcGIS Online sharing/rest/search (returns the FeatureServer URL +
owner directly). Pull: FeatureServer .../query?f=geojson.

Usage: python arcgis_hub_connector.py [discover|ingest]
"""
import os, sys, json, time, re, urllib.request, urllib.parse
import duckdb
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import socrata_connector as S   # reuse compliance, mapper, normalize plumbing

MAN=S.MAN; OUT=S.OUT; RAW=os.path.join(S.ROOT,"data","raw_arcgis"); os.makedirs(RAW,exist_ok=True)

TYPE_QUERIES={
 "building_permit":["building permits"],
 "code_violation": ["code violations","code enforcement"],
 "zoning":         ["zoning"],
 "environmental":  ["environmental sites","brownfields"],
 "service_request":["service requests"],
 "business_license":["business licenses"],
}
PER_TYPE_DISCOVER=25; PER_TYPE_INGEST=4; SAMPLE=1000
BAD=re.compile(r"(\.ca$|calgary|edmonton|ontario|quebec|toronto|\.gc\.ca|\.uk|cornwall|australia)", re.I)
# SOURCE-AUTHORITY gate: "the agency is the record of authority" — ArcGIS Hub search
# surfaces Esri samples + individual user uploads, which must be excluded.
GOVISH=re.compile(r"(city|county|state|\.gov|\.us|\.mil|dept|dot|county|health|egle|cpw|"
                  r"parks|wildlife|data$|admin|of[A-Z]|gis)", re.I)
def authoritative(owner):
    o=owner or ""
    if o.lower()=="esri" or "aeronautical" in o.lower(): return False       # Esri samples / non-gov
    if re.search(r"@(?!.*\.gov)", o): return False                           # personal email, non-gov
    if re.match(r"^[a-z]+$", o) or re.match(r"^[A-Z][a-z]+$", o): return False  # 'vswampler','Jennifer'
    if re.match(r"^[A-Za-z]+\.[A-Za-z]", o) and not GOVISH.search(o): return False  # 'Matthew.Thompson'
    return bool(GOVISH.search(o)) or o[:1].isupper()  # gov-ish or org-style CamelCase

def search(q, num=25):
    url="https://www.arcgis.com/sharing/rest/search?"+urllib.parse.urlencode(
        {"q":f'{q} type:"Feature Service"',"f":"json","num":num,"sortField":"numViews","sortOrder":"desc"})
    try:
        with urllib.request.urlopen(url,timeout=45) as r: d=json.load(r)
    except Exception as e: print("  search err",q,e); return []
    out=[]
    for x in d.get("results",[]):
        u=x.get("url") or ""
        ow=x.get("owner") or ""
        if not u or BAD.search(u) or BAD.search(ow) or not authoritative(ow): continue
        out.append({"id":x.get("id"),"title":x.get("title",""),"url":u,"owner":ow,
                    "snippet":(x.get("snippet") or "")[:200],"tags":x.get("tags") or []})
    return out

def query_url(u):
    if re.search(r"/(FeatureServer|MapServer)/\d+/?$", u): return u.rstrip("/")+"/query"
    if re.search(r"/(FeatureServer|MapServer)/?$", u):     return u.rstrip("/")+"/0/query"
    return u.rstrip("/")+"/0/query"

def centroid(geom):
    if not geom: return (None,None)
    t=geom.get("type"); c=geom.get("coordinates")
    try:
        if t=="Point": return (c[1],c[0])
        ring = c[0] if t=="Polygon" else c[0][0] if t=="MultiPolygon" else c if t in("LineString",) else None
        if ring:
            xs=[p[0] for p in ring]; ys=[p[1] for p in ring]
            return (sum(ys)/len(ys), sum(xs)/len(xs))
    except Exception: pass
    return (None,None)

def fetch(u, cap):
    qu=query_url(u); feats=[]; off=0; page=min(cap,1000)
    while len(feats)<cap:
        p={"where":"1=1","outFields":"*","f":"geojson","resultRecordCount":page,
           "resultOffset":off,"outSR":4326}
        url=qu+"?"+urllib.parse.urlencode(p)
        try:
            with urllib.request.urlopen(url,timeout=50) as r: d=json.load(r)
        except Exception: break
        fs=d.get("features",[])
        if not fs: break
        feats+=fs
        if len(fs)<page: break
        off+=page; time.sleep(0.1)
    return feats[:cap]

def jur(owner,url):
    o=re.sub(r"_.*$","",owner or "")
    o=re.sub(r"\.(gov|org|com|us)$","",o)
    m=re.search(r"//([^/.]+)\.", url or "")
    return (o or (m.group(1) if m else "unknown")).replace("gis","").strip() or "unknown"

# ---------------- DISCOVER + metadata gate ----------------
def run_discover():
    seen=set(); cand=[]; rej=[]
    for ctype,qs in TYPE_QUERIES.items():
        for q in qs:
            for it in search(q,PER_TYPE_DISCOVER):
                k=it["id"]
                if k in seen: continue
                seen.add(k)
                v,why=S.compliance(it["title"],ctype,it["tags"],[it["snippet"]])
                it["type"]=ctype
                if v!="accept": rej.append({"title":it["title"],"type":ctype,"owner":it["owner"],"verdict":v,"reason":why}); continue
                cand.append(it)
            time.sleep(0.2)
    json.dump(cand,open(f"{MAN}/arcgis_candidates.json","w"),indent=1)
    json.dump(rej,open(f"{MAN}/arcgis_rejections.json","w"),indent=1)
    from collections import Counter
    print(f"ARCGIS discovered accepted={len(cand)} gated-out(metadata)={len(rej)}")
    print(" by type:",dict(Counter(c['type'] for c in cand)))
    return cand

# ---------------- INGEST (geometry-keyed) ----------------
def run_ingest():
    cand=json.load(open(f"{MAN}/arcgis_candidates.json"))
    from collections import defaultdict
    bt=defaultdict(list)
    for c in cand: bt[c["type"]].append(c)
    chosen=[]
    for t,l in bt.items(): chosen+=l[:PER_TYPE_INGEST]
    print(f"ARCGIS ingesting up to {len(chosen)} datasets (flaky servers -> best effort)")
    manifest=[]
    for c in chosen:
        feats=fetch(c["url"], SAMPLE)
        if not feats:
            manifest.append({"title":c["title"],"type":c["type"],"ingested":0,"note":"empty/unreachable"}); continue
        cols=[k.lower() for k in (feats[0].get("properties") or {}).keys()]
        # field-level compliance re-gate
        v,why=S.compliance(c["title"],c["type"],c["tags"],cols)
        if v!="accept":
            manifest.append({"title":c["title"],"type":c["type"],"ingested":0,"note":f"{v}: {why}"}); continue
        low2orig={k.lower():k for k in (feats[0].get("properties") or {}).keys()}
        m=S.map_schema(cols)
        if m.get("address") and m["address"].endswith("id"): m["address"]=None  # ADDRESSID != address
        key = "place" if (m.get("address") or m.get("street_parts") or feats[0].get("geometry")) else S.keying(m)
        def val(props,role):
            col=m.get(role); return props.get(low2orig.get(col)) if col else None
        mapped=[]
        for f in feats:
            pr=f.get("properties") or {}; la,lo=centroid(f.get("geometry"))
            addr=val(pr,"address")
            if not addr and m.get("street_parts"):
                addr=" ".join(str(pr.get(low2orig.get(x))) for x in m["street_parts"] if x and pr.get(low2orig.get(x)))
            ent=val(pr,"entity")
            if key=="place" and not (addr or (la and lo)): continue
            if key=="entity" and not ent: continue
            mapped.append({"rid":str(pr.get(low2orig.get("objectid","")) or len(mapped)),
              "address_raw":addr,"lat":la,"lon":lo,"entity_raw":ent,"date_raw":val(pr,"date"),
              "status":val(pr,"status"),"amount":val(pr,"amount"),"title_raw":val(pr,"title"),
              "attrs":{k:pr[k] for k in list(pr)[:8]}})
        if len(mapped) < 0.30*len(feats):
            manifest.append({"title":c["title"],"type":c["type"],"ingested":0,"note":f"QUALITY REJECT {len(mapped)}/{len(feats)}"}); continue
        J=jur(c["owner"],c["url"])
        meta={"dataset":f"arcgis:{c['id']}","dataset_type":c["type"],"jurisdiction":J,"key_type":key,
              "source_dataset":c["id"],"source_url":c["url"],"source_license":f"ArcGIS Hub / {c['owner']} (open data)"}
        rawp=f"{RAW}/{c['id']}.json"; json.dump({"rows":mapped},open(rawp,"w"))
        normalize(rawp, meta, key, c["id"])
        manifest.append({"title":c["title"],"type":c["type"],"jurisdiction":J,"ingested":len(mapped)})
        print(f"  {c['type']:16} {J:16} {c['id'][:8]}  kept {len(mapped)}/{len(feats)}")
    json.dump(manifest,open(f"{MAN}/arcgis_ingest_manifest.json","w"),indent=1)
    S.rebuild_store()

def normalize(rawp, meta, key_type, dsid):
    con=S._con(); dt=meta["dataset_type"]; jur=meta["jurisdiction"].replace("'"," ")
    lic=meta["source_license"].replace("'"," "); surl=meta["source_url"].replace("'"," ")
    con.execute(f"""CREATE OR REPLACE TABLE t AS
    WITH r AS (SELECT unnest(rows) x FROM read_json_auto('{rawp}')),
    e AS (SELECT x.rid rid, x.address_raw addr, TRY_CAST(x.lat AS DOUBLE) lat, TRY_CAST(x.lon AS DOUBLE) lon,
                 x.entity_raw ent, x.date_raw dr, x.status status, x.amount amt, x.title_raw ttl, x.attrs attrs FROM r)
    SELECT 'arcgis:{dsid}:'||e.rid record_id, '{meta['dataset']}' dataset, '{dt}' dataset_type,
      '{jur}' jurisdiction, '{key_type}' key_type,
      coalesce(nullif(collapse(e.ttl),''),'{dt}')||CASE WHEN e.addr IS NOT NULL THEN ' — '||collapse(e.addr)
        WHEN e.ent IS NOT NULL THEN ' — '||collapse(e.ent) ELSE '' END title,
      TRY_CAST(e.dr AS DATE) event_date, collapse(e.addr) address, base(e.addr) address_base,
      CASE WHEN '{jur}'='Chicago, IL' THEN s.pin ELSE NULL END parcel, e.lat, e.lon,
      collapse(e.ent) entity_name, entkey(e.ent) entity_key, e.status status, TRY_CAST(e.amt AS DOUBLE) amount,
      to_json(e.attrs) attributes, '{dsid}' source_dataset, '{surl}' source_url, '{lic}' source_license,
      CASE WHEN '{jur}'='Chicago, IL' AND s.pin IS NOT NULL THEN 'parcel_join'
           WHEN e.lat IS NOT NULL THEN 'geometry' WHEN e.addr IS NOT NULL THEN 'address_only' ELSE 'entity_name' END provenance,
      CASE WHEN '{jur}'='Chicago, IL' AND s.pin IS NOT NULL THEN 0.95
           WHEN e.lat IS NOT NULL THEN 0.85 ELSE 0.6 END confidence, '{S.NOW}' pulled_at
    FROM e LEFT JOIN spine s ON '{jur}'='Chicago, IL' AND s.b=base(e.addr)""")
    safe=re.sub(r'[^A-Za-z0-9]','_',meta["dataset"])
    con.execute(f"COPY t TO '{OUT}/{safe}.parquet' (FORMAT PARQUET)")

if __name__=="__main__":
    mode=sys.argv[1] if len(sys.argv)>1 else "discover"
    (run_discover if mode=="discover" else run_ingest)()
