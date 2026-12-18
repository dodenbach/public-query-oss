#!/usr/bin/env python3
"""
CKAN PLATFORM connector for Public-Query. Third platform, same gated pipeline.
CKAN is federated across independent gov portals (data.gov + state instances).
Discovery: <portal>/api/3/action/package_search. Ingest: datastore_search on
datastore-active resources (structured, paginatable) — the clean path. CKAN's
`organization` field is an authoritative agency, so source authority is clean
(unlike ArcGIS Hub). Reuses Socrata connector's gate + mapper + normalize.

Usage: python ckan_connector.py [discover|ingest]
"""
import os, sys, json, time, re, urllib.request, urllib.parse
import duckdb
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import socrata_connector as S

MAN=S.MAN; OUT=S.OUT; RAW=os.path.join(S.ROOT,"data","raw_ckan"); os.makedirs(RAW,exist_ok=True)

PORTALS={  # US CKAN portals with datastore. (Federal catalog.data.gov is mostly external links.)
 "data.ca.gov":"California",
}
TYPE_QUERIES={
 "food_inspection":["inspections"],"building_permit":["permits"],
 "business_license":["licenses"],"environmental":["environmental","air quality"],
 "spending":["expenditures","contracts"],"salary":["salaries","compensation"],
}
PER_TYPE_DISCOVER=25; PER_TYPE_INGEST=5; SAMPLE=1000

def ckan(portal, action, params):
    url=f"https://{portal}/api/3/action/{action}?"+urllib.parse.urlencode(params)
    try:
        with urllib.request.urlopen(url,timeout=45) as r: d=json.load(r)
        return d.get("result") if d.get("success") else None
    except Exception: return None

def datastore_resource(pkg):
    for res in pkg.get("resources",[]):
        if res.get("datastore_active"): return res
    return None

# -------- DISCOVER + gate --------
def run_discover():
    seen=set(); cand=[]; rej=[]
    for portal,jur in PORTALS.items():
        for ctype,qs in TYPE_QUERIES.items():
            for q in qs:
                r=ckan(portal,"package_search",{"q":q,"rows":PER_TYPE_DISCOVER})
                if not r: continue
                for pkg in r.get("results",[]):
                    k=(portal,pkg["id"])
                    if k in seen: continue
                    seen.add(k)
                    org=(pkg.get("organization") or {}).get("title","")
                    tags=[t.get("name") for t in pkg.get("tags",[])]
                    v,why=S.compliance(pkg.get("title",""),ctype,tags,[pkg.get("notes","") or ""])
                    base={"portal":portal,"jur":jur,"id":pkg["id"],"title":pkg.get("title",""),"org":org,"type":ctype}
                    if v!="accept": rej.append({**base,"verdict":v,"reason":why}); continue
                    res=datastore_resource(pkg)
                    if not res:
                        rej.append({**base,"verdict":"defer","reason":"no datastore-active resource (external link only; needs CSV-download path)"}); continue
                    cand.append({**base,"resource_id":res["id"]})
                time.sleep(0.2)
    json.dump(cand,open(f"{MAN}/ckan_candidates.json","w"),indent=1)
    json.dump(rej,open(f"{MAN}/ckan_rejections.json","w"),indent=1)
    from collections import Counter
    print(f"CKAN discovered accepted={len(cand)} gated-out={len(rej)}")
    print(" by type:",dict(Counter(c['type'] for c in cand)))
    print(" reject verdicts:",dict(Counter(r['verdict'] for r in rej)))
    return cand

# -------- INGEST via datastore_search --------
def datastore_pull(portal, rid, cap):
    rows=[]; off=0; page=min(cap,1000); fields=[]
    while len(rows)<cap:
        r=ckan(portal,"datastore_search",{"resource_id":rid,"limit":page,"offset":off})
        if not r: break
        recs=r.get("records",[]); fields=fields or [f["id"] for f in r.get("fields",[])]
        rows+=recs
        if len(recs)<page: break
        off+=page; time.sleep(0.1)
    return rows[:cap], fields

def run_ingest():
    cand=json.load(open(f"{MAN}/ckan_candidates.json"))
    from collections import defaultdict
    bt=defaultdict(list)
    for c in cand: bt[c["type"]].append(c)
    chosen=[]
    for t,l in bt.items(): chosen+=l[:PER_TYPE_INGEST]
    print(f"CKAN ingesting up to {len(chosen)} datasets")
    manifest=[]
    for c in chosen:
        rows,fields=datastore_pull(c["portal"],c["resource_id"],SAMPLE)
        if not rows: manifest.append({**{k:c[k] for k in('title','type','org')},"ingested":0,"note":"empty"}); continue
        low=[f.lower() for f in fields]; l2o={f.lower():f for f in fields}
        v,why=S.compliance(c["title"],c["type"],[],low)   # field-level re-gate
        if v!="accept": manifest.append({**{k:c[k] for k in('title','type','org')},"ingested":0,"note":f"{v}:{why}"}); continue
        m=S.map_schema(low)
        if m.get("address") and m["address"].endswith("id"): m["address"]=None
        key=S.keying(m)
        def val(row,role):
            col=m.get(role); return row.get(l2o.get(col)) if col else None
        mapped=[]
        for row in rows:
            addr=val(row,"address")
            if not addr and m.get("street_parts"):
                addr=" ".join(str(row.get(l2o.get(x))) for x in m["street_parts"] if x and row.get(l2o.get(x)))
            ent=val(row,"entity"); lat=val(row,"lat"); lon=val(row,"lon")
            if key=="place" and not (addr or (lat and lon)): continue
            if key=="entity" and not ent: continue
            mapped.append({"rid":str(row.get("_id") or len(mapped)),"address_raw":addr,"lat":lat,"lon":lon,
              "entity_raw":ent,"date_raw":val(row,"date"),"status":val(row,"status"),
              "amount":val(row,"amount"),"title_raw":val(row,"title"),
              "attrs":{k:row[k] for k in list(row)[:8] if k!='_id'}})
        if len(mapped) < 0.30*len(rows):
            manifest.append({**{k:c[k] for k in('title','type','org')},"ingested":0,"note":f"QUALITY REJECT {len(mapped)}/{len(rows)}"}); continue
        meta={"dataset":f"ckan:{c['id'][:12]}","dataset_type":c["type"],"jurisdiction":c["jur"],"key_type":key,
              "source_dataset":c["id"],"source_url":f"https://{c['portal']}/dataset/{c['id']}",
              "source_license":f"{c['org']} via {c['portal']} (CKAN open data)"}
        rawp=f"{RAW}/{c['id'][:16]}.json"; json.dump({"rows":mapped},open(rawp,"w"))
        normalize(rawp,meta,key,c["id"][:12])
        manifest.append({**{k:c[k] for k in('title','type','org')},"jurisdiction":c["jur"],"ingested":len(mapped)})
        print(f"  {c['type']:16} {c['org'][:34]:36} kept {len(mapped)}/{len(rows)}")
    json.dump(manifest,open(f"{MAN}/ckan_ingest_manifest.json","w"),indent=1)
    S.rebuild_store()

def normalize(rawp, meta, key_type, dsid):
    con=S._con(); dt=meta["dataset_type"]; jur=meta["jurisdiction"].replace("'"," ")
    lic=meta["source_license"].replace("'"," "); surl=meta["source_url"].replace("'"," ")
    con.execute(f"""CREATE OR REPLACE TABLE t AS
    WITH r AS (SELECT unnest(rows) x FROM read_json_auto('{rawp}')),
    e AS (SELECT x.rid rid, x.address_raw addr, TRY_CAST(x.lat AS DOUBLE) lat, TRY_CAST(x.lon AS DOUBLE) lon,
                 x.entity_raw ent, x.date_raw dr, x.status status, x.amount amt, x.title_raw ttl, x.attrs attrs FROM r)
    SELECT 'ckan:{dsid}:'||e.rid record_id, '{meta['dataset']}' dataset, '{dt}' dataset_type,
      '{jur}' jurisdiction, '{key_type}' key_type,
      coalesce(nullif(collapse(e.ttl),''),'{dt}')||CASE WHEN e.addr IS NOT NULL THEN ' — '||collapse(e.addr)
        WHEN e.ent IS NOT NULL THEN ' — '||collapse(e.ent) ELSE '' END title,
      TRY_CAST(e.dr AS DATE) event_date, collapse(e.addr) address, base(e.addr) address_base,
      NULL parcel, e.lat, e.lon, collapse(e.ent) entity_name, entkey(e.ent) entity_key,
      e.status status, TRY_CAST(e.amt AS DOUBLE) amount, to_json(e.attrs) attributes,
      '{dsid}' source_dataset, '{surl}' source_url, '{lic}' source_license,
      CASE WHEN e.lat IS NOT NULL THEN 'geocoded' WHEN e.addr IS NOT NULL THEN 'address_only' ELSE 'entity_name' END provenance,
      CASE WHEN e.lat IS NOT NULL THEN 0.8 ELSE 0.6 END confidence, '{S.NOW}' pulled_at FROM e""")
    safe=re.sub(r'[^A-Za-z0-9]','_',meta['dataset'])
    con.execute(f"COPY t TO '{OUT}/{safe}.parquet' (FORMAT PARQUET)")

if __name__=="__main__":
    mode=sys.argv[1] if len(sys.argv)>1 else "discover"
    (run_discover if mode=="discover" else run_ingest)()
