#!/usr/bin/env python3
"""
Socrata PLATFORM connector for Public-Query. One connector = many jurisdictions.
Pipeline (no step bypassed): DISCOVER -> AUTO-CLASSIFY -> COMPLIANCE GATE-2 (log
every decision) -> SCHEMA-MAP -> QUALITY GATE -> INGEST (place->spine, entity->
entity key). Isolated from production. Bounded samples this pass; labeled as such.

Usage:
  python socrata_connector.py discover   # discovery + gate only -> manifests
  python socrata_connector.py ingest      # ingest the gated-accepted bounded set
"""
import os, sys, json, time, re, datetime, urllib.request, urllib.parse
import duckdb

HERE=os.path.dirname(os.path.abspath(__file__)); ROOT=os.path.dirname(HERE)
LAKE=os.path.join(ROOT,"..","data","lake")
OUT=os.path.join(ROOT,"data","records"); RAW=os.path.join(ROOT,"data","raw_socrata")
MAN=os.path.join(ROOT,"data","manifests")
for d in (OUT,RAW,MAN): os.makedirs(d,exist_ok=True)
NOW=datetime.datetime.utcnow().isoformat()+"Z"

# ---- discovery targets: canonical clean types -> discovery keywords ----
TYPE_QUERIES={
 "building_permit":   ["building permits","construction permits"],
 "food_inspection":   ["restaurant inspections","food inspections"],
 "business_license":  ["business licenses"],
 "professional_license":["professional licenses","contractor licenses"],
 "service_request":   ["311 service requests"],
 "code_violation":    ["code violations","code enforcement"],
 "salary":            ["employee salaries","public payroll"],
 "campaign_finance":  ["campaign contributions","lobbyist"],
 "spending":          ["vendor payments","government contracts checkbook"],
 "environmental":     ["air quality","facility emissions"],
}
PER_TYPE_DISCOVER=40      # candidates enumerated per type
PER_TYPE_INGEST=6         # datasets ingested per type (bounded pass)
SAMPLE=1500               # records per dataset (bounded sample)

# ---- COMPLIANCE GATE-2 rules (hard) ----
REJECT_TERMS=[  # person-level FCRA / regulated -> never ingest
 "criminal","crime","arrest","offender","offense","conviction","convict","inmate",
 "jail","prison","prisoner","booking","warrant","mugshot","defendant","felony",
 "misdemeanor","sex offender","probation","parole","recidivism","voter registration",
 "registered voter","voter roll","juvenile","most wanted","incarcerat"]
DEFER_TERMS=[  # uncertain / possibly person-level -> DEFER, do not ingest
 "court","case","docket","citation","police","911","dispatch","complaint","eviction",
 "patient","hospital","discharge","immuniz","vaccine","domestic","child","foster",
 "welfare","snap","medicaid","unemployment","mental health","overdose","death","birth",
 "restraining","protective order","voter","ballot","election result","tenant"]

def compliance(name, cat, tags, cols):
    hay=" ".join([name or "", cat or ""]+[t or "" for t in (tags or [])]+list(cols)).lower()
    for t in REJECT_TERMS:
        if t in hay: return ("reject", f"matched reject term '{t}' (FCRA/person-level/regulated)")
    for t in DEFER_TERMS:
        if t in hay: return ("defer", f"matched defer term '{t}' (uncertain person-level; err to exclusion)")
    return ("accept","clean: no person-level FCRA / regulated markers")

# ---- schema-map (deterministic; defer what can't be confidently mapped) ----
def pick(cols, pats):
    for p in pats:
        for c in cols:
            if c==p: return c
    for p in pats:
        for c in cols:
            if p in c: return c
    return None
ADDR=["full_address","situs_address","property_address","street_address","address","site_address","originaladdress1","location_address","incident_address"]
LAT=["latitude","lat","y_coordinate","ycoord","y_coord"]; LON=["longitude","longitude_","lng","lon","x_coordinate","xcoord","x_coord"]
NAME=["legal_name","doing_business_as","dba_name","business_name","vendor_name","recipient_name","payee_name","contractor_name","employee_name","candidate_name","committee_name","contributor_name","licensee","owner_name","company_name","organization_name","name"]
DATE=["issue_date","issued_date","issueddate","inspection_date","created_date","date_issued","application_date","payment_date","contribution_date","effective_date","start_date","date"]
STATUS=["license_status","permit_status","current_status","status","result","results","disposition"]
AMOUNT=["reported_cost","estprojectcost","award_amount","annual_salary","total_pay","total_compensation","salary","amount","cost","payment_amount","expenditure_amount","total"]
TITLE=["permit_type","inspection_type","sr_type","license_description","business_activity","work_description","violation_description","description","type","category","expenditure_type"]
STREETPARTS=(["street_number","address_number"],["street_direction","direction","pre_direction"],["street_name"],["street_type","street_suffix","suffix"])

def map_schema(cols):
    m={"address":pick(cols,ADDR),"lat":pick(cols,LAT),"lon":pick(cols,LON),
       "entity":pick(cols,NAME),"date":pick(cols,DATE),"status":pick(cols,STATUS),
       "amount":pick(cols,AMOUNT),"title":pick(cols,TITLE)}
    if not m["address"]:
        parts=[pick(cols,p) for p in STREETPARTS]
        if parts[0] and parts[2]: m["street_parts"]=parts
    return m

def keying(m):
    if m.get("address") or m.get("street_parts") or (m.get("lat") and m.get("lon")): return "place"
    if m.get("entity"): return "entity"
    return "standalone"

# ---- domain -> jurisdiction ----
JMAP={"data.cityofchicago.org":"Chicago, IL","data.cityofnewyork.us":"New York, NY",
 "data.lacity.org":"Los Angeles, CA","data.austintexas.gov":"Austin, TX","cos-data.seattle.gov":"Seattle, WA",
 "data.seattle.gov":"Seattle, WA","www.dallasopendata.com":"Dallas, TX","data.sfgov.org":"San Francisco, CA",
 "data.kingcounty.gov":"King County, WA","data.montgomerycountymd.gov":"Montgomery County, MD",
 "data.nashville.gov":"Nashville, TN","data.cityofboston.gov":"Boston, MA","data.baltimorecity.gov":"Baltimore, MD"}
def jurisdiction(dom):
    if dom in JMAP: return JMAP[dom]
    st={"data.wa.gov":"Washington","data.ny.gov":"New York","data.pa.gov":"Pennsylvania",
        "data.colorado.gov":"Colorado","data.texas.gov":"Texas","data.ca.gov":"California",
        "data.delaware.gov":"Delaware","data.illinois.gov":"Illinois"}
    if dom in st: return st[dom]+" (state)"
    m=re.sub(r"^(data|opendata|www)\.","",dom or ""); return m
BAD_DOMAIN=re.compile(r"(demo|beta|test|sandbox|staging|\.ca$|\.gc\.ca)")  # exclude demo + Canadian for US-first

def discovery(q, limit=40):
    url="https://api.us.socrata.com/api/catalog/v1?"+urllib.parse.urlencode(
        {"q":q,"only":"dataset","limit":limit})
    try:
        with urllib.request.urlopen(url,timeout=60) as r: d=json.load(r)
    except Exception as e: print("  discovery err",q,e); return []
    out=[]
    for r in d.get("results",[]):
        res=r["resource"]; cl=r.get("classification",{}); md=r.get("metadata",{})
        dom=md.get("domain","")
        if not dom or BAD_DOMAIN.search(dom): continue
        out.append({"domain":dom,"id":res["id"],"name":res.get("name",""),
            "desc":(res.get("description") or "")[:200],"category":cl.get("domain_category"),
            "tags":cl.get("domain_tags") or [],"cols":res.get("columns_field_name") or [],
            "license":(md.get("license") or "")})
    return out

# ================= DISCOVER + GATE =================
def run_discover():
    seen=set(); candidates=[]; rejections=[]
    for ctype,queries in TYPE_QUERIES.items():
        pool=[]
        for q in queries: pool+=discovery(q,PER_TYPE_DISCOVER); time.sleep(0.2)
        for c in pool:
            k=(c["domain"],c["id"])
            if k in seen: continue
            seen.add(k)
            verdict,reason=compliance(c["name"],c["category"],c["tags"],c["cols"])
            c["type"]=ctype
            if verdict!="accept":
                rejections.append({**{x:c[x] for x in ("domain","id","name","type")},
                                   "verdict":verdict,"reason":reason}); continue
            m=map_schema(c["cols"]); key=keying(m)
            if key=="standalone":
                rejections.append({"domain":c["domain"],"id":c["id"],"name":c["name"],"type":ctype,
                    "verdict":"defer","reason":"schema-map: no place/entity key column (LLM-mapper fallback next pass)"})
                continue
            c["mapping"]=m; c["key_type"]=key; candidates.append(c)
    json.dump(candidates,open(f"{MAN}/candidates.json","w"),indent=1)
    json.dump(rejections,open(f"{MAN}/rejections.json","w"),indent=1)
    print(f"DISCOVERED accepted={len(candidates)}  rejected/deferred={len(rejections)}")
    from collections import Counter
    print(" accepted by type:",dict(Counter(c['type'] for c in candidates)))
    print(" rejected by verdict:",dict(Counter(r['verdict'] for r in rejections)))
    return candidates

# ================= INGEST (bounded) =================
def soda_pull(dom,ds,cols,cap):
    sel=",".join(cols) if cols else "*"
    rows=[]; off=0; page=min(cap,5000)
    while len(rows)<cap:
        p={"$limit":page,"$offset":off}
        url=f"https://{dom}/resource/{ds}.json?"+urllib.parse.urlencode(p)
        try:
            with urllib.request.urlopen(url,timeout=60) as r: d=json.load(r)
        except Exception as e: break
        rows+=d
        if len(d)<page: break
        off+=page; time.sleep(0.1)
    return rows[:cap]

def g(row,col): return (row.get(col) if col else None)
def compose_addr(row,parts):
    if not parts: return None
    n,dr,nm,ty=parts
    return " ".join(str(x) for x in [g(row,n),g(row,dr),g(row,nm),g(row,ty)] if x)

def run_ingest():
    cands=json.load(open(f"{MAN}/candidates.json"))
    # bound: PER_TYPE_INGEST datasets per type
    from collections import defaultdict
    bytype=defaultdict(list)
    for c in cands: bytype[c["type"]].append(c)
    chosen=[]; deferred_bounded=[]
    for t,lst in bytype.items():
        chosen+=lst[:PER_TYPE_INGEST]; deferred_bounded+=lst[PER_TYPE_INGEST:]
    print(f"INGESTING {len(chosen)} datasets ({len(deferred_bounded)} gated-accepted deferred to next pass, bounded)")
    manifest=[]
    for c in chosen:
        dom,ds,m=c["domain"],c["id"],c["mapping"]
        want=[x for x in [m.get("address"),m.get("lat"),m.get("lon"),m.get("entity"),
              m.get("date"),m.get("status"),m.get("amount"),m.get("title")] if x]
        if m.get("street_parts"): want+= [x for x in sum([p if isinstance(p,list) else [p] for p in m["street_parts"]],[]) if x]
        rows=soda_pull(dom,ds,None,SAMPLE)  # pull full rows (schemas vary); map in python
        if not rows:
            manifest.append({**base_meta(c),"ingested":0,"note":"empty pull"}); continue
        mapped=[]
        for r in rows:
            addr=g(r,m.get("address")) or compose_addr(r,m.get("street_parts"))
            ent=g(r,m.get("entity")); lat=g(r,m.get("lat")); lon=g(r,m.get("lon"))
            # QUALITY GATE per keying
            if c["key_type"]=="place" and not (addr or (lat and lon)): continue
            if c["key_type"]=="entity" and not ent: continue
            mapped.append({"rid":f"{ds}:{r.get(':id') or r.get('id') or len(mapped)}",
              "address_raw":addr,"lat":lat,"lon":lon,"entity_raw":ent,
              "date_raw":g(r,m.get("date")),"status":g(r,m.get("status")),
              "amount":g(r,m.get("amount")),"title_raw":g(r,m.get("title")),
              "attrs":{k:r.get(k) for k in list(r)[:8] if not k.startswith(':')}})
        kept=len(mapped)
        if kept < 0.30*len(rows):   # loose data -> reject dataset
            manifest.append({**base_meta(c),"ingested":0,"note":f"QUALITY REJECT: only {kept}/{len(rows)} rows had key fields"})
            continue
        rawp=f"{RAW}/{dom}_{ds}.json"; json.dump({"meta":base_meta(c),"rows":mapped},open(rawp,"w"))
        normalize_to_parquet(rawp, c)
        manifest.append({**base_meta(c),"ingested":kept,"pulled":len(rows)})
        print(f"  {c['type']:18} {jurisdiction(dom):20} {ds}  kept {kept}/{len(rows)}")
    json.dump({"manifest":manifest,"deferred_bounded":[base_meta(c) for c in deferred_bounded]},
              open(f"{MAN}/ingest_manifest.json","w"),indent=1)
    rebuild_store()

def base_meta(c):
    dom=c["domain"]
    return {"dataset":f"{dom}:{c['id']}","dataset_type":c["type"],"jurisdiction":jurisdiction(dom),
     "key_type":c["key_type"],"source_dataset":c["id"],"source_url":f"https://{dom}/d/{c['id']}",
     "source_license":c.get("license") or f"{dom} (open data portal)"}

# duckdb normalization (uniform for every mapped dataset) + Chicago spine join
_SPINE_BUILT=[False]
def _con():
    con=duckdb.connect()
    con.execute(r"""
    CREATE OR REPLACE MACRO collapse(x) AS regexp_replace(upper(trim(x)),'\s+',' ','g');
    CREATE OR REPLACE MACRO stdsuf(x) AS regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(x,
      '\bAVENUE\b','AVE'),'\bSTREET\b','ST'),'\bBOULEVARD\b','BLVD'),'\bDRIVE\b','DR'),'\bROAD\b','RD'),'\bPLACE\b','PL'),'\bCOURT\b','CT'),'\bPARKWAY\b','PKWY'),'\bTERRACE\b','TER');
    CREATE OR REPLACE MACRO base(x) AS coalesce(nullif(regexp_extract(stdsuf(collapse(x)),'^(.*\s(?:ST|AVE|AV|BLVD|DR|RD|PL|CT|LN|PKWY|TER|WAY|HWY|SQ|PLZ|CIR|XING|ROW|PATH|PT|TRL|WALK))(?:\s|$)',1),''),stdsuf(collapse(x)));
    CREATE OR REPLACE MACRO entkey(x) AS regexp_replace(regexp_replace(collapse(x),'[.,]',''),'\b(LLC|L L C|INC|INCORPORATED|CORP|CORPORATION|CO|LP|LLP|LTD|COMPANY)\b$','');
    """)
    if not _SPINE_BUILT[0]:
        con.execute(f"""CREATE TABLE IF NOT EXISTS spine AS SELECT base(situs_addr) b, any_value(parcel) pin
            FROM read_parquet('{LAKE}/parcels/IL/Cook.parquet') WHERE upper(situs_city)='CHICAGO' AND situs_addr IS NOT NULL GROUP BY 1;""")
    return con

def normalize_to_parquet(rawp, c):
    con=_con(); meta=base_meta(c); dt=meta["dataset_type"]; jur=meta["jurisdiction"]
    con.execute(f"""CREATE OR REPLACE TABLE t AS
    WITH r AS (SELECT unnest(rows) x FROM read_json_auto('{rawp}')),
    e AS (SELECT x.rid rid, x.address_raw addr, TRY_CAST(x.lat AS DOUBLE) lat, TRY_CAST(x.lon AS DOUBLE) lon,
                 x.entity_raw ent, x.date_raw dr, x.status status, x.amount amt, x.title_raw ttl, x.attrs attrs FROM r)
    SELECT 'socrata:'||'{c['id']}'||':'||e.rid record_id, '{dt}' dataset_type, '{meta['dataset']}' dataset,
      '{jur}' jurisdiction, '{c['key_type']}' key_type,
      coalesce(nullif(collapse(e.ttl),''),'{dt}')||CASE WHEN e.addr IS NOT NULL THEN ' — '||collapse(e.addr)
        WHEN e.ent IS NOT NULL THEN ' — '||collapse(e.ent) ELSE '' END title,
      TRY_CAST(e.dr AS DATE) event_date, collapse(e.addr) address, base(e.addr) address_base,
      CASE WHEN '{jur}'='Chicago, IL' THEN s.pin ELSE NULL END parcel, e.lat, e.lon,
      collapse(e.ent) entity_name, entkey(e.ent) entity_key, e.status status, TRY_CAST(e.amt AS DOUBLE) amount,
      to_json(e.attrs) attributes, '{meta['source_dataset']}' source_dataset, '{meta['source_url']}' source_url,
      '{meta['source_license'].replace(chr(39),chr(32))}' source_license,
      CASE WHEN '{jur}'='Chicago, IL' AND s.pin IS NOT NULL THEN 'parcel_join'
           WHEN e.lat IS NOT NULL AND e.lon IS NOT NULL THEN 'geocoded'
           WHEN e.addr IS NOT NULL THEN 'address_only' ELSE 'entity_name' END provenance,
      CASE WHEN '{jur}'='Chicago, IL' AND s.pin IS NOT NULL THEN 0.95
           WHEN e.lat IS NOT NULL AND e.lon IS NOT NULL THEN 0.8 ELSE 0.6 END confidence, '{NOW}' pulled_at
    FROM e LEFT JOIN spine s ON '{jur}'='Chicago, IL' AND s.b=base(e.addr)""")
    safe=re.sub(r'[^A-Za-z0-9]','_',meta["dataset"])
    con.execute(f"COPY t TO '{OUT}/soc_{safe}.parquet' (FORMAT PARQUET)")

CANON=["record_id","dataset","dataset_type","jurisdiction","key_type","title","event_date","address",
 "address_base","parcel","lat","lon","entity_name","entity_key","status","amount","attributes",
 "source_dataset","source_url","source_license","provenance","confidence","pulled_at"]
def rebuild_store():
    con=duckdb.connect(); import glob
    cast=", ".join(f"{c}::{'DATE' if c=='event_date' else 'DOUBLE' if c in ('lat','lon','amount','confidence') else 'VARCHAR'} {c}" for c in CANON)
    parts=[f"SELECT {cast} FROM read_parquet('{p}')" for p in sorted(glob.glob(f"{OUT}/*.parquet"))]
    union=" UNION ALL BY NAME ".join(parts)
    # apply the content-based type_map (durable: survives rebuilds) if present
    tmp=os.path.join(MAN,"type_map.json")
    if os.path.exists(tmp):
        tm=json.load(open(tmp))
        con.execute("CREATE TABLE tmap(dataset VARCHAR, new_type VARCHAR)")
        con.executemany("INSERT INTO tmap VALUES (?,?)",[(k,v["new"]) for k,v in tm.items()])
        con.execute(f"""COPY (SELECT * REPLACE (coalesce(tmap.new_type, u.dataset_type) AS dataset_type)
           FROM ({union}) u LEFT JOIN tmap USING (dataset)) TO '{ROOT}/data/records.parquet' (FORMAT PARQUET)""")
    else:
        con.execute(f"COPY ({union}) TO '{ROOT}/data/records.parquet' (FORMAT PARQUET)")
    n=con.execute(f"SELECT count(*) FROM read_parquet('{ROOT}/data/records.parquet')").fetchone()[0]
    print(f"UNIFIED STORE rebuilt: {n} records across {len(parts)} dataset-files")

if __name__=="__main__":
    mode=sys.argv[1] if len(sys.argv)>1 else "discover"
    if mode=="discover": run_discover()
    elif mode=="ingest": run_ingest()
    else: print("usage: socrata_connector.py [discover|ingest]")
