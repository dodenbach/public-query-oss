#!/usr/bin/env python3
"""
FEDERAL-API connector (build #1 off SOURCE_MAP.md): the highest-leverage vein.
One FRAMEWORK + 10 thin ADAPTERS (each federal API has its own shape) funneling
into the SAME gated pipeline: fetch -> compliance gate -> schema-map -> quality
gate -> ENTITY resolution (entity_key = the backbone that unifies with city data)
+ place key where an address exists -> normalize -> parquet. Bounded samples this
pass (labeled). Bulk full-history = a later Modal pass (see NOTES). Isolated.
"""
import os, sys, json, time, re, urllib.request, urllib.parse
import xml.etree.ElementTree as ET
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import socrata_connector as S

UA_WEB={"User-Agent":"Mozilla/5.0 public-query research"}       # WAF-protected APIs need a plain browser UA
UA_SEC={"User-Agent":"public-query-research contact@example.com"}  # SEC requires a descriptive UA w/ contact
RAW=os.path.join(S.ROOT,"data","raw_federal"); os.makedirs(RAW,exist_ok=True)
SEEDS=["WALGREEN","JPMORGAN","LOCKHEED"]   # entities likely to span federal + city layers (demo)

def _get(url, hdr=None, timeout=45):
    with urllib.request.urlopen(urllib.request.Request(url,headers=hdr or UA_WEB),timeout=timeout) as r: return r.read()
def _json(url, hdr=None, timeout=45): return json.loads(_get(url,hdr,timeout))

# ---------------- ADAPTERS: each returns (meta, rows[]) ----------------
def a_sec():
    tk=_json("https://www.sec.gov/files/company_tickers.json", UA_SEC)
    comps=list(tk.values())
    picked=[c for c in comps if any(s in c["title"].upper() for s in SEEDS)] + comps[:35]
    seen=set(); rows=[]
    for c in picked:
        cik=str(c["cik_str"]).zfill(10)
        if cik in seen: continue
        seen.add(cik)
        try: d=_json(f"https://data.sec.gov/submissions/CIK{cik}.json", UA_SEC)
        except Exception: continue
        ba=(d.get("addresses") or {}).get("business") or {}
        rec=d.get("filings",{}).get("recent",{})
        for i in range(min(8,len(rec.get("form",[])))):
            rows.append({"rid":f"{cik}-{rec['accessionNumber'][i]}","entity_raw":d.get("name"),
              "address_raw":" ".join(x for x in [ba.get("street1"),ba.get("city"),ba.get("stateOrCountry")] if x),
              "lat":None,"lon":None,"date_raw":rec["filingDate"][i],"status":None,"amount":None,
              "title_raw":f"SEC {rec['form'][i]} filing","attrs":{"cik":cik,"ticker":c.get("ticker"),"form":rec["form"][i]}})
        time.sleep(0.12)
    return ({"source":"sec_edgar","type":"company_filing","license":"SEC EDGAR (public)"}, rows)

def a_nppes():
    rows=[]
    queries=[("organization_name",s+"*") for s in SEEDS]+[("state","IL"),("state","CO"),("state","CA")]
    for k,v in queries:
        u=f"https://npiregistry.cms.hhs.gov/api/?version=2.1&enumeration_type=NPI-2&limit=150&{k}={urllib.parse.quote(v)}"
        if k=="state": u+="&city=CHICAGO" if v=="IL" else "&city=DENVER" if v=="CO" else "&city=LOS ANGELES"
        try: d=_json(u)
        except Exception: continue
        for r in d.get("results",[]):
            b=r.get("basic",{}); addr=next((a for a in r.get("addresses",[]) if a.get("address_purpose")=="LOCATION"),{})
            rows.append({"rid":str(r.get("number")),"entity_raw":b.get("organization_name"),
              "address_raw":" ".join(x for x in [addr.get("address_1"),addr.get("city"),addr.get("state")] if x),
              "lat":None,"lon":None,"date_raw":b.get("enumeration_date"),"status":b.get("status"),"amount":None,
              "title_raw":"Healthcare provider (NPI)","attrs":{"npi":r.get("number"),
                "taxonomy":(r.get("taxonomies") or [{}])[0].get("desc")}})
        time.sleep(0.2)
    return ({"source":"nppes","type":"healthcare_provider","license":"CMS NPPES (public directory)"}, rows)

def a_irs990():
    rows=[]
    for q in SEEDS+["foundation","hospital","university"]:
        try: d=_json(f"https://projects.propublica.org/nonprofits/api/v2/search.json?q={urllib.parse.quote(q)}")
        except Exception: continue
        for o in d.get("organizations",[])[:40]:
            rows.append({"rid":str(o.get("ein")),"entity_raw":o.get("name"),
              "address_raw":" ".join(x for x in [o.get("city"),o.get("state")] if x),
              "lat":None,"lon":None,"date_raw":None,"status":None,"amount":None,
              "title_raw":"IRS 990 nonprofit filing","attrs":{"ein":o.get("ein"),"ntee":o.get("ntee_code")}})
        time.sleep(0.2)
    return ({"source":"irs_990","type":"nonprofit_filing","license":"IRS 990 via ProPublica (public)"}, rows)

def a_epa():
    rows=[]
    for st in ["IL","CO","CA"]:
        try: xml=_get(f"https://data.epa.gov/efservice/FRS_PROGRAM_FACILITY/STATE_CODE/{st}/ROWS/0:199",timeout=60)
        except Exception: continue
        try: root=ET.fromstring(xml)
        except Exception: continue
        for f in root:
            g=lambda t:(f.find(t).text if f.find(t) is not None else None)
            rows.append({"rid":g("REGISTRY_ID") or g("PGM_SYS_ID"),"entity_raw":g("PRIMARY_NAME"),
              "address_raw":" ".join(x for x in [g("LOCATION_ADDRESS"),g("CITY_NAME"),g("STATE_CODE")] if x),
              "lat":g("LATITUDE83"),"lon":g("LONGITUDE83"),"date_raw":None,"status":None,"amount":None,
              "title_raw":"EPA regulated facility","attrs":{"registry_id":g("REGISTRY_ID"),"program":g("PGM_SYS_ACRNM")}})
    return ({"source":"epa_frs","type":"environmental_facility","license":"EPA Envirofacts FRS (public)"}, rows)

def a_openfda():
    rows=[]
    for cat in ["food","drug","device"]:
        try: d=_json(f"https://api.fda.gov/{cat}/enforcement.json?limit=200")
        except Exception: continue
        for r in d.get("results",[]):
            rows.append({"rid":r.get("event_id","")+"-"+(r.get("recall_number") or str(len(rows))),
              "entity_raw":r.get("recalling_firm"),
              "address_raw":" ".join(x for x in [r.get("address_1"),r.get("city"),r.get("state")] if x),
              "lat":None,"lon":None,"date_raw":r.get("recall_initiation_date"),"status":r.get("status"),"amount":None,
              "title_raw":f"{cat} recall: "+(r.get("product_description","")[:50]),"attrs":{"classification":r.get("classification"),"reason":(r.get("reason_for_recall") or "")[:120]}})
    return ({"source":"openfda","type":"recall_enforcement","license":"openFDA (public)"}, rows)

def a_usaspending():
    rows=[]
    def pull(where_recipient=None):
        body={"filters":{"award_type_codes":["A","B","C","D"],
              "time_period":[{"start_date":"2023-01-01","end_date":"2025-12-31"}]},
              "fields":["Award ID","Recipient Name","Award Amount","Awarding Agency","Start Date"],
              "limit":100,"page":1,"sort":"Award Amount","order":"desc"}
        if where_recipient: body["filters"]["recipient_search_text"]=[where_recipient]
        req=urllib.request.Request("https://api.usaspending.gov/api/v2/search/spending_by_award/",
            data=json.dumps(body).encode(),headers={"Content-Type":"application/json"})
        try:
            with urllib.request.urlopen(req,timeout=45) as r: return json.load(r).get("results",[])
        except Exception: return []
    got=pull()
    for s in SEEDS: got+=pull(s)
    for r in got:
        rows.append({"rid":str(r.get("generated_internal_id") or r.get("Award ID")),"entity_raw":r.get("Recipient Name"),
          "address_raw":None,"lat":None,"lon":None,"date_raw":r.get("Start Date"),"status":None,
          "amount":r.get("Award Amount"),"title_raw":"Federal award: "+(r.get("Awarding Agency") or ""),
          "attrs":{"award_id":r.get("Award ID"),"agency":r.get("Awarding Agency")}})
    return ({"source":"usaspending","type":"gov_spending","license":"USASpending.gov (public)"}, rows)

def a_fec():
    rows=[]
    for ep in ["candidates","committees"]:
        try: d=_json(f"https://api.open.fec.gov/v1/{ep}?api_key=DEMO_KEY&per_page=20&sort=name")
        except Exception: continue
        for r in d.get("results",[]):
            nm=r.get("name") or r.get("committee_name")
            rows.append({"rid":str(r.get("candidate_id") or r.get("committee_id")),"entity_raw":nm,
              "address_raw":" ".join(x for x in [r.get("state")] if x),"lat":None,"lon":None,
              "date_raw":None,"status":None,"amount":None,"title_raw":f"FEC {ep[:-1]}",
              "attrs":{"party":r.get("party_full"),"office":r.get("office_full")}})
        time.sleep(0.5)
    return ({"source":"fec","type":"campaign_finance","license":"FEC (public)"}, rows)

def a_fdic():
    rows=[]
    qs=[f"search=NAME:{s}" for s in SEEDS]+["filters=STALP:IL","filters=STALP:CO"]
    for q in qs:
        try: d=_json(f"https://banks.data.fdic.gov/api/institutions?{q}&limit=150&fields=NAME,CITY,STALP,ADDRESS,ZIP")
        except Exception: continue
        for r in d.get("data",[]):
            x=r.get("data",{})
            rows.append({"rid":str(x.get("ID") or r.get("id")),"entity_raw":x.get("NAME"),
              "address_raw":" ".join(v for v in [x.get("ADDRESS"),x.get("CITY"),x.get("STALP")] if v),
              "lat":None,"lon":None,"date_raw":None,"status":None,"amount":None,
              "title_raw":"FDIC-insured institution","attrs":{"city":x.get("CITY"),"state":x.get("STALP")}})
    return ({"source":"fdic","type":"financial_institution","license":"FDIC BankFind (public)"}, rows)

def a_nhtsa():
    rows=[]
    for mk,md,yr in [("HONDA","ACCORD",2019),("FORD","F-150",2020),("TOYOTA","CAMRY",2021),("TESLA","MODEL 3",2022),("JEEP","WRANGLER",2020)]:
        try: d=_json(f"https://api.nhtsa.gov/recalls/recallsByVehicle?make={mk}&model={md}&modelYear={yr}")
        except Exception: continue
        for r in d.get("results",[]):
            rows.append({"rid":r.get("NHTSACampaignNumber"),"entity_raw":r.get("Manufacturer"),
              "address_raw":None,"lat":None,"lon":None,"date_raw":r.get("ReportReceivedDate"),"status":None,"amount":None,
              "title_raw":"Vehicle recall: "+(r.get("Component","")[:40]),"attrs":{"campaign":r.get("NHTSACampaignNumber"),"summary":(r.get("Summary") or "")[:120]}})
    return ({"source":"nhtsa","type":"recall_enforcement","license":"NHTSA (public)"}, rows)

def a_openfema():
    rows=[]
    try: d=_json("https://www.fema.gov/api/open/v2/DisasterDeclarationsSummaries?"+urllib.parse.urlencode({"$top":300,"$orderby":"declarationDate desc"}))
    except Exception: return ({"source":"openfema","type":"disaster_declaration","license":"OpenFEMA (public)"}, rows)
    for r in d.get("DisasterDeclarationsSummaries",[]):
        rows.append({"rid":str(r.get("id") or r.get("femaDeclarationString")),"entity_raw":None,
          "address_raw":" ".join(x for x in [r.get("designatedArea"),r.get("state")] if x),
          "lat":None,"lon":None,"date_raw":(r.get("declarationDate") or "")[:10],"status":None,"amount":None,
          "title_raw":f"{r.get('incidentType')} — {r.get('declarationTitle')}","attrs":{"state":r.get("state"),"program":r.get("declarationType")}})
    return ({"source":"openfema","type":"disaster_declaration","license":"OpenFEMA (public)"}, rows)

ADAPTERS=[a_sec,a_nppes,a_irs990,a_epa,a_openfda,a_usaspending,a_fec,a_fdic,a_nhtsa,a_openfema]

# ================= TIER-2 NEW ADAPTERS (no-key, clean, VERIFIED LIVE 2026-07-27) =================
# Address = street+city only (state kept in attrs.state so the spine keys on it and
# base() never mis-eats a trailing state — e.g. CT collides with the CT/Court suffix).

def a_cms_hospitals():
    """CMS Hospital General Information — every US hospital (facility-level: name,
    address, ownership, rating). FACILITY data, NOT patient data. No key, CSV."""
    import csv, io
    url=("https://data.cms.gov/provider-data/api/1/metastore/schemas/dataset/items")
    meta=_json(url)
    hg=[m for m in meta if m.get("title","").strip()=="Hospital General Information"]
    if not hg: return ({"source":"cms_hospitals","type":"healthcare_facility","license":"CMS Provider Data (public facility directory)"}, [])
    dl=hg[0]["distribution"][0].get("downloadURL")
    raw=_get(dl,timeout=120).decode("utf-8","replace")
    rows=[]
    for r in list(csv.DictReader(io.StringIO(raw))):
        rows.append({"rid":r.get("Facility ID"),"entity_raw":r.get("Facility Name"),
          "address_raw":" ".join(x for x in [r.get("Address"),r.get("City/Town")] if x) or None,
          "lat":None,"lon":None,"date_raw":None,"status":r.get("Hospital overall rating"),"amount":None,
          "title_raw":"Hospital — "+(r.get("Hospital Type") or ""),
          "attrs":{"state":r.get("State"),"facility_type":r.get("Hospital Type"),
                   "ownership":r.get("Hospital Ownership"),"rating":r.get("Hospital overall rating"),
                   "county":r.get("County/Parish"),"emergency":r.get("Emergency Services")}})
    return ({"source":"cms_hospitals","type":"healthcare_facility","license":"CMS Provider Data (public facility directory)"}, rows)

def a_fda_device_estab():
    """openFDA device registration listing — FDA-registered medical-device
    establishments (manufacturers/importers) with street address. No key."""
    rows=[]; seen=set()
    for skip in (0,1000,2000,3000,4000):
        try: d=_json(f"https://api.fda.gov/device/registrationlisting.json?limit=1000&skip={skip}")
        except Exception: break
        for r in d.get("results",[]):
            reg=r.get("registration") or {}
            # one row per ESTABLISHMENT (a firm lists many products -> reg_number repeats)
            rn=reg.get("registration_number") or reg.get("fei_number")
            if not rn or rn in seen: continue
            seen.add(rn)
            rows.append({"rid":str(rn),
              "entity_raw":reg.get("name"),
              "address_raw":" ".join(x for x in [reg.get("address_line_1"),reg.get("city")] if x) or None,
              "lat":None,"lon":None,"date_raw":None,"status":reg.get("status_code"),"amount":None,
              "title_raw":"FDA device establishment — "+((r.get("establishment_type") or [""])[0]),
              "attrs":{"state":reg.get("state_code"),"reg_number":reg.get("registration_number"),
                       "fei":reg.get("fei_number"),"country":reg.get("iso_country_code"),
                       "establishment_type":", ".join(r.get("establishment_type") or [])}})
    return ({"source":"fda_device_estab","type":"device_establishment","license":"openFDA device registration (public)"}, rows)

def a_ofac_sdn():
    """OFAC SDN (sanctions) — ENTITY-level only. Sanctioned INDIVIDUALS are
    person-level -> HARD-EXCLUDED at the adapter (type='individual' dropped). No key."""
    import csv, io
    raw=_get("https://www.treasury.gov/ofac/downloads/sdn.csv",timeout=90).decode("latin-1","replace")
    cols=["ent_num","name","sdn_type","program","title","call_sign","vess_type","tonnage","grt","vess_flag","vess_owner","remarks"]
    rows=[]
    for r in csv.DictReader(io.StringIO(raw), fieldnames=cols):
        typ=(r.get("sdn_type") or "").strip()
        if typ.lower()=="individual":  # person-level -> EXCLUDE
            continue
        nm=(r.get("name") or "").strip()
        if not nm or nm=="-0-": continue
        rows.append({"rid":r.get("ent_num"),"entity_raw":nm,"address_raw":None,"lat":None,"lon":None,
          "date_raw":None,"status":None,"amount":None,"title_raw":"OFAC sanctioned entity",
          "attrs":{"sdn_type":typ or "entity","program":(r.get("program") or "").strip(),
                   "remarks":(r.get("remarks") or "")[:120]}})
    return ({"source":"ofac_sdn","type":"sanctioned_entity","license":"US Treasury OFAC SDN (public sanctions list)"}, rows)

NEW_ADAPTERS=[a_cms_hospitals,a_fda_device_estab,a_ofac_sdn]

# ================= KEYED (api.data.gov) — operator-provided key =================
def _adg_key():
    k=os.environ.get("API_DATA_GOV_KEY")
    if k: return k
    envp=os.path.join(S.ROOT,"..",".env.local")
    if os.path.exists(envp):
        for line in open(envp):
            if line.startswith("API_DATA_GOV_KEY="): return line.split("=",1)[1].strip()
    return None

def a_college_scorecard():
    """US Dept of Education College Scorecard — every US degree-granting institution
    (name, street address, geo, ownership). Institution-level, clean. api.data.gov key."""
    key=_adg_key()
    if not key: return ({"source":"college_scorecard","type":"educational_institution","license":"US Dept of Education College Scorecard (public) via api.data.gov"}, [])
    rows=[]; page=0
    fields="id,school.name,school.address,school.city,school.state,school.zip,location.lat,location.lon,school.ownership,school.school_url"
    while True:
        u=f"https://api.data.gov/ed/collegescorecard/v1/schools?api_key={key}&per_page=100&page={page}&fields={fields}"
        try: d=_json(u)
        except Exception: break
        res=d.get("results",[])
        for r in res:
            own={1:"public",2:"private nonprofit",3:"private for-profit"}.get(r.get("school.ownership"))
            rows.append({"rid":str(r.get("id")),"entity_raw":r.get("school.name"),
              "address_raw":" ".join(x for x in [r.get("school.address"),r.get("school.city")] if x) or None,
              "lat":r.get("location.lat"),"lon":r.get("location.lon"),"date_raw":None,"status":own,"amount":None,
              "title_raw":"College / university",
              "attrs":{"state":r.get("school.state"),"zip":r.get("school.zip"),"ownership":own,"url":r.get("school.school_url")}})
        if len(res)<100: break
        page+=1
    return ({"source":"college_scorecard","type":"educational_institution","license":"US Dept of Education College Scorecard (public) via api.data.gov"}, rows)

KEYED_ADAPTERS=[a_college_scorecard]

# ---------------- FRAMEWORK: gate -> quality -> entity/place key -> normalize ----------------
def normalize(rawp, source, dtype, lic):
    con=S._con()
    con.execute(f"""CREATE OR REPLACE TABLE t AS
    WITH r AS (SELECT unnest(rows) x FROM read_json('{rawp}', columns={{'rows':
      'STRUCT(rid VARCHAR, entity_raw VARCHAR, address_raw VARCHAR, lat VARCHAR, lon VARCHAR, date_raw VARCHAR, status VARCHAR, amount VARCHAR, title_raw VARCHAR, attrs VARCHAR)[]'}})),
    e AS (SELECT x.rid rid, x.entity_raw ent, x.address_raw addr, TRY_CAST(x.lat AS DOUBLE) lat,
                 TRY_CAST(x.lon AS DOUBLE) lon, x.date_raw dr, x.status st, x.amount amt, x.title_raw ttl, x.attrs attrs FROM r)
    SELECT 'federal:{source}:'||e.rid record_id, 'federal:{source}' dataset, '{dtype}' dataset_type,
      'US Federal' jurisdiction, CASE WHEN e.ent IS NOT NULL THEN 'entity' ELSE 'place' END key_type,
      coalesce(nullif(collapse(e.ttl),''),'{dtype}')||CASE WHEN e.ent IS NOT NULL THEN ' — '||collapse(e.ent)
        WHEN e.addr IS NOT NULL THEN ' — '||collapse(e.addr) ELSE '' END title,
      TRY_CAST(e.dr AS DATE) event_date, collapse(e.addr) address, base(e.addr) address_base,
      CASE WHEN upper(coalesce(e.addr,'')) LIKE '%CHICAGO%' THEN s.pin ELSE NULL END parcel, e.lat, e.lon,
      collapse(e.ent) entity_name, entkey(e.ent) entity_key, e.st status, TRY_CAST(e.amt AS DOUBLE) amount,
      e.attrs attributes, '{source}' source_dataset,
      'https://public-query/federal/{source}' source_url, '{lic}' source_license,
      CASE WHEN e.ent IS NOT NULL AND e.addr IS NOT NULL THEN 'entity+place'
           WHEN e.ent IS NOT NULL THEN 'entity_name'
           WHEN e.lat IS NOT NULL THEN 'geocoded' ELSE 'address_only' END provenance,
      CASE WHEN e.ent IS NOT NULL AND e.addr IS NOT NULL THEN 0.9 WHEN e.ent IS NOT NULL THEN 0.85 ELSE 0.7 END confidence,
      '{S.NOW}' pulled_at
    FROM e LEFT JOIN spine s ON upper(coalesce(e.addr,'')) LIKE '%CHICAGO%' AND s.b=base(e.addr)""")
    con.execute(f"COPY t TO '{S.OUT}/federal_{source}.parquet' (FORMAT PARQUET)")
    return con.execute("SELECT count(*) FROM t").fetchone()[0]

# DEFERRED tier-2 (verified keyed/bulk-only this pass — honest accounting)
DEFERRED_T2=[
 {"source":"USPTO (patents + trademarks)","reason":"PatentsView migrated to search.patentsview.org and now REQUIRES an API key (X-Api-Key); the assignment-api host no longer resolves; TSDR trademark API returns 401 without a key. Bulk red-book/assignment files are a no-key Modal candidate. Deferred (keyed)."},
 {"source":"SBA (PPP, 7(a)/504, disaster loans)","reason":"No clean no-key live JSON API surfaced (data.sba.gov CKAN/action endpoints 404). The PPP and 7(a)/504 FOIA data are official no-key BULK CSV downloads — a strong Modal candidate, not a live adapter. Deferred to bulk."},
 {"source":"FCC (broadcast/wireless licenses)","reason":"ECFS + license-view endpoints return 403 (WAF) / need an API key. Deferred (key/WAF)."},
 {"source":"FMCSA (motor carriers + safety)","reason":"QCMobile API requires a free webKey (keyed). The SAFER/Census bulk files are no-key CSV = a Modal candidate. Deferred (key for live API)."},
 {"source":"NCUA (credit unions)","reason":"No live JSON API; NCUA publishes call-report BULK downloads. Modal candidate. Deferred to bulk."},
 {"source":"FAA (aircraft registry)","reason":"The releasable aircraft database is a no-key BULK ZIP of CSVs, not a per-query JSON API. Modal candidate. Deferred to bulk."},
 {"source":"SAM.gov (entities/exclusions)","reason":"Requires an api.sam.gov key. Deferred (keyed)."},
]

def run(adapters=ADAPTERS, manifest_name="federal_manifest.json", rebuild=True):
    manifest=[]
    for adapter in adapters:
        try: meta,rows=adapter()
        except Exception as ex: print("  ADAPTER FAIL",adapter.__name__,str(ex)[:60]); continue
        src=meta["source"]
        # COMPLIANCE GATE (all business/entity/facility = CLEAN, but run it)
        fieldkeys=list(rows[0]["attrs"].keys()) if rows else []
        v,why=S.compliance(meta["type"],meta["type"],[],fieldkeys)
        if v!="accept":
            manifest.append({"source":src,"ingested":0,"note":f"compliance {v}: {why}"}); print(f"  GATED {src}: {v}"); continue
        # QUALITY GATE: keep records with an entity or a place key
        good=[r for r in rows if r.get("entity_raw") or r.get("address_raw") or (r.get("lat") and r.get("lon"))]
        if not good:
            manifest.append({"source":src,"ingested":0,"note":"quality: no keyed records"}); continue
        for r in good: r["attrs"]=json.dumps(r.get("attrs") or {}, default=str)
        rawp=f"{RAW}/{src}.json"; json.dump({"rows":good},open(rawp,"w"))
        n=normalize(rawp, src, meta["type"], meta["license"])
        with_addr=sum(1 for r in good if r.get("address_raw"))
        manifest.append({"source":src,"type":meta["type"],"license":meta["license"],
                         "ingested":n,"pulled":len(rows),"with_address":with_addr})
        print(f"  {src:16} {meta['type']:22} kept {n}/{len(rows)} (addr {with_addr})")
    out=manifest
    if manifest_name=="federal_tier2_manifest.json":
        out={"generated":S.NOW,"ingested":[m for m in manifest if m.get("ingested",0)>0],
             "gated":[m for m in manifest if m.get("ingested",0)==0],"deferred":DEFERRED_T2}
    json.dump(out,open(f"{S.MAN}/{manifest_name}","w"),indent=1)
    if rebuild: S.rebuild_store()

if __name__=="__main__":
    import sys
    if len(sys.argv)>1 and sys.argv[1]=="new":
        run(NEW_ADAPTERS, "federal_tier2_manifest.json")
    elif len(sys.argv)>1 and sys.argv[1]=="keyed":
        run(KEYED_ADAPTERS, "federal_keyed_manifest.json")
    else:
        run()
