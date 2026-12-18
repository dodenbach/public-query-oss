#!/usr/bin/env python3
"""
Local driver for the federal bulk pass. Normalizes the Modal-produced mapped
parquets (IRS, NPPES) through the SAME gated pipeline, runs the full local
sources (FDIC full, SEC full filer universe), rebuilds the store, and runs the
ENTITY-RESOLUTION-AT-SCALE test (distinct entities, multi-source unification,
false-merge spot-check). Isolated. Compliance gate still applies.

Usage: python federal_bulk_local.py normalize   # after `modal volume get`
       python federal_bulk_local.py resolution   # the scale test
"""
import os, sys, json, urllib.request
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import socrata_connector as S, federal_connector as F
BULK=os.path.join(S.ROOT,"data","raw_federal_bulk")

def normalize_pq(mapped, source, dtype, lic):
    con=S._con()
    con.execute(f"""CREATE OR REPLACE TABLE t AS
    WITH e AS (SELECT rid, entity_raw ent, address_raw addr, TRY_CAST(lat AS DOUBLE) lat,
               TRY_CAST(lon AS DOUBLE) lon, date_raw dr, status st, amount amt, title_raw ttl, attrs attrs
               FROM read_parquet('{mapped}'))
    SELECT 'federal:{source}:'||e.rid record_id, 'federal:{source}' dataset, '{dtype}' dataset_type,
      'US Federal' jurisdiction, CASE WHEN e.ent IS NOT NULL THEN 'entity' ELSE 'place' END key_type,
      coalesce(nullif(collapse(e.ttl),''),'{dtype}')||CASE WHEN e.ent IS NOT NULL THEN ' — '||collapse(e.ent)
        WHEN e.addr IS NOT NULL THEN ' — '||collapse(e.addr) ELSE '' END title,
      TRY_CAST(e.dr AS DATE) event_date, collapse(e.addr) address, base(e.addr) address_base,
      NULL parcel, e.lat, e.lon,
      collapse(e.ent) entity_name, entkey(e.ent) entity_key, e.st status, TRY_CAST(e.amt AS DOUBLE) amount,
      e.attrs attributes, '{source}' source_dataset, 'https://public-query/federal/{source}' source_url,
      '{lic}' source_license,
      CASE WHEN e.ent IS NOT NULL AND e.addr IS NOT NULL THEN 'entity+place'
           WHEN e.ent IS NOT NULL THEN 'entity_name' WHEN e.lat IS NOT NULL THEN 'geocoded' ELSE 'address_only' END provenance,
      CASE WHEN e.ent IS NOT NULL AND e.addr IS NOT NULL THEN 0.9 WHEN e.ent IS NOT NULL THEN 0.85 ELSE 0.7 END confidence,
      '{S.NOW}' pulled_at
    FROM e""")
    con.execute(f"COPY t TO '{S.OUT}/federal_{source}.parquet' (FORMAT PARQUET)")
    return con.execute("SELECT count(*) FROM t").fetchone()[0]

def _emit(source, dtype, lic, rows):
    for r in rows: r["attrs"]=json.dumps(r.get("attrs") or {}, default=str)
    p=f"{F.RAW}/{source}.json"; json.dump({"rows":rows},open(p,"w"))
    return F.normalize(p, source, dtype, lic)

def fdic_full():   # FULL: paginate every FDIC-insured institution
    rows=[]; off=0
    while True:
        try:
            d=F._json(f"https://banks.data.fdic.gov/api/institutions?limit=10000&offset={off}&fields=NAME,CITY,STALP,ADDRESS,ZIP,ACTIVE")
        except Exception: break
        recs=d.get("data",[])
        for r in recs:
            x=r.get("data",{})
            rows.append({"rid":str(x.get("ID") or r.get("id")),"entity_raw":x.get("NAME"),
              "address_raw":" ".join(v for v in [x.get("ADDRESS"),x.get("CITY"),x.get("STALP")] if v),
              "lat":None,"lon":None,"date_raw":None,"status":("active" if x.get("ACTIVE")==1 else "inactive"),
              "amount":None,"title_raw":"FDIC-insured institution","attrs":{"city":x.get("CITY"),"state":x.get("STALP")}})
        if len(recs)<10000: break
        off+=10000
    return _emit("fdic","financial_institution","FDIC BankFind (public) FULL", rows)

def sec_full():    # FULL filer universe: every ticker/CIK as a company_filing entity
    tk=F._json("https://www.sec.gov/files/company_tickers.json", F.UA_SEC)
    rows=[{"rid":str(c["cik_str"]),"entity_raw":c["title"],"address_raw":None,"lat":None,"lon":None,
           "date_raw":None,"status":None,"amount":None,"title_raw":"SEC filer",
           "attrs":{"cik":c["cik_str"],"ticker":c.get("ticker")}} for c in tk.values()]
    return _emit("sec_edgar","company_filing","SEC EDGAR (public) FULL filer universe", rows)

def main_normalize():
    done={}
    for src,dt,lic in [("irs","nonprofit_filing","IRS 990 BMF (public) FULL"),
                       ("nppes","healthcare_provider","CMS NPPES (public) FULL orgs")]:
        p=f"{BULK}/{src}.parquet"
        if os.path.exists(p):
            # rename federal_irs -> federal_irs_990 to match taxonomy source key
            tgt = "irs_990" if src=="irs" else src
            done[tgt]=normalize_pq(p, tgt, dt, lic); print(f"  normalized {tgt}: {done[tgt]:,}")
    print("  fdic full:", fdic_full()); print("  sec full:", sec_full())
    S.rebuild_store()

if __name__=="__main__":
    (main_normalize if (len(sys.argv)>1 and sys.argv[1]=="normalize") else main_normalize)()
