#!/usr/bin/env python3
"""
Public-Query ingest: pull 5 clean public datasets, normalize into ONE unified
record schema, join place-keyed records to the parcel spine (read-only from the
lake), stamp source lineage + confidence on every record. Writes parquet to
public-query/data/records/. Prototype: bounded recent samples, not full history.
"""
import os, sys, json, time, datetime, urllib.request, urllib.parse
import duckdb

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)                      # public-query/
LAKE = os.path.join(ROOT, "..", "data", "lake")   # read-only source of parcel spine
RAW  = os.path.join(ROOT, "data", "raw")
OUT  = os.path.join(ROOT, "data", "records")
os.makedirs(RAW, exist_ok=True); os.makedirs(OUT, exist_ok=True)
NOW = datetime.datetime.utcnow().isoformat() + "Z"

def socrata(domain, ds, cap, order=":id DESC"):
    rows=[]; off=0; page=min(cap,20000)
    while len(rows)<cap:
        p={"$limit":page,"$offset":off,"$order":order}
        url=f"https://{domain}/resource/{ds}.json?"+urllib.parse.urlencode(p)
        try:
            with urllib.request.urlopen(url,timeout=90) as r: d=json.load(r)
        except Exception as e: print("  fetch err",ds,e); break
        rows+=d
        if len(d)<page: break
        off+=page; time.sleep(0.15)
    return rows[:cap]

def usaspending(cap):
    out=[]; page=1
    while len(out)<cap:
        body={"filters":{"award_type_codes":["A","B","C","D"],
              "time_period":[{"start_date":"2024-01-01","end_date":"2025-12-31"}]},
              "fields":["Award ID","Recipient Name","Award Amount","Awarding Agency",
                        "Place of Performance State Code","Start Date"],
              "limit":100,"page":page,"sort":"Award Amount","order":"desc"}
        req=urllib.request.Request("https://api.usaspending.gov/api/v2/search/spending_by_award/",
            data=json.dumps(body).encode(), headers={"Content-Type":"application/json"})
        try:
            with urllib.request.urlopen(req,timeout=90) as r: d=json.load(r)
        except Exception as e: print("  usaspending err",e); break
        res=d.get("results",[]); out+=res
        if len(res)<100: break
        page+=1; time.sleep(0.2)
    return out[:cap]

def dump(name, rows):
    p=os.path.join(RAW,name+".json"); json.dump(rows,open(p,"w"))
    print(f"  {name}: {len(rows)} raw"); return p

# ---------- fetch ----------
print("Fetching (bounded recent samples)...")
CAP=20000
paths={
 "chi_permits": dump("chi_permits", socrata("data.cityofchicago.org","ydr8-5enu",CAP)),
 "chi_food":    dump("chi_food",    socrata("data.cityofchicago.org","4ijn-s7e5",CAP)),
 "chi_bizlic":  dump("chi_bizlic",  socrata("data.cityofchicago.org","r5kz-chrr",CAP)),
 "chi_311":     dump("chi_311",     socrata("data.cityofchicago.org","v6vf-nfxy",CAP)),
 "usaspending": dump("usaspending", usaspending(5000)),
}

# ---------- normalize (duckdb) ----------
con=duckdb.connect()
con.execute("""
CREATE MACRO collapse(x) AS regexp_replace(upper(trim(x)),'\\s+',' ','g');
CREATE MACRO stdsuf(x) AS
  regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(x,
  '\\bAVENUE\\b','AVE'),'\\bSTREET\\b','ST'),'\\bBOULEVARD\\b','BLVD'),'\\bDRIVE\\b','DR'),'\\bROAD\\b','RD'),
  '\\bPLACE\\b','PL'),'\\bCOURT\\b','CT'),'\\bPARKWAY\\b','PKWY'),'\\bTERRACE\\b','TER');
CREATE MACRO base(x) AS coalesce(nullif(regexp_extract(stdsuf(collapse(x)),
  '^(.*\\s(?:ST|AVE|AV|BLVD|DR|RD|PL|CT|LN|PKWY|TER|WAY|HWY|SQ|PLZ|CIR|XING|ROW|PATH|PT|TRL|WALK))(?:\\s|$)',1),''),
  stdsuf(collapse(x)));
CREATE MACRO entkey(x) AS regexp_replace(regexp_replace(collapse(x),
  '[.,]',''),'\\b(LLC|L L C|INC|INCORPORATED|CORP|CORPORATION|CO|LP|LLP|LTD|COMPANY)\\b$','');
""")

# Parcel spine: base_addr -> a PIN, Chicago only (read-only from the lake)
con.execute(f"""
CREATE TABLE spine AS
SELECT base(situs_addr) AS b, any_value(parcel) AS pin
FROM read_parquet('{LAKE}/parcels/IL/Cook.parquet')
WHERE upper(situs_city)='CHICAGO' AND situs_addr IS NOT NULL
GROUP BY 1;
""")
print("spine base->pin:", con.execute("SELECT count(*) FROM spine").fetchone()[0])

UNIFIED_COLS = ["record_id","dataset","dataset_type","jurisdiction","key_type","title",
 "event_date","address","address_base","parcel","lat","lon","entity_name","entity_key",
 "status","amount","attributes","source_dataset","source_url","source_license",
 "provenance","confidence","pulled_at"]

def write(ds, sql):
    con.execute(f"CREATE OR REPLACE TABLE t AS {sql}")
    con.execute(f"COPY t TO '{OUT}/{ds}.parquet' (FORMAT PARQUET)")
    n=con.execute("SELECT count(*) FROM t").fetchone()[0]
    keyed=con.execute("SELECT count(*) FROM t WHERE parcel IS NOT NULL").fetchone()[0]
    print(f"  {ds}: {n} records, {keyed} spine-joined")

L_CHI="City of Chicago Open Data (open, no FCRA/screening use)"
def place_join(addr_expr):  # returns (parcel, provenance, confidence) join snippet handled in SQL
    return addr_expr

# chi_permits (PLACE)
write("chi_permits", f"""
SELECT 'chi_permits:'||r.id record_id, 'chi_building_permits' dataset, 'building_permit' dataset_type,
 'Chicago, IL' jurisdiction, 'place' key_type,
 coalesce(r.permit_type,'Permit')||' — '||collapse(concat_ws(' ',r.street_number,r.street_direction,r.street_name)) title,
 TRY_CAST(r.issue_date AS DATE) event_date,
 collapse(concat_ws(' ',r.street_number,r.street_direction,r.street_name)) address,
 base(concat_ws(' ',r.street_number,r.street_direction,r.street_name)) address_base,
 s.pin parcel, TRY_CAST(r.latitude AS DOUBLE) lat, TRY_CAST(r.longitude AS DOUBLE) lon,
 NULL entity_name, NULL entity_key, r.permit_type status, TRY_CAST(r.reported_cost AS DOUBLE) amount,
 to_json({{'permit_type':r.permit_type,'work_description':r.work_description,'reported_cost':r.reported_cost}}) attributes,
 'ydr8-5enu' source_dataset, 'https://data.cityofchicago.org/d/ydr8-5enu' source_url, '{L_CHI}' source_license,
 CASE WHEN s.pin IS NOT NULL THEN 'parcel_join' ELSE 'address_only' END provenance,
 CASE WHEN s.pin IS NOT NULL THEN 0.95 ELSE 0.6 END confidence, '{NOW}' pulled_at
FROM read_json_auto('{paths['chi_permits']}') r
LEFT JOIN spine s ON s.b = base(concat_ws(' ',r.street_number,r.street_direction,r.street_name))
""")

# chi_food (PLACE + ENTITY)
write("chi_food", f"""
SELECT 'chi_food:'||r.inspection_id record_id, 'chi_food_inspections' dataset, 'food_inspection' dataset_type,
 'Chicago, IL' jurisdiction, 'place' key_type,
 coalesce(r.dba_name,'Facility')||' — inspection: '||coalesce(r.results,'') title,
 TRY_CAST(r.inspection_date AS DATE) event_date,
 collapse(r.address) address, base(r.address) address_base,
 s.pin parcel, TRY_CAST(r.latitude AS DOUBLE) lat, TRY_CAST(r.longitude AS DOUBLE) lon,
 collapse(r.dba_name) entity_name, entkey(r.dba_name) entity_key, r.results status, NULL amount,
 to_json({{'risk':r.risk,'inspection_type':r.inspection_type,'results':r.results,'license':r.license_,'facility':r.aka_name}}) attributes,
 '4ijn-s7e5' source_dataset, 'https://data.cityofchicago.org/d/4ijn-s7e5' source_url, '{L_CHI}' source_license,
 CASE WHEN s.pin IS NOT NULL THEN 'parcel_join' ELSE 'address_only' END provenance,
 CASE WHEN s.pin IS NOT NULL THEN 0.95 ELSE 0.6 END confidence, '{NOW}' pulled_at
FROM read_json_auto('{paths['chi_food']}') r
LEFT JOIN spine s ON s.b = base(r.address)
""")

# chi_bizlic (ENTITY, also place-joined for cross-queries)
write("chi_bizlic", f"""
SELECT 'chi_bizlic:'||r.id record_id, 'chi_business_licenses' dataset, 'business_license' dataset_type,
 'Chicago, IL' jurisdiction, 'entity' key_type,
 coalesce(r.doing_business_as_name,r.legal_name)||' — '||coalesce(r.license_description,'license') title,
 TRY_CAST(r.date_issued AS DATE) event_date,
 collapse(r.address) address, base(r.address) address_base,
 s.pin parcel, TRY_CAST(r.latitude AS DOUBLE) lat, TRY_CAST(r.longitude AS DOUBLE) lon,
 collapse(r.legal_name) entity_name, entkey(r.legal_name) entity_key, r.license_status status, NULL amount,
 to_json({{'license_number':r.license_number,'license_description':r.license_description,'dba':r.doing_business_as_name,'business_activity':r.business_activity}}) attributes,
 'r5kz-chrr' source_dataset, 'https://data.cityofchicago.org/d/r5kz-chrr' source_url, '{L_CHI}' source_license,
 CASE WHEN s.pin IS NOT NULL THEN 'entity+parcel' ELSE 'entity_name' END provenance,
 0.9 confidence, '{NOW}' pulled_at
FROM read_json_auto('{paths['chi_bizlic']}') r
LEFT JOIN spine s ON s.b = base(r.address)
""")

# chi_311 (PLACE)
write("chi_311", f"""
SELECT 'chi_311:'||r.sr_number record_id, 'chi_311_service_requests' dataset, 'service_request' dataset_type,
 'Chicago, IL' jurisdiction, 'place' key_type,
 coalesce(r.sr_type,'Service request')||' — '||collapse(concat_ws(' ',r.street_number,r.street_direction,r.street_name,r.street_type)) title,
 TRY_CAST(r.created_date AS DATE) event_date,
 collapse(concat_ws(' ',r.street_number,r.street_direction,r.street_name,r.street_type)) address,
 base(concat_ws(' ',r.street_number,r.street_direction,r.street_name,r.street_type)) address_base,
 s.pin parcel, TRY_CAST(r.latitude AS DOUBLE) lat, TRY_CAST(r.longitude AS DOUBLE) lon,
 NULL entity_name, NULL entity_key, r.status status, NULL amount,
 to_json({{'sr_type':r.sr_type,'sr_number':r.sr_number,'status':r.status,'owner_department':r.owner_department}}) attributes,
 'v6vf-nfxy' source_dataset, 'https://data.cityofchicago.org/d/v6vf-nfxy' source_url, '{L_CHI}' source_license,
 CASE WHEN s.pin IS NOT NULL THEN 'parcel_join' ELSE 'address_only' END provenance,
 CASE WHEN s.pin IS NOT NULL THEN 0.95 ELSE 0.6 END confidence, '{NOW}' pulled_at
FROM read_json_auto('{paths['chi_311']}') r
LEFT JOIN spine s ON s.b = base(concat_ws(' ',r.street_number,r.street_direction,r.street_name,r.street_type))
""")

# usaspending (ENTITY, federal)
write("usaspending", f"""
SELECT 'usaspending:'||r.generated_internal_id record_id, 'usaspending_federal_awards' dataset, 'federal_award' dataset_type,
 'US Federal' jurisdiction, 'entity' key_type,
 'Federal award to '||r."Recipient Name"||' — '||r."Awarding Agency" title,
 TRY_CAST(r."Start Date" AS DATE) event_date,
 NULL address, NULL address_base, NULL parcel, NULL lat, NULL lon,
 collapse(r."Recipient Name") entity_name, entkey(r."Recipient Name") entity_key,
 NULL status, TRY_CAST(r."Award Amount" AS DOUBLE) amount,
 to_json({{'award_id':r."Award ID",'awarding_agency':r."Awarding Agency",'pop_state':r."Place of Performance State Code"}}) attributes,
 'usaspending-award-v2' source_dataset, 'https://api.usaspending.gov' source_url,
 'USASpending.gov (federal, public domain)' source_license,
 'entity_name' provenance, 1.0 confidence, '{NOW}' pulled_at
FROM read_json_auto('{paths['usaspending']}') r
""")

# combined view file for the store
con.execute(f"""
COPY (SELECT * FROM read_parquet('{OUT}/*.parquet')) TO '{OUT}/../records.parquet' (FORMAT PARQUET);
""")
tot=con.execute(f"SELECT count(*) FROM read_parquet('{OUT}/../records.parquet')").fetchone()[0]
print(f"\\nUNIFIED STORE: {tot} records across {len(paths)} datasets -> data/records.parquet")
