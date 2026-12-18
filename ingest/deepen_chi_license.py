#!/usr/bin/env python3
"""
DEPTH: deepen Chicago business_license from the 20k seed sample toward full
(data.cityofchicago.org r5kz-chrr, ~1.2M active licenses). Reuses the seed's exact
schema (dataset=chi_business_licenses, business_license type, entity_key from legal
name, address -> parcel spine). Overwrites OUT/chi_bizlic.parquet so there's no dup.
Proven PPP-linker (LA PALAPA). Deep sample this pass; full = a Modal Socrata-bulk job.

Usage: python deepen_chi_license.py [cap]     (default 500000)
"""
import os, sys, json, time, urllib.request, urllib.parse
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import socrata_connector as S

CAP = int(sys.argv[1]) if len(sys.argv) > 1 else 500000
DS = "r5kz-chrr"; DOM = "data.cityofchicago.org"
OUTF = os.path.join(S.OUT, "chi_bizlic.parquet")

def pull(cap):
    rows = []; off = 0; page = 20000
    while len(rows) < cap:
        p = {"$limit": min(page, cap - len(rows)), "$offset": off, "$order": ":id"}
        u = f"https://{DOM}/resource/{DS}.json?" + urllib.parse.urlencode(p)
        try:
            with urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "public-query research"}), timeout=120) as r:
                d = json.load(r)
        except Exception as e:
            print("  fetch err", str(e)[:60]); break
        rows += d
        if len(d) < p["$limit"]: break
        off += len(d); time.sleep(0.1)
        if len(rows) % 100000 == 0: print(f"  ...{len(rows):,}", flush=True)
    return rows[:cap]

def main():
    print(f"deepening Chicago business_license -> up to {CAP:,} ...", flush=True)
    rows = pull(CAP)
    rawp = os.path.join(S.RAW, "chi_bizlic_deep.json"); json.dump(rows, open(rawp, "w"))
    print(f"  pulled {len(rows):,} raw", flush=True)
    con = S._con()  # macros + Chicago spine
    con.execute(f"""CREATE OR REPLACE TABLE t AS
      SELECT 'chi_bizlic:'||r.id record_id, 'chi_business_licenses' dataset, 'business_license' dataset_type,
        'Chicago, IL' jurisdiction, 'entity' key_type,
        collapse(coalesce(r.doing_business_as_name,r.legal_name))||' — '||coalesce(collapse(r.license_description),'LICENSE') title,
        TRY_CAST(r.date_issued AS DATE) event_date,
        collapse(r.address) address, base(r.address) address_base,
        s.pin parcel, TRY_CAST(r.latitude AS DOUBLE) lat, TRY_CAST(r.longitude AS DOUBLE) lon,
        collapse(r.legal_name) entity_name, entkey(r.legal_name) entity_key, r.license_status status, NULL::DOUBLE amount,
        to_json({{'license_number':r.license_number,'license_description':r.license_description,
                  'dba':r.doing_business_as_name,'business_activity':r.business_activity}}) attributes,
        'r5kz-chrr' source_dataset, 'https://data.cityofchicago.org/d/r5kz-chrr' source_url,
        'City of Chicago (public open data)' source_license,
        CASE WHEN s.pin IS NOT NULL THEN 'entity+parcel' ELSE 'entity_name' END provenance,
        0.9 confidence, '{S.NOW}' pulled_at
      FROM read_json_auto('{rawp}') r
      LEFT JOIN spine s ON s.b = base(r.address)
      WHERE r.legal_name IS NOT NULL""")
    con.execute(f"COPY t TO '{OUTF}' (FORMAT PARQUET)")
    n = con.execute("SELECT count(*) FROM t").fetchone()[0]
    print(f"  wrote {OUTF}: {n:,} records", flush=True)
    S.rebuild_store()

if __name__ == "__main__":
    main()
