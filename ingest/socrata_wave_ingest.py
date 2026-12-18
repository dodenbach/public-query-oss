#!/usr/bin/env python3
"""
LOCAL wave ingest (no Modal) — pull a bounded wave of net-new Socrata candidates
via SODA HTTP, apply the same key-field quality gate the connector uses, and write
CANON-schema staged parquet to a SEPARATE wave dir (data/records_wave1) so nothing
touches the live lake until a person-leak audit passes.

Non-Chicago by construction (new jurisdictions), so parcel is always NULL — we skip
the connector's Cook-County spine join for speed and keep the exact CANON columns.

Usage: socrata_wave_ingest.py [N]   N = max datasets (default: all new-jurisdiction)
"""
import os, sys, re, json, time, ssl, urllib.request, urllib.parse
from concurrent.futures import ThreadPoolExecutor
import duckdb
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import socrata_connector as S

_CTX = ssl.create_default_context(); _CTX.check_hostname = False; _CTX.verify_mode = ssl.CERT_NONE
ROOT = S.ROOT
OUT = os.path.join(ROOT, "data", "records_wave1"); os.makedirs(OUT, exist_ok=True)
MAN = S.MAN
SAMPLE = 3000
NOW = "2026-08-12T00:00:00Z"

CANON = ["record_id","dataset","dataset_type","jurisdiction","key_type","title","event_date","address",
 "address_base","parcel","lat","lon","entity_name","entity_key","status","amount","attributes",
 "source_dataset","source_url","source_license","provenance","confidence","pulled_at"]


def soda_pull(dom, ds, cap):
    rows, off, page = [], 0, min(cap, 2000)
    while len(rows) < cap:
        u = f"https://{dom}/resource/{ds}.json?" + urllib.parse.urlencode({"$limit": page, "$offset": off})
        try:
            with urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent":"pq"}),
                                        timeout=60, context=_CTX) as r:
                d = json.load(r)
        except Exception:
            break
        rows += d
        if len(d) < page:
            break
        off += page; time.sleep(0.05)
    return rows[:cap]


def g(row, col): return row.get(col) if col else None
def compose_addr(row, parts):
    if not parts: return None
    vals = [g(row, p) for p in sum([q if isinstance(q, list) else [q] for q in parts], [])]
    return " ".join(str(x) for x in vals if x) or None


def ingest_one(c):
    dom, ds, m = c["domain"], c["id"], c["mapping"]
    meta = S.base_meta(c)
    rows = soda_pull(dom, ds, SAMPLE)
    if not rows:
        return {**meta, "ingested": 0, "note": "empty pull"}
    mapped = []
    for r in rows:
        addr = g(r, m.get("address")) or compose_addr(r, m.get("street_parts"))
        ent, lat, lon = g(r, m.get("entity")), g(r, m.get("lat")), g(r, m.get("lon"))
        if c["key_type"] == "place" and not (addr or (lat and lon)): continue
        if c["key_type"] == "entity" and not ent: continue
        mapped.append({"rid": f"{r.get(':id') or len(mapped)}", "addr": addr, "lat": lat, "lon": lon,
                       "ent": ent, "dr": g(r, m.get("date")), "status": g(r, m.get("status")),
                       "amt": g(r, m.get("amount")), "ttl": g(r, m.get("title"))})
    kept = len(mapped)
    if kept < 0.30 * len(rows):
        return {**meta, "ingested": 0, "note": f"QUALITY REJECT: {kept}/{len(rows)} had key fields"}
    # normalize -> CANON parquet (no spine; parcel NULL). Build straight from the
    # mapped list passed as a JSON param — no temp file.
    con = duckdb.connect()
    con.execute(r"""
      CREATE OR REPLACE MACRO collapse(x) AS regexp_replace(upper(trim(x)),'\s+',' ','g');
      -- base()/stdsuf MUST match server/store.py byte-for-byte: the /address serve lookup compares the STORED
      -- address_base (written here) against store.py's OWN base() at query time, so a divergent base() here makes
      -- every record this adapter writes silently unreachable via /address (2026-08-28 serve-defect fix). This
      -- adapter previously used a 4-suffix stdsuf + NO extraction, which drifted from store's 9-suffix + extraction.
      CREATE OR REPLACE MACRO stdsuf(x) AS
        regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(x,
        '\bAVENUE\b','AVE'),'\bSTREET\b','ST'),'\bBOULEVARD\b','BLVD'),'\bDRIVE\b','DR'),'\bROAD\b','RD'),
        '\bPLACE\b','PL'),'\bCOURT\b','CT'),'\bPARKWAY\b','PKWY'),'\bTERRACE\b','TER');
      CREATE OR REPLACE MACRO base(x) AS coalesce(nullif(regexp_extract(stdsuf(collapse(x)),
        '^(.*\s(?:ST|AVE|AV|BLVD|DR|RD|PL|CT|LN|PKWY|TER|WAY|HWY|SQ|PLZ|CIR|XING|ROW|PATH|PT|TRL|WALK))(?:\s|$)',1),''),
        stdsuf(collapse(x)));
      CREATE OR REPLACE MACRO entkey(x) AS regexp_replace(regexp_replace(collapse(x),'[.,]',''),'\b(LLC|INC|CORP|CO|LP|LLP|LTD|COMPANY)\b$','');
    """)
    dt, jur = meta["dataset_type"], meta["jurisdiction"]
    con.execute(f"""CREATE OR REPLACE TABLE t AS
      WITH e AS (
        SELECT x.rid rid, x.addr addr, TRY_CAST(x.lat AS DOUBLE) lat, TRY_CAST(x.lon AS DOUBLE) lon,
               x.ent ent, x.dr dr, x.status status, x.amt amt, x.ttl ttl
        FROM (SELECT unnest(from_json(?::JSON,
              '[{{"rid":"VARCHAR","addr":"VARCHAR","lat":"VARCHAR","lon":"VARCHAR","ent":"VARCHAR","dr":"VARCHAR","status":"VARCHAR","amt":"VARCHAR","ttl":"VARCHAR"}}]')) x))
      SELECT '{meta['dataset']}'||':'||e.rid record_id, '{meta['dataset']}' dataset, '{dt}' dataset_type,
        '{jur}' jurisdiction, '{c['key_type']}' key_type,
        coalesce(nullif(collapse(e.ttl),''),'{dt}')||CASE WHEN e.addr IS NOT NULL THEN ' - '||collapse(e.addr)
          WHEN e.ent IS NOT NULL THEN ' - '||collapse(e.ent) ELSE '' END title,
        TRY_CAST(e.dr AS DATE) event_date, collapse(e.addr) address, base(e.addr) address_base,
        NULL::VARCHAR parcel, e.lat, e.lon, collapse(e.ent) entity_name, entkey(e.ent) entity_key,
        e.status status, TRY_CAST(e.amt AS DOUBLE) amount, NULL::VARCHAR attributes,
        '{meta['source_dataset']}' source_dataset, '{meta['source_url']}' source_url,
        '{meta['source_license'].replace(chr(39),chr(32))}' source_license,
        CASE WHEN e.lat IS NOT NULL AND e.lon IS NOT NULL THEN 'geocoded'
             WHEN e.addr IS NOT NULL THEN 'address_only' ELSE 'entity_name' END provenance,
        CAST(CASE WHEN e.lat IS NOT NULL AND e.lon IS NOT NULL THEN 0.8 ELSE 0.6 END AS DECIMAL(3,2)) confidence,
        '{NOW}' pulled_at
      FROM e""", [json.dumps(mapped)])
    safe = re.sub(r'[^A-Za-z0-9]', '_', meta["dataset"])
    con.execute(f"COPY (SELECT * FROM t) TO '{OUT}/soc_{safe}.parquet' (FORMAT PARQUET)")
    con.close()
    return {**meta, "ingested": kept, "pulled": len(rows)}


def main():
    cands = json.load(open(os.path.join(MAN, "socrata_netnew_final.json")))
    served_domains = set()
    for r in json.load(open(os.path.join(ROOT, "data", "dataset_summary.json"))):
        if isinstance(r, list) and r and ':' in str(r[0]):
            served_domains.add(str(r[0]).split(':')[0])
    wave = [c for c in cands if c["domain"] not in served_domains]   # genuinely-new jurisdictions
    if len(sys.argv) > 1:
        wave = wave[:int(sys.argv[1])]
    print(f"WAVE: {len(wave)} candidates in {len(set(c['domain'] for c in wave))} new jurisdictions (SAMPLE={SAMPLE}/ds)")
    res = list(ThreadPoolExecutor(max_workers=8).map(ingest_one, wave))
    ok = [r for r in res if r.get("ingested", 0) > 0]
    json.dump(res, open(os.path.join(MAN, "wave1_manifest.json"), "w"), indent=1)
    from collections import Counter
    tot = sum(r["ingested"] for r in ok)
    print(f"\nINGESTED OK: {len(ok)}/{len(wave)} datasets | {tot:,} staged rows")
    print("rejected/empty:", Counter(r.get("note","?").split(":")[0] for r in res if r.get("ingested",0)==0))
    print("ok by type:", dict(Counter(r["dataset_type"] for r in ok)))
    print("ok jurisdictions:", len(set(r["jurisdiction"] for r in ok)))


if __name__ == "__main__":
    main()
