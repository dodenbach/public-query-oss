#!/usr/bin/env python3
"""
USASpending FULL-HISTORY pull (Part 1 of the ENRICH THE CORE pass) — runs LOCALLY
because USASpending blocks Modal datacenter IPs; the resulting CANON parquets are
pushed to the Modal volume with `modal volume put`.

Expands the windowed ~285 contract + ~2,500 assistance SAMPLES toward full award
history for BUSINESS recipients, UEI-keyed (100% auto-attach to the canonical
entity via the SAM/UEI path), and RETAINS the award DATE on every record so the
graph gains a time axis — a per-entity award TIMELINE, not just the latest award.

BOUND (honest): the search endpoint caps any single filter at 10,000 retrievable
rows (page*limit<=10k), so we partition by DISJOINT award-amount buckets over a
wide window (FY2008-2025). Large-award buckets (>= $10M) are covered in full; the
smaller high-volume buckets ($1-5M) hit the 10k cap and are reported as capped.
Awards below $1M are LEFT for a later bulk-download pass (documented). Dedup is by
Award ID (an award has one amount -> one bucket -> no cross-bucket dups).

COMPLIANCE: recipients kept only with a UEI (individuals have none) AND a real org
name (MULTIPLE RECIPIENTS / REDACTED-PII / INDIVIDUAL dropped). Public US-gov data.

Run:  .venv/bin/python ingest/usaspending_history_local.py contracts
      .venv/bin/python ingest/usaspending_history_local.py assistance
      # then: modal volume put pq-federal-bulk data/raw_federal_bulk/gov_usaspending_contracts.parquet pq_spine/../gov_usaspending_contracts.parquet
"""
import os, sys, json, time, datetime, urllib.request
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import socrata_connector as S
import duckdb

OUT = os.path.join(S.ROOT, "data", "raw_federal_bulk"); os.makedirs(OUT, exist_ok=True)
API = "https://api.usaspending.gov/api/v2/search/spending_by_award/"
UA = {"User-Agent": "public-query research", "Content-Type": "application/json"}
WINDOW = [{"start_date": "2007-10-01", "end_date": "2025-09-30"}]   # ~FY2008-2025

# disjoint amount buckets (lower inclusive, upper exclusive) — cover the high-value tail
BUCKETS = [(100_000_000, None), (50_000_000, 100_000_000), (20_000_000, 50_000_000),
           (10_000_000, 20_000_000), (5_000_000, 10_000_000), (2_000_000, 5_000_000),
           (1_000_000, 2_000_000)]

GROUPS = {
  "contracts":  {"codes": ["A", "B", "C", "D"], "dataset": "gov:usaspending_contracts",
                 "dtype": "federal_contract", "extra": "naics_code",
                 "lic": "USASpending.gov contracts (public)"},
  "assistance": {"codes": ["02", "03", "04", "05"], "dataset": "gov:usaspending_assistance",
                 "dtype": "federal_assistance", "extra": "Assistance Listing",
                 "lic": "USASpending.gov assistance (public)"},
}
BAD = ("MULTIPLE RECIPIENTS", "REDACTED", "MISCELLANEOUS", "INDIVIDUAL", "N/A", "NONE", "UNKNOWN")


def _post(body, tries=8):
    for i in range(tries):
        try:
            req = urllib.request.Request(API, data=json.dumps(body).encode(), headers=UA)
            with urllib.request.urlopen(req, timeout=120) as r:
                return json.loads(r.read().decode("utf-8", "replace"))
        except Exception as e:
            if i == tries - 1:
                print(f"    POST fail: {str(e)[:80]}", flush=True)
            time.sleep(2 + i * 2)
    return None


def pull_group(gname):
    g = GROUPS[gname]
    fields = ["Award ID", "Recipient Name", "Recipient UEI", "Award Amount",
              "Awarding Agency", "Awarding Sub Agency", "Start Date", g["extra"]]
    seen = {}   # award_id -> row (dedupe)
    caps = []
    for lo, hi in BUCKETS:
        amt = {"lower_bound": lo}
        if hi is not None:
            amt["upper_bound"] = hi
        got = 0
        for page in range(1, 101):   # 100 pages * 100 = 10k cap
            body = {"filters": {"award_type_codes": g["codes"], "time_period": WINDOW,
                                "award_amounts": [amt]},
                    "fields": fields, "limit": 100, "page": page, "sort": "Award ID", "order": "desc"}
            d = _post(body)
            if not d or not d.get("results"):
                break
            for r in d["results"]:
                uei = (r.get("Recipient UEI") or "").strip()
                nm = (r.get("Recipient Name") or "").strip()
                if not uei or not nm or any(b in nm.upper() for b in BAD):
                    continue   # COMPLIANCE/QUALITY: org recipients w/ a UEI only
                aid = str(r.get("Award ID") or r.get("generated_internal_id"))
                if aid in seen:
                    continue
                seen[aid] = {"rid": aid, "entity_raw": nm, "uei": uei,
                             "date_raw": r.get("Start Date"), "amount": r.get("Award Amount"),
                             "agency": r.get("Awarding Agency"), "sub_agency": r.get("Awarding Sub Agency"),
                             "extra": r.get(g["extra"])}
                got += 1
            if not d.get("page_metadata", {}).get("hasNext"):
                break
            if page == 100:
                caps.append((lo, hi))   # hit the 10k cap for this bucket
            time.sleep(0.15)
        bl = f">=${lo/1e6:.0f}M" + (f" <${hi/1e6:.0f}M" if hi else "")
        print(f"  [{gname}] bucket {bl:16}: +{got:,} awards (running {len(seen):,})", flush=True)
    return list(seen.values()), caps, g


def normalize(rows, g, gname):
    """Map to the 23-col CANON schema (matches modal_spendlabor._normalize), one record
    per award with its DATE retained as event_date (the timeline)."""
    for r in rows:
        r["attrs"] = json.dumps({"uei": r["uei"], "award_id": r["rid"], "agency": r["agency"],
                                 "sub_agency": r["sub_agency"], "award_amount": r["amount"],
                                 "start_date": r["date_raw"],
                                 ("naics" if gname == "contracts" else "assistance_listing"): r["extra"]},
                                default=str)
    rawp = f"{OUT}/_usasp_{gname}.json"
    if rows:   # skip re-dump when re-normalizing from a preserved file (rows=[])
        json.dump({"rows": rows}, open(rawp, "w"), default=str)
    con = S._con()
    src = g["dataset"].split(":", 1)[1]
    con.execute(f"""CREATE OR REPLACE TABLE t AS
    WITH r AS (SELECT unnest(rows) x FROM read_json('{rawp}', maximum_object_size=1000000000, columns={{'rows':
      'STRUCT(rid VARCHAR, entity_raw VARCHAR, uei VARCHAR, date_raw VARCHAR, amount VARCHAR, agency VARCHAR, sub_agency VARCHAR, extra VARCHAR, attrs VARCHAR)[]'}})),
    e AS (SELECT x.rid rid, x.entity_raw ent, x.date_raw dr, x.amount amt, x.agency ag, x.attrs attrs FROM r)
    SELECT '{g['dataset']}:'||e.rid record_id, '{g['dataset']}' dataset, '{g['dtype']}' dataset_type,
      'US Federal' jurisdiction, 'entity' key_type,
      coalesce(nullif(collapse('{g['dtype']}'),''),'{g['dtype']}')||' — '||collapse(e.ent) title,
      TRY_CAST(e.dr AS DATE) event_date, NULL address, NULL address_base,
      NULL parcel, NULL::DOUBLE lat, NULL::DOUBLE lon,
      collapse(e.ent) entity_name, entkey(e.ent) entity_key,
      NULL status, TRY_CAST(e.amt AS DOUBLE) amount, e.attrs attributes,
      '{src}' source_dataset, 'https://public-query/gov/{src}' source_url,
      '{g['lic']}' source_license, 'uei' provenance, 0.99 confidence, '{S.NOW}' pulled_at
    FROM e""")
    outp = f"{OUT}/gov_{src}.parquet"
    con.execute(f"COPY t TO '{outp}' (FORMAT PARQUET)")
    n = con.execute("SELECT count(*) FROM t").fetchone()[0]
    # timeline stats
    stats = con.execute("""SELECT count(DISTINCT json_extract_string(attributes,'$.uei')) ueis,
        CAST(min(event_date) AS VARCHAR), CAST(max(event_date) AS VARCHAR),
        count(*) FILTER(WHERE event_date IS NOT NULL) dated FROM t""").fetchone()
    depth = con.execute("""WITH pe AS (SELECT json_extract_string(attributes,'$.uei') u, count(*) c
        FROM t GROUP BY 1) SELECT round(avg(c),1), max(c),
        count(*) FILTER(WHERE c>=5), count(*) FILTER(WHERE c>=20) FROM pe""").fetchone()
    os.remove(rawp)
    return {"records": n, "distinct_uei": stats[0], "date_min": stats[1], "date_max": stats[2],
            "dated": stats[3], "avg_awards_per_uei": depth[0], "max_awards_one_uei": depth[1],
            "uei_with_5plus": depth[2], "uei_with_20plus": depth[3], "outfile": outp}


def main():
    which = sys.argv[1] if len(sys.argv) > 1 else "contracts"
    groups = [which] if which in GROUPS else list(GROUPS)
    for gname in groups:
        print(f"\n=== USASpending {gname} full-history pull (bucketed, dated, UEI-keyed) ===", flush=True)
        rows, caps, g = pull_group(gname)
        res = normalize(rows, g, gname)
        res["capped_buckets"] = [f">=${lo/1e6:.0f}M" + (f" <${hi/1e6:.0f}M" if hi else "") for lo, hi in caps]
        print(f"\n{gname}: {res['records']:,} awards | {res['distinct_uei']:,} distinct UEIs | "
              f"dates {res['date_min']}..{res['date_max']} | avg {res['avg_awards_per_uei']} awards/UEI "
              f"(max {res['max_awards_one_uei']}; {res['uei_with_5plus']:,} UEIs w/ 5+, {res['uei_with_20plus']:,} w/ 20+)", flush=True)
        if res["capped_buckets"]:
            print(f"  CAPPED at 10k (long tail left): {res['capped_buckets']}", flush=True)
        print(f"  wrote {res['outfile']}", flush=True)
        json.dump(res, open(f"{OUT}/_usasp_{gname}_stats.json", "w"), default=str)


if __name__ == "__main__":
    main()
