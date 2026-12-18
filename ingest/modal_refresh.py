#!/usr/bin/env python3
"""
FRESHNESS SYSTEM — scheduled incremental refresh + freshness monitor (pq-refresh).

REGISTRY-DRIVEN: REG below is the machine schedule config (emitted to
data/refresh_registry.json for the repo). One entry per refreshable source:
which deployed puller to call, which staged file it writes, how it merges into
the partitioned served store (replace = snapshot source, append = delta w/
record-id dedupe, old rows win), and its cadence bucket.

DELTA MECHANISMS (honest, per source):
- Bulk snapshot extracts (SAM, EPA, FCC, PPP, SoS/Socrata, FAA): the publisher
  offers no delta hook -> full re-pull + atomic partition REPLACE. Guarded:
  a re-pull returning < 70% of the served count is REJECTED (never regress
  served data from a broken pull) and alerted.
- API-paged recent-window sources (CourtListener, Federal Register, congress,
  grants, clinical trials, LDA): pull the recent window, APPEND-dedupe by
  record_id into an accumulating history file (staged store) — true delta.
- USASpending: api.usaspending.gov BLOCKS datacenter IPs (verified), so the
  daily API delta is not schedulable from Modal. The honest cadence is MONTHLY
  via the prebuilt award_data_archive files on files.usaspending.gov
  (fetchable from Modal) -> append-dedupe (old rows win).
- USPTO trademarks: annual TRCFECO2 full corpus + DAILY TRTDXFAP delta
  (tm_daily builtin) accumulated in a staged delta file.

Served vs staged: entries with "merge" feed the SERVED partitioned store
(gates/withholding/suppression apply at the serve views automatically);
entries without are STAGED-ONLY (gov/legal quadrant — serving them is a
product decision, not a refresh decision).

Monitor: daily cron compares each source's last_ok_at against its cadence;
failures / empty pulls / staleness are alerted LOUDLY in logs and surfaced in
served_p/_freshness.parquet -> the /freshness endpoint.
"""
import modal

app = modal.App("pq-refresh")
img = modal.Image.debian_slim().pip_install("duckdb==1.1.3", "requests", "certifi")
fed = modal.Volume.from_name("pq-federal-bulk")
SEC = modal.Secret.from_name("pubquery-keys")
P = "/fed/served_p"
GUARD = 0.70          # replace-merge floor vs current served count
HIST_DIR = "/fed/staged_hist"

# ---------------- THE REFRESH REGISTRY (source of truth) ----------------
def _sos(spec, ds, st):
    return {"key": f"sos_{spec}", "bucket": "monthly", "cadence_days": 31,
            "pull": {"app": "socrata-bulk", "fn": "pull", "kwargs": {"spec": spec}},
            "staged": f"soc_{spec}.parquet",
            "merge": [{"file": f"soc_{spec}.parquet", "dataset": ds, "state": st, "mode": "replace"}],
            "notes": "SoS bulk snapshot (Socrata portal; full re-pull, atomic replace)"}

def _soc(spec, ds, st, bucket="weekly"):
    return {"key": f"soc_{spec}", "bucket": bucket, "cadence_days": 7 if bucket == "weekly" else 31,
            "pull": {"app": "socrata-bulk", "fn": "pull", "kwargs": {"spec": spec}},
            "staged": f"soc_{spec}.parquet",
            "merge": [{"file": f"soc_{spec}.parquet", "dataset": ds, "state": st, "mode": "replace"}],
            "notes": "Socrata portal snapshot (full re-pull, atomic replace)"}

def _soc_fed4(key, st):
    return {"key": key, "bucket": "weekly", "cadence_days": 7,
            "pull": {"app": "pq-fed4", "fn": "licenses", "kwargs": {"only": key}},
            "staged": f"lic_{key}.parquet",
            "merge": [{"file": f"lic_{key}.parquet", "dataset": key, "state": st, "mode": "replace"}],
            "notes": "state regulator license roster (official portal snapshot)"}

def _staged(key, appn, fn, kwargs, staged, bucket, cad, notes):
    return {"key": key, "bucket": bucket, "cadence_days": cad,
            "pull": {"app": appn, "fn": fn, "kwargs": kwargs},
            "staged": staged, "hist": True, "notes": notes}


def _harv(spec):
    """Open-portal harvest (Socrata CSV export -> CANON). Full re-pull + atomic
    replace: these portals expose no delta hook. The ArcGIS-sourced datasets from
    the same harvest are deliberately NOT registered here - those hosts block
    datacenter IPs (verified: the Modal-side fetch returned zero features while the
    same query succeeded locally), so they refresh out-of-band, not on this cron."""
    import re as _re
    ds = f"{spec['domain']}:{spec['id']}"
    slug = _re.sub(r"[^a-z0-9]+", "_", ds.lower()).strip("_")
    return {"key": f"harv_{slug}", "bucket": "monthly", "cadence_days": 31,
            "pull": {"app": "pq-socharvest5", "fn": "ingest", "kwargs": {"spec": spec}},
            "staged": f"soc2_{slug}.parquet",
            "merge": [{"file": f"soc2_{slug}.parquet", "dataset": ds,
                       "state": spec["state"], "mode": "replace"}],
            "notes": "open-portal harvest (publisher-declared open license); full re-pull"}


def _harvest_entries():
    import json as _json, os as _os
    p = _os.path.join(_os.path.dirname(_os.path.dirname(_os.path.abspath(__file__))),
                      "data", "harvest_specs.json")
    if not _os.path.exists(p):
        return []
    return [_harv(s) for s in _json.load(open(p))]


def _fedalt(key, cad=31, bucket="monthly"):
    """Federal alt-data pullers added in the completeness pass (CPSC, MSHA, NCUA,
    NIH RePORTER). All are US-Government works in the public domain."""
    return {"key": f"fedalt_{key}", "bucket": bucket, "cadence_days": cad,
            "pull": {"app": "pq-fedalt4", "fn": "pull", "kwargs": {"which": key}},
            "staged": f"fedalt_{key}.parquet",
            "merge": [{"file": f"fedalt_{key}.parquet", "dataset": _FEDALT_DS[key],
                       "mode": "replace"}],
            "notes": "federal agency bulk/API snapshot (full re-pull, atomic replace)"}


_FEDALT_DS = {"cpsc_recalls": "gov:cpsc_recalls", "msha_mines": "gov:msha_mines",
              "ncua_credit_unions": "gov:ncua_credit_unions",
              "nih_reporter": "gov:nih_reporter"}

REG = [
  # ---------- DAILY ----------
  {"key": "sam_exclusions", "bucket": "daily", "cadence_days": 1,
   "pull": {"app": "sam-bulk", "fn": "sam_exclusions", "kwargs": {}},
   "staged": "federal_sam_exclusions.parquet",
   "normalize": {"mapped": "sam_exclusions.parquet", "source": "sam_exclusions", "dtype": "exclusion",
                 "lic": "SAM.gov PUBLIC exclusions/debarment (US GSA, public domain) — entity-level, individuals excluded"},
   "merge": [{"file": "federal_sam_exclusions.parquet", "dataset": "federal:sam_exclusions", "mode": "replace"}],
   "notes": "SAM public exclusions extract (daily snapshot; individuals dropped at source)"},
  _staged("courtlistener_litigation", "pq-govlegal", "ingest", {"only": "a_litigation"},
          "gov_courtlistener_litigation.parquet", "daily", 1,
          "recent-window pull, NOS business whitelist; append-dedupe history (staged)"),
  _staged("courtlistener_bankruptcy", "pq-govlegal", "ingest", {"only": "a_bankruptcy"},
          "gov_courtlistener_bankruptcy.parquet", "daily", 1,
          "Ch.11 business only; append-dedupe history (staged)"),
  _staged("federal_register", "pq-govlegal", "ingest", {"only": "a_regulation"},
          "gov_federal_register.parquet", "daily", 1, "final rules; append-dedupe history (staged)"),
  _staged("congress_bills", "pq-govlegal", "ingest", {"only": "a_legislation"},
          "gov_congress_bills.parquet", "daily", 1, "bills; sponsor persons never indexed (staged)"),
  _staged("grants_gov", "pq-spendlabor", "ingest", {"only": "a_grants_gov"},
          "gov_grants_gov.parquet", "daily", 1, "posted opportunities; append-dedupe history (staged)"),
  _staged("clinicaltrials", "pq-healthtransport", "ingest", {"only": "a_clinicaltrials"},
          "gov_clinicaltrials.parquet", "daily", 1, "INDUSTRY sponsors only; append-dedupe history (staged)"),
  {"key": "uspto_tm_daily", "bucket": "daily", "cadence_days": 1, "builtin": "tm_daily",
   "staged": "gov_uspto_trademarks_delta.parquet",
   "notes": "TRTDXFAP daily trademark XML delta -> accumulating staged delta file (annual TRCFECO2 reconciles)"},
  # ---------- WEEKLY ----------
  {"key": "epa_echo", "bucket": "weekly", "cadence_days": 7,
   "pull": {"app": "pq-fed3", "fn": "epa_echo", "kwargs": {}},
   "staged": "gov_epa_echo.parquet",
   "merge": [{"file": "gov_epa_echo.parquet", "dataset": "gov:epa_echo", "state": "*", "mode": "replace"}],
   "notes": "ECHO exporter full snapshot (weekly refresh per EPA publishing)"},
  {"key": "epa_cases", "bucket": "weekly", "cadence_days": 7,
   "pull": {"app": "pq-fed3", "fn": "epa_cases", "kwargs": {}},
   "staged": "gov_epa_cases.parquet",
   "merge": [{"file": "gov_epa_cases.parquet", "dataset": "gov:epa_cases", "mode": "replace"}],
   "notes": "ICIS FE&C civil cases snapshot"},
  {"key": "faa_aircraft", "bucket": "weekly", "cadence_days": 7, "builtin": "faa",
   "staged": "gov_faa_aircraft.parquet",
   "notes": "FAA releasable-aircraft weekly bulk (business owners only; registry server flaky from datacenters — alerted on failure)"},
  _staged("state_warn", "pq-spendlabor", "ingest", {"only": "a_warn"},
          "gov_state_warn.parquet", "weekly", 7, "TX/OR WARN notices; append-dedupe history (staged)"),
  _soc("cook_sales", "recorder:cook_sales", "IL"),
  _soc("ct_sales", "recorder:ct_sales", "CT"),
  _soc("nyc_sales", "recorder:nyc_sales", "NY"),
  _soc("co_ucc", "recorder:co_ucc", "CO"),
  _soc("ct_ucc", "recorder:ct_ucc", "CT"),
  _soc("nyc_liens", "recorder:nyc_liens", "NY"),
  _soc("il_ptax", "recorder:il_ptax", "IL"),
  _soc("nyc_permits", "nyc_building_permits", "NY"),
  _soc("chi_permits_full", "chi_building_permits", "IL"),
  _soc("sf_permits", "sf_building_permits", "CA"),
  _soc("chi_license", "chi_business_licenses", "IL"),
  _soc("nyc_biz", "nyc_business_licenses", "NY"),
  _soc("de_biz", "de_business_licenses", "DE"),
  _soc("pa_tax", "pa_tax_licenses", "PA"),
  _soc("sf_biz", "sf_business_registrations", "CA"),
  _soc_fed4("ny_liquor_licenses", "NY"),
  _soc_fed4("ct_liquor_permits", "CT"),
  _soc_fed4("wa_cannabis_licenses", "WA"),
  _soc_fed4("wa_liquor_licenses", "WA"),
  _soc_fed4("tx_tabc_licenses", "TX"),
  _soc_fed4("co_liquor_licenses", "CO"),
  {"key": "evictions", "bucket": "weekly", "cadence_days": 7,
   "pull": {"app": "pq-fed4", "fn": "evictions", "kwargs": {}},
   "staged": "ev_nyc_evictions.parquet",
   "merge": [{"file": "ev_nyc_evictions.parquet", "dataset": "nyc_evictions", "state": "NY", "mode": "replace"},
             {"file": "ev_sf_eviction_notices.parquet", "dataset": "sf_eviction_notices", "state": "CA", "mode": "replace"}],
   "notes": "property-side eviction records (no tenant/plaintiff person data exists in these sources)"},
  # ---------- MONTHLY ----------
  {"key": "sec_filings", "bucket": "monthly", "cadence_days": 31,
   "pull": {"app": "pq-fed4", "fn": "sec_filings", "kwargs": {}},
   "staged": "gov_sec_filings.parquet",
   "merge": [{"file": "gov_sec_filings.parquet", "dataset": "gov:sec_filings", "mode": "replace"}],
   "notes": "EDGAR form.idx full re-derivation (business-form whitelist; insider forms never pulled)"},
  {"key": "sam_entity", "bucket": "monthly", "cadence_days": 31, "builtin": "sam_entity",
   "staged": "federal_sam_entity.parquet",
   "normalize": {"mapped": "sam_entity.parquet", "source": "sam_entity", "dtype": "business_entity",
                 "lic": "SAM.gov PUBLIC entity extract (US GSA, public domain) — active, public-display"},
   "merge": [{"file": "federal_sam_entity.parquet", "dataset": "federal:sam_entity", "mode": "replace"}],
   "notes": "SAM public monthly entity extract; invalidates the SAM UEI xwalk cache after merge"},
  {"key": "sba_ppp", "bucket": "monthly", "cadence_days": 31,
   "pull": {"app": "sba-bulk", "fn": "ppp_150k", "kwargs": {"sample": 0}},
   "staged": "federal_sba_ppp.parquet",
   "normalize": {"mapped": "sba_ppp.parquet", "source": "sba_ppp", "dtype": "business_loan",
                 "lic": "SBA PPP FOIA >=$150k (public, US SBA) FULL national"},
   "merge": [{"file": "federal_sba_ppp.parquet", "dataset": "federal:sba_ppp", "mode": "replace"}],
   "notes": "PPP FOIA full snapshot (SBA refreshes the FOIA files periodically)"},
  {"key": "fcc_uls", "bucket": "monthly", "cadence_days": 31,
   "pull": {"app": "pq-fed3", "fn": "fcc_uls", "kwargs": {}},
   "staged": "gov_fcc_uls.parquet",
   "merge": [{"file": "gov_fcc_uls.parquet", "dataset": "gov:fcc_uls", "mode": "replace"}],
   "notes": "ULS complete license files (weekly-published; monthly refresh is sufficient for grant-date axis)"},
  _sos("ny_sos", "state_sos:NY", "NY"), _sos("pa_sos", "state_sos:PA", "PA"),
  _sos("or_sos", "state_sos:OR", "OR"), _sos("ct_sos", "state_sos:CT", "CT"),
  _sos("co_sos", "state_sos:CO", "CO"),
  {"key": "fl_sos", "bucket": "monthly", "cadence_days": 31,
   "pull": {"app": "fl-sos", "fn": "fl_sos", "kwargs": {}},
   "staged": "soc_fl_sos.parquet",
   "notes": "FL Division of Corporations SFTP cordata (staged-only; not in the served store)"},
  _staged("fmcsa_carriers", "pq-healthtransport", "ingest", {"only": "a_fmcsa"},
          "gov_fmcsa_carriers.parquet", "monthly", 31, "FMCSA census snapshot (staged)"),
  {"key": "usaspending_bulk", "bucket": "monthly", "cadence_days": 31, "builtin": "usasp_month",
   "staged": "gov_usaspending_contracts_fy25bulk.parquet",
   "notes": "monthly award_data_archive full-FY files -> append-dedupe into gov:usaspending_contracts/_assistance "
            "(api.usaspending.gov blocks datacenter IPs; archive files on files.usaspending.gov are the schedulable path)"},
  {"key": "ownership_bridge", "bucket": "monthly", "cadence_days": 31, "builtin": "bridge",
   "notes": "re-run the ownership/asset bridge after the monthly SoS + recorder refreshes"},
  # ---------- QUARTERLY ----------
  {"key": "sec_formd", "bucket": "quarterly", "cadence_days": 95,
   "pull": {"app": "pq-fed4", "fn": "sec_formd", "kwargs": {}},
   "staged": "gov_sec_formd.parquet",
   "merge": [{"file": "gov_sec_formd.parquet", "dataset": "gov:sec_formd", "state": "*", "mode": "replace"}],
   "notes": "Form D structured data sets publish quarterly"},
  _staged("senate_lda", "pq-govlegal", "ingest", {"only": "a_lobbying"},
          "gov_senate_lda.parquet", "quarterly", 95, "LDA filings post quarterly; append-dedupe history (staged)"),
  # ---------- ANNUAL ----------
  {"key": "uspto_trademarks_full", "bucket": "annual", "cadence_days": 400,
   "pull": {"app": "pq-trademarks", "fn": "ingest", "kwargs": {}},
   "staged": "gov_uspto_trademarks.parquet", "hist": False,
   "notes": "TRCFECO2 annual full corpus (staged); the daily TRTDXFAP delta covers the gap between vintages"},
]
REG += _harvest_entries()
REG += [_fedalt(k) for k in _FEDALT_DS]

# ---------------- helpers ----------------
def _now():
    import datetime
    return datetime.datetime.utcnow().replace(microsecond=0).isoformat() + "Z"

def _dcon():
    import duckdb
    con = duckdb.connect()
    con.execute("PRAGMA threads=8")
    return con

def _served_count(con, ds):
    import glob as g
    d = f"{P}/records/dataset={ds.replace(':', '%3A')}"
    if not g.glob(f"{d}/*.parquet"):
        return 0
    return con.execute(f"SELECT count(*) FROM read_parquet('{d}/*.parquet')").fetchone()[0]

def _file_stats(con, path):
    import os
    if not os.path.exists(path):
        return 0, None
    r = con.execute(f"""SELECT count(*), CAST(max(TRY_CAST(event_date AS DATE)) AS VARCHAR)
        FROM read_parquet('{path}')""").fetchone()
    return r[0], r[1]

def _dict():
    return modal.Dict.from_name("pq-freshness", create_if_missing=True)

def _write_freshness(d):
    """Snapshot the freshness Dict to served_p/_freshness.parquet (rides the R2
    sync into the API containers) — plus the alerts row."""
    import json, os
    rows = []
    for k in d.keys():
        if k.startswith("_"):
            continue
        r = dict(d[k])
        for f in ("rows_added", "total_rows", "max_event_date", "error", "duration_s"):
            r[f] = None if r.get(f) is None else str(r[f])
        r["datasets"] = ",".join(r.get("datasets") or [])
        rows.append(r)
    payload = {"generated_at": _now(), "alerts": d.get("_alerts") or [], "sources": rows}
    tmp = "/tmp/_freshness.json"
    json.dump(payload, open(tmp, "w"), default=str)
    con = _dcon()
    os.makedirs(P, exist_ok=True)
    con.execute(f"""COPY (
      SELECT s.* , t.generated_at, to_json(t.alerts) alerts_json
      FROM (SELECT unnest(sources, recursive:=false) s, generated_at, alerts FROM read_json('{tmp}')) t
    ) TO '{P}/_freshness.parquet' (FORMAT PARQUET)""")

def _hist_merge(con, key, staged_path):
    """Append-dedupe a recent-window pull into the accumulating history file.
    Old rows win (record_id is the identity); returns (rows_added, total)."""
    import os, shutil
    os.makedirs(HIST_DIR, exist_ok=True)
    hist = f"{HIST_DIR}/{key}.parquet"
    before = 0
    if os.path.exists(hist):
        before = con.execute(f"SELECT count(*) FROM read_parquet('{hist}')").fetchone()[0]
        con.execute(f"""COPY (
          SELECT * EXCLUDE (rn, src_ord) FROM (
            SELECT *, row_number() OVER (PARTITION BY record_id ORDER BY src_ord) rn FROM (
              SELECT *, 0 src_ord FROM read_parquet('{hist}')
              UNION ALL BY NAME SELECT *, 1 src_ord FROM read_parquet('{staged_path}'))) WHERE rn=1
        ) TO '{hist}.new' (FORMAT PARQUET)""")
        shutil.move(f"{hist}.new", hist)
    else:
        shutil.copyfile(staged_path, hist)
    total = con.execute(f"SELECT count(*) FROM read_parquet('{hist}')").fetchone()[0]
    return total - before, total


MACROS = r"""
CREATE OR REPLACE MACRO collapse(x) AS regexp_replace(upper(trim(x)),'\s+',' ','g');
CREATE OR REPLACE MACRO stdsuf(x) AS regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(x,'\bAVENUE\b','AVE'),'\bSTREET\b','ST'),'\bBOULEVARD\b','BLVD'),'\bDRIVE\b','DR'),'\bROAD\b','RD'),'\bPLACE\b','PL'),'\bCOURT\b','CT'),'\bPARKWAY\b','PKWY'),'\bTERRACE\b','TER');
CREATE OR REPLACE MACRO base(x) AS coalesce(nullif(regexp_extract(stdsuf(collapse(x)),'^(.*\s(?:ST|AVE|AV|BLVD|DR|RD|PL|CT|LN|PKWY|TER|WAY|HWY|SQ|PLZ|CIR|XING|ROW|PATH|PT|TRL|WALK))(?:\s|$)',1),''),stdsuf(collapse(x)));
CREATE OR REPLACE MACRO entkey(x) AS regexp_replace(regexp_replace(collapse(x),'[.,]',''),'\b(LLC|L L C|INC|INCORPORATED|CORP|CORPORATION|CO|LP|LLP|LTD|COMPANY)\b$','');
"""

def _canon_fed(mapped, source, dtype, lic):
    """Mapped-row staged file (entity_raw/address_raw/date_raw/...) -> CANON
    federal_<source>.parquet — the exact transform the local driver ran
    (federal_bulk_local.normalize_pq), now on the volume so merges stay CANON."""
    con = _dcon()
    con.execute(MACROS)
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
      now()::VARCHAR pulled_at
    FROM e""")
    con.execute(f"COPY t TO '/fed/federal_{source}.parquet' (FORMAT PARQUET)")

# ---------------- builtins ----------------
def _builtin_sam_entity():
    import datetime
    d = datetime.datetime.utcnow()
    modal.Function.from_name("sam-bulk", "sam_public").remote(date=d.strftime("%m/%Y"), sample=0)

def _builtin_bridge():
    modal.Function.from_name("pq-ownership", "resolve").remote()

def _builtin_faa():
    """FAA releasable aircraft DB -> business-owner snapshot (staged). Mirrors the
    original local build: TYPE REGISTRANT 2/3/7/8 only, owner-level dedupe."""
    import requests, zipfile, os
    url = "https://registry.faa.gov/database/ReleasableAircraft.zip"
    dst = "/tmp/faa.zip"
    last = None
    for _ in range(4):
        try:
            with requests.get(url, headers={"User-Agent": "public-query research (public data)"},
                              timeout=600, stream=True) as r:
                r.raise_for_status()
                with open(dst, "wb") as f:
                    for ch in r.iter_content(1 << 22):
                        f.write(ch)
            last = None
            break
        except Exception as e:
            last = e
            import time; time.sleep(20)
    if last:
        raise RuntimeError(f"FAA download failed after retries: {last}")
    with zipfile.ZipFile(dst) as z:
        z.extract("MASTER.txt", "/tmp/faa")
    con = _dcon()
    con.execute("""CREATE OR REPLACE TABLE m AS SELECT * FROM read_csv('/tmp/faa/MASTER.txt',
        header=true, all_varchar=true, ignore_errors=true, null_padding=true)""")
    cols = {c[0].strip().upper(): c[0] for c in con.execute("DESCRIBE m").fetchall()}
    def C(n):
        return f'"{cols[n]}"' if n in cols else "NULL"
    con.execute(f"""COPY (
      SELECT 'gov:faa_aircraft:'||md5(nm||'|'||coalesce(ad,'')) record_id,
        'gov:faa_aircraft' dataset, 'aircraft_registration' dataset_type, 'US Federal' jurisdiction,
        'entity' key_type,
        'FAA AIRCRAFT REGISTRANT — '||nm||' ('||CAST(n AS VARCHAR)||' aircraft)' title,
        NULL::DATE event_date, ad address, NULL address_base, NULL parcel,
        NULL::DOUBLE lat, NULL::DOUBLE lon, nm entity_name, NULL entity_key,
        NULL status, NULL::DOUBLE amount,
        json_object('aircraft_count', n, 'state', st, 'zip', zp) attributes,
        'faa_registry' source_dataset, 'https://registry.faa.gov/database/ReleasableAircraft.zip' source_url,
        'FAA aircraft registry (federal public domain, 17 USC 105)' source_license,
        'entity+address' provenance, 0.85 confidence, now()::VARCHAR pulled_at
      FROM (
        SELECT trim({C('NAME')}) nm,
          trim(coalesce({C('STREET')},'')||' '||coalesce({C('CITY')},'')) ad,
          any_value(trim({C('STATE')})) st, any_value(trim({C('ZIP CODE')})) zp, count(*) n
        FROM m
        WHERE trim(CAST({C('TYPE REGISTRANT')} AS VARCHAR)) IN ('2','3','7','8')
          AND trim(coalesce({C('NAME')},'')) <> ''
        GROUP BY 1,2)
    ) TO '/fed/gov_faa_aircraft.parquet' (FORMAT PARQUET)""")

def _builtin_tm_daily():
    """USPTO TRTDXFAP daily trademark XML -> staged delta rows (business owners
    only). Accumulates in gov_uspto_trademarks_delta.parquet, dedupe by serial."""
    import os, io, json, zipfile, datetime, requests
    import xml.etree.ElementTree as ET
    key = os.environ.get("USPTO_API_KEY")
    if not key:
        raise RuntimeError("USPTO_API_KEY missing from pubquery-keys secret")
    today = datetime.date.today()
    frm = (today - datetime.timedelta(days=4)).isoformat()
    r = requests.get(
        "https://api.uspto.gov/api/v1/datasets/products/TRTDXFAP",
        params={"fileDataFromDate": frm, "fileDataToDate": today.isoformat(), "includeFiles": "true"},
        headers={"X-API-KEY": key}, timeout=120)
    r.raise_for_status()
    def find_files(o, out):
        if isinstance(o, dict):
            if o.get("fileDownloadURI"):
                out.append(o)
            for v in o.values():
                find_files(v, out)
        elif isinstance(o, list):
            for v in o:
                find_files(v, out)
    files = []
    find_files(r.json(), files)
    files = sorted(files, key=lambda f: f.get("fileDate") or f.get("fileName") or "")[-2:]
    if not files:
        raise RuntimeError("TRTDXFAP: no daily files in window")
    BIZ = ("2", "3", "02", "03")   # partnership / corporation (TRCFECO2 code set; 1 = individual)
    import re
    biz_tok = re.compile(r"\b(LLC|L\.L\.C|INC|CORP|CO|COMPANY|LTD|LP|LLP|PLLC|PC|TRUST|GROUP|HOLDINGS|"
                         r"PARTNERS|ASSOCIATES|FOUNDATION|BANK|CHURCH|UNIVERSITY|INSTITUTE|ENTERPRISES|"
                         r"SOLUTIONS|SERVICES|SYSTEMS|BRANDS|INDUSTRIES|INTERNATIONAL|TECHNOLOGIES)\b", re.I)
    rows = []
    for f in files:
        try:
            fr = requests.get(f["fileDownloadURI"], headers={"X-API-KEY": key}, timeout=900)
            fr.raise_for_status()
            blob = fr.content
            if f.get("fileName", "").endswith(".zip"):
                with zipfile.ZipFile(io.BytesIO(blob)) as z:
                    blob = z.read(z.namelist()[0])
            for _, cf in ET.iterparse(io.BytesIO(blob)):
                if cf.tag != "case-file":
                    continue
                ser = (cf.findtext("serial-number") or "").strip()
                if not ser:
                    cf.clear(); continue
                filing = (cf.findtext(".//filing-date") or "").strip()
                mark = (cf.findtext(".//mark-identification") or "").strip()
                for ow in cf.iter("case-file-owner"):
                    name = (ow.findtext("party-name") or "").strip()
                    code = (ow.findtext("legal-entity-type-code") or "").strip()
                    if not name or code in ("1", "01"):
                        continue
                    if code not in BIZ and not biz_tok.search(name):
                        continue   # precision over recall: unknown code + no business token -> drop
                    addr = " ".join(x for x in [(ow.findtext("address-1") or "").strip(),
                                                (ow.findtext("city") or "").strip()] if x) or None
                    rows.append({"serial": ser, "name": name, "addr": addr,
                                 "state": (ow.findtext("state") or "").strip() or None,
                                 "filing": filing, "mark": mark, "code": code,
                                 "file": f.get("fileName")})
                    break   # one owner row per case-file
                cf.clear()
        except Exception as e:
            print(f"  TM daily file {f.get('fileName')}: {str(e)[:120]}", flush=True)
    if not rows:
        raise RuntimeError("TRTDXFAP: 0 business-owner rows parsed")
    jl = "/tmp/tmrows.json"
    json.dump({"rows": rows}, open(jl, "w"))
    con = _dcon()
    con.execute(f"""CREATE OR REPLACE TABLE t AS
      WITH r AS (SELECT unnest(rows) x FROM read_json('{jl}', columns={{'rows':
        'STRUCT(serial VARCHAR, name VARCHAR, addr VARCHAR, state VARCHAR, filing VARCHAR, mark VARCHAR, code VARCHAR, file VARCHAR)[]'}},
        maximum_object_size=1073741824))
      SELECT 'gov:uspto_trademarks:'||x.serial record_id, 'gov:uspto_trademarks' dataset,
        'patent_trademark' dataset_type, 'US Federal' jurisdiction, 'entity' key_type,
        'TRADEMARK FILING — '||coalesce(nullif(x.mark,''), x.serial) title,
        TRY_CAST(try_strptime(x.filing, '%Y%m%d') AS DATE) event_date,
        x.addr address, NULL address_base, NULL parcel, NULL::DOUBLE lat, NULL::DOUBLE lon,
        upper(x.name) entity_name, NULL entity_key, 'PENDING — NEW APPLICATION (DAILY FEED)' status, NULL::DOUBLE amount,
        json_object('serial', x.serial, 'mark', x.mark, 'state', x.state,
                    'legal_entity_code', x.code, 'daily_file', x.file) attributes,
        'uspto_trtdxfap' source_dataset, 'https://api.uspto.gov/api/v1/datasets/products/TRTDXFAP' source_url,
        'USPTO trademark daily XML (federal public domain, 17 USC 105)' source_license,
        'entity+address' provenance, 0.85 confidence, now()::VARCHAR pulled_at
      FROM r""")
    out = "/fed/gov_uspto_trademarks_delta.parquet"
    if os.path.exists(out):
        con.execute(f"""COPY (
          SELECT * EXCLUDE (rn, src_ord) FROM (SELECT *, row_number() OVER (PARTITION BY record_id ORDER BY src_ord) rn
            FROM (SELECT *, 0 src_ord FROM read_parquet('{out}') UNION ALL BY NAME SELECT *, 1 src_ord FROM t)) WHERE rn=1
        ) TO '{out}.new' (FORMAT PARQUET)""")
        import shutil; shutil.move(f"{out}.new", out)
    else:
        con.execute(f"COPY t TO '{out}' (FORMAT PARQUET)")

# Set by _builtin_usasp_month so the status row can record WHICH VINTAGE we hold.
# One artifact carries three dates (zip 20260806, inner CSV 20260807, published
# the 10th), so no calendar arithmetic substitutes for recording what was found.
_USASP_VINTAGE = {}


def _usasp_probe(requests, base, fy, tag, today, months_back=2, timeout=30):
    """Find the newest published archive by PROBING day stamps.

    The previous version built candidates as f"{y}{m:02d}01", hardcoding day 01.
    The real August 2026 file is stamped 20260806, so every probe 404'd, the loop
    exhausted, and it raised "no archive files reachable" -- a message naming the
    datacenter-IP note, which is TRUE, about a DIFFERENT HOST, and had nothing to
    do with this failure.

    months_back=2 deliberately: archive objects carry
    x-amz-expiration rule-id="60 days", so probing further back can only ever
    find deletions. The old 3-month lookback could never have worked.

    Returns (url, stamp, log) where log records EVERY probe outcome.
    """
    import calendar
    log = []
    y, m = today.year, today.month
    months = []
    for _ in range(months_back):
        months.append((y, m))
        m -= 1
        if m < 1:
            m += 12
            y -= 1
    for (yy, mm) in months:
        for day in range(calendar.monthrange(yy, mm)[1], 0, -1):   # newest first
            stamp = f"{yy}{mm:02d}{day:02d}"
            u = f"{base}/FY{fy}_All_{tag}_Full_{stamp}.zip"
            try:
                code = requests.head(u, timeout=timeout, allow_redirects=True).status_code
            except Exception as exc:
                log.append((stamp, f"ERR {type(exc).__name__}"))
                continue
            log.append((stamp, str(code)))       # EVERY probe, 404s included
            if code == 200:
                return u, stamp, log
    return None, None, log


def _usasp_summary(log):
    """A failure message that distinguishes the cases the old one collapsed.

    The old loop had `if status_code == 200` and `except Exception: continue`, so
    a 404, a 403 and a connection error were indistinguishable and none was
    recorded. That is why a missing file could not be told from a blocked host.
    """
    if not log:
        return "no probes were made"
    codes = {}
    for _, outcome in log:
        codes[outcome] = codes.get(outcome, 0) + 1
    parts = ", ".join(f"{v}x {k}" for k, v in sorted(codes.items()))
    if set(codes) == {"404"}:
        verdict = ("every probe returned 404, so the host ANSWERED and the files "
                   "are genuinely absent for these dates: this is a naming or "
                   "vintage problem, NOT a reachability problem")
    else:
        verdict = ("non-404 outcomes present: check reachability before assuming "
                   "the files are missing")
    return f"{len(log)} probes [{parts}]. {verdict}"


def _builtin_usasp_month():
    """Monthly USASpending award_data_archive re-pull -> append-dedupe merges."""
    import datetime, requests, json
    today = datetime.date.today()
    fy = today.year + (1 if today.month >= 10 else 0)
    base = "https://files.usaspending.gov/award_data_archive"
    jobs, probes = [], {}
    _USASP_VINTAGE.clear()
    for kind, tag in (("contracts", "Contracts"), ("assistance", "Assistance")):
        url, stamp, log = _usasp_probe(requests, base, fy, tag, today)
        probes[kind] = _usasp_summary(log)
        if not url:
            print(f"USASP {kind}: NO FILE. {probes[kind]}", flush=True)
            continue
        _USASP_VINTAGE[kind] = stamp
        print(f"USASP {kind}: vintage {stamp} -> {url}", flush=True)
        modal.Function.from_name("pq-usasp-bulk", "process").remote(url, kind)
        src = "usaspending_contracts" if kind == "contracts" else "usaspending_assistance"
        jobs.append({"file": f"gov_{src}_fy25bulk.parquet", "dataset": f"gov:{src}", "mode": "append"})
    if not jobs:
        raise RuntimeError("usaspending: no archive file found for FY"
                           f"{fy}. " + " | ".join(f"{k}: {v}" for k, v in probes.items()))
    modal.Function.from_name("pq-partition", "add").remote(json.dumps(jobs))
    return [j["dataset"] for j in jobs]


BUILTINS = {"faa": _builtin_faa, "tm_daily": _builtin_tm_daily,
            "usasp_month": _builtin_usasp_month, "sam_entity": _builtin_sam_entity,
            "bridge": _builtin_bridge}

# ---------------- the generic bucket runner ----------------
@app.function(image=img, volumes={"/fed": fed}, secrets=[SEC], timeout=43200, cpu=4.0, memory=16384)
def run_bucket(bucket: str, only: str = "", shard: int = -1):
    import os, json, time
    fed.reload()
    d = _dict()
    con = _dcon()
    results = []
    entries = [e for e in REG if e["bucket"] == bucket and (not only or only == e["key"])]
    if shard >= 0 and not only:
        import hashlib
        def _shard(k):
            return int(hashlib.md5(k.encode()).hexdigest()[:8], 16) % 28
        entries = [e for e in entries if _shard(e["key"]) == shard]
    print(f"REFRESH bucket={bucket}: {len(entries)} sources", flush=True)
    for e in entries:
        k = e["key"]
        t0 = time.time()
        rec = {"key": k, "bucket": bucket, "cadence_days": e["cadence_days"],
               "served": bool(e.get("merge")), "datasets": [m["dataset"] for m in e.get("merge", [])],
               "staged_file": e.get("staged"), "last_run_at": _now(), "status": "running",
               "rows_added": None, "total_rows": None, "max_event_date": None,
               "error": None, "notes": e.get("notes", "")}
        try:
            before = {m["dataset"]: _served_count(con, m["dataset"]) for m in e.get("merge", [])}
            # 1) PULL
            if e.get("builtin"):
                extra = BUILTINS[e["builtin"]]()
            else:
                p = e["pull"]
                kw = dict(p.get("kwargs") or {})
                if p["app"] == "pq-govlegal" and p["fn"] == "ingest":
                    kw.setdefault("adg_key", os.environ.get("API_DATA_GOV_KEY", ""))
                modal.Function.from_name(p["app"], p["fn"]).remote(**kw)
                extra = None
            fed.reload()
            if e.get("normalize"):
                nz = e["normalize"]
                _canon_fed(f"/fed/{nz['mapped']}", nz["source"], nz["dtype"], nz["lic"])
                fed.commit()
            # 2) verify staged output
            staged_rows, maxd = (0, None)
            if e.get("staged"):
                staged_rows, maxd = _file_stats(con, f"/fed/{e['staged']}")
                if staged_rows == 0 and e.get("builtin") != "usasp_month":
                    raise RuntimeError(f"empty pull: /fed/{e['staged']} has 0 rows")
            rec["max_event_date"] = maxd
            # 3) MERGE into the served store (or accumulate staged history)
            if e.get("merge") and e.get("builtin") != "usasp_month":
                guard_fail = []
                for m in e["merge"]:
                    if m["mode"] == "replace" and before[m["dataset"]] > 0:
                        fr, _ = _file_stats(con, f"/fed/{m['file']}")
                        if fr < GUARD * before[m["dataset"]]:
                            guard_fail.append(m["dataset"])
                if guard_fail:
                    rec["status"] = "guard_regression"
                    rec["error"] = (f"re-pull returned {staged_rows:,} rows < {GUARD:.0%} of served "
                                    f"({before}) — merge REJECTED, served store untouched")
                    print(f"🚨 FRESHNESS GUARD {k}: {rec['error']}", flush=True)
                else:
                    modal.Function.from_name("pq-partition", "add").remote(json.dumps(e["merge"]))
                    fed.reload()
                    after = {m["dataset"]: _served_count(con, m["dataset"]) for m in e["merge"]}
                    rec["rows_added"] = sum(after.values()) - sum(before.values())
                    rec["total_rows"] = sum(after.values())
                    rec["status"] = "ok"
                    if e.get("builtin") == "sam_entity" or k == "sam_entity":
                        xw = f"{P}/_sam_xwalk.parquet"
                        if os.path.exists(xw):
                            os.remove(xw)   # rebuilt from the fresh extract on next add()
            elif e.get("hist"):
                added, total = _hist_merge(con, k, f"/fed/{e['staged']}")
                rec["rows_added"], rec["total_rows"], rec["status"] = added, total, "ok"
            elif e.get("builtin") == "usasp_month":
                fed.reload()
                after = {ds: _served_count(con, ds) for ds in (extra or [])}
                rec["datasets"] = list(after.keys())
                # WHICH VINTAGE we hold, recorded rather than re-derived later.
                rec["vintage"] = dict(_USASP_VINTAGE)
                rec["rows_added"] = "append-dedupe (see partition add logs)"
                rec["total_rows"] = sum(after.values())
                rec["status"] = "ok"
            else:
                rec["rows_added"], rec["total_rows"], rec["status"] = None, staged_rows, "ok"
            if rec["status"] == "ok":
                rec["last_ok_at"] = rec["last_run_at"]
        except Exception as ex:
            rec["status"] = "failed"
            rec["error"] = str(ex)[:300]
            print(f"🚨 FRESHNESS FAIL {k}: {rec['error']}", flush=True)
        rec["duration_s"] = round(time.time() - t0, 1)
        prev = d.get(k) or {}
        if "last_ok_at" not in rec and prev.get("last_ok_at"):
            rec["last_ok_at"] = prev["last_ok_at"]   # keep last-good watermark on failure
        d[k] = rec
        results.append({k: rec["status"], "rows_added": rec["rows_added"], "dur": rec["duration_s"]})
        print(f"  {k:30} {rec['status']:16} +{rec['rows_added']} ({rec['duration_s']}s)", flush=True)
    # SEARCH-INDEX DIRTY COUNTER: the partitions published below are live immediately
    # for /datasets /record /parcel /entity /context, but /search only reflects them
    # after the FTS index is rebuilt. Accumulate what changed so the weekly reindex
    # can run only when there is something to index (the index is the single most
    # expensive job in the system).
    try:
        dirty = 0
        for r in results:
            for _k, _v in r.items():
                if _k in ("rows_added", "dur"):
                    continue
            ra = r.get("rows_added")
            if isinstance(ra, int):
                dirty += ra
            elif ra:
                dirty += 1
        if dirty:
            cur = d.get("_search_dirty") or {"rows": 0, "since": _now()}
            cur["rows"] = int(cur.get("rows", 0)) + int(dirty)
            cur["last_change_at"] = _now()
            d["_search_dirty"] = cur
            print(f"search-index dirty rows now {cur['rows']:,}", flush=True)
    except Exception as ex:
        print(f"dirty-counter skipped: {str(ex)[:100]}", flush=True)
    _write_freshness(d)
    fed.commit()
    # backup then PRUNE sequentially: replace-swaps delete files locally, and the
    # additive backup never deletes on R2 — orphans left behind would double-count
    # in the API containers' synced copies.
    modal.Function.from_name("pq-r2-backup", "backup").remote()
    modal.Function.from_name("pq-r2-backup", "prune_served_p").remote()
    return results

# ---------------- weekly search-index rebuild (dirty-gated) ----------------
# The refresh chain already publishes partitions to R2, so refreshed rows are live
# for every endpoint EXCEPT /search. This rebuilds the FTS index so search catches up.
# It is the most expensive job we run, so it is gated on the dirty counter: weeks with
# no data change cost nothing.
@app.function(image=img, volumes={"/fed": fed}, timeout=600)
def reindex(force: bool = False, min_rows: int = 1):
    import modal as _m
    d = _dict()
    cur = d.get("_search_dirty") or {"rows": 0}
    rows = int(cur.get("rows", 0))
    if not force and rows < min_rows:
        print(f"reindex SKIPPED — search index is current (dirty rows {rows})", flush=True)
        return {"skipped": True, "dirty_rows": rows}
    print(f"reindex START — {rows:,} rows merged since the last index build", flush=True)
    res = _m.Function.from_name("pq-fts", "rebuild").remote(True)
    d["_search_dirty"] = {"rows": 0, "since": _now(), "last_reindex_at": _now(),
                          "last_reindex_docs": res.get("docs")}
    print(f"reindex DONE — {res.get('docs'):,} docs, {res.get('db_size_gb')} GB", flush=True)
    return {"skipped": False, "dirty_rows_cleared": rows, **res}


# ---------------- the silent-failure monitor ----------------
@app.function(image=img, volumes={"/fed": fed}, timeout=1800, schedule=modal.Cron("30 21 * * *"))
def monitor():
    import datetime
    fed.reload()
    d = _dict()
    now = datetime.datetime.utcnow()
    alerts = []
    seen = set()
    for k in d.keys():
        if k.startswith("_"):
            continue
        seen.add(k)
        r = d[k]
        if r.get("status") in ("failed", "empty", "guard_regression"):
            alerts.append({"key": k, "kind": r["status"], "at": _now(),
                           "detail": (r.get("error") or "")[:200]})
        lok = r.get("last_ok_at")
        cad = r.get("cadence_days") or 31
        if lok:
            age = (now - datetime.datetime.fromisoformat(lok.rstrip("Z"))).total_seconds() / 86400
            if age > cad * 2 + 1:
                alerts.append({"key": k, "kind": "stale", "at": _now(),
                               "detail": f"last_ok {age:.1f}d ago vs cadence {cad}d"})
    never = [e["key"] for e in REG if e["key"] not in seen]
    for a in alerts:
        print(f"🚨🚨 FRESHNESS ALERT [{a['kind']}] {a['key']}: {a['detail']}", flush=True)
    if never:
        print(f"ℹ️  never-run sources (no refresh recorded yet): {never}", flush=True)
    d["_alerts"] = alerts
    _write_freshness(d)
    fed.commit()
    return {"alerts": alerts, "never_run": never, "tracked": len(seen)}

# ---------------- the dispatcher cron ----------------
# One scheduled function (workspace cron budget: 5 total, 3 used by other apps).
# Fires daily and derives the due buckets from the date; run_bucket is spawned
# per bucket so a long weekly run never delays the daily set.
@app.function(image=img, timeout=600, schedule=modal.Cron("0 9 * * *"))
def dispatch():
    import datetime
    t = datetime.date.today()
    due = ["daily"]
    if t.weekday() == 0:
        due.append("weekly")
    # monthly sources are SHARDED across 28 days rather than all firing on the 1st
    monthly_shard = (t.day - 1) % 28
    if t.day == 2 and t.month in (1, 4, 7, 10):
        due.append("quarterly")
    if t.day == 3 and t.month == 1:
        due.append("annual")
    for b in due:
        run_bucket.spawn(b)
    run_bucket.spawn("monthly", "", monthly_shard)
    # SEARCH catches up weekly: partitions are already live on every other endpoint,
    # and the FTS rebuild is our most expensive job, so it runs Sundays and only when
    # the dirty counter says data actually changed.
    if t.weekday() == 6:
        reindex.spawn()
    print(f"dispatched buckets: {due} + monthly shard {monthly_shard}/28", flush=True)
    return due + [f"monthly[shard {monthly_shard}]"]

# ---------------- registry emission (repo truth) ----------------
@app.local_entrypoint()
def main(step: str = "registry", bucket: str = "", only: str = ""):
    import json, os
    if step == "registry":
        here = os.path.dirname(os.path.abspath(__file__))
        out = os.path.join(os.path.dirname(here), "data", "refresh_registry.json")
        json.dump({"generated_at": "deploy-time", "buckets": {
            b: [e for e in REG if e["bucket"] == b]
            for b in ("daily", "weekly", "monthly", "quarterly", "annual")}},
            open(out, "w"), indent=1)
        from collections import Counter
        print(f"refresh registry -> {out}")
        print(dict(Counter(e["bucket"] for e in REG)),
              "| served entries:", sum(1 for e in REG if e.get("merge")),
              "| staged-only:", sum(1 for e in REG if not e.get("merge")))
    elif step == "run":
        print(run_bucket.remote(bucket, only))
    elif step == "monitor":
        print(monitor.remote())
