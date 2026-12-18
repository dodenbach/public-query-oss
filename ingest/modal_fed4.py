#!/usr/bin/env python3
"""
SOURCE EXPANSION pass 4 (pq-fed4): SEC EDGAR filings + alcohol/cannabis licenses
+ eviction records (property-side).

1) gov:sec_filings — EDGAR quarterly form.idx 2015..now, BUSINESS-FORM WHITELIST
   (10-K/10-Q/8-K/S-*/424B/DEF 14A/13D-G/13F/D/1-A/C/6-K/20-F...). Insider forms
   3/4/5/144 NEVER pulled (person-level). SC 13D/G rows kept only with a
   business-token filer name (individual activists dropped at ingest — no person
   index). CIK in attributes -> strong-ID canonical resolution (CIK: branch)
   crosswalks filings onto the existing federal:sec_edgar filer entities.
2) gov:sec_formd — Form D structured data sets (quarterly TSV zips): private
   issuers raising capital, name+address+CIK+amounts. RELATEDPERSONS.tsv is
   NEVER read (natural persons). Nationwide parcel attach by issuer address.
3) Licenses — official state Socrata portals, live-verified columns:
   NY SLA active liquor (9s3h-dpkz), CT liquor permits (gwv2-eswx), WA LCB
   cannabis (brpd-b6zd) + liquor (9dee-kzm5) renewals, TX TABC (7hf9-qc9f),
   CO liquor (ier5-5ms2, source publishes no dates — kept dateless, honest).
   Individual licensees are name-withheld at serve (is_biz mask).
4) Evictions — PROPERTY-SIDE ONLY. NYC executed evictions (6z8x-wfk4): BBL
   parcel key + executed date + residential/commercial flag; the marshal-name
   person columns are never selected. SF eviction notices (5cei-gny5):
   address + file date + cause flags (SF publishes block-rounded addresses).
   Neither publishes plaintiff names; no open US jurisdiction publishes
   record-level eviction filings WITH plaintiff names as redistributable bulk
   (Louisville's Socrata dataset is gone; Eviction Lab is an aggregator with
   restricted terms; court portals are search-only) -> the LANDLORD edge is
   delivered via the parcel->owner JOIN (evictions per owned parcel), never via
   tenant/defendant data. Tenants are structurally absent from these sources.

DEFERRED (documented, not scraped): direct plaintiff-name eviction bulk (no
open source); CA ABC + most state cannabis regulators (MI/OR/CA publish
search-only or Excel-without-terms — not verified redistributable this pass).
"""
import modal

app = modal.App("pq-fed4")
img = modal.Image.debian_slim().pip_install("duckdb==1.1.3", "requests", "certifi")
fed = modal.Volume.from_name("pq-federal-bulk")
UA = {"User-Agent": "public-query research (public data; contact you@example.com)"}

MACROS = r"""
CREATE OR REPLACE MACRO collapse(x) AS regexp_replace(upper(trim(x)),'\s+',' ','g');
CREATE OR REPLACE MACRO stdsuf(x) AS regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(x,'\bAVENUE\b','AVE'),'\bSTREET\b','ST'),'\bBOULEVARD\b','BLVD'),'\bDRIVE\b','DR'),'\bROAD\b','RD'),'\bPLACE\b','PL'),'\bCOURT\b','CT'),'\bPARKWAY\b','PKWY'),'\bTERRACE\b','TER');
CREATE OR REPLACE MACRO base(x) AS coalesce(nullif(regexp_extract(stdsuf(collapse(x)),'^(.*\s(?:ST|AVE|AV|BLVD|DR|RD|PL|CT|LN|PKWY|TER|WAY|HWY|SQ|PLZ|CIR|XING|ROW|PATH|PT|TRL|WALK))(?:\s|$)',1),''),stdsuf(collapse(x)));
CREATE OR REPLACE MACRO entkey(x) AS regexp_replace(regexp_replace(collapse(x),'[.,]',''),'\b(LLC|L L C|INC|INCORPORATED|CORP|CORPORATION|CO|LP|LLP|LTD|COMPANY)\b$','');
CREATE OR REPLACE MACRO bizname(x) AS regexp_matches(upper(coalesce(x,'')),
  '\b(LLC|L\.?L\.?C|INC|CORP|CORPORATION|COMPANY|LTD|LIMITED|LP|LLP|LLLP|PLC|PLLC|PC|TRUST|BANK|GROUP|HOLDINGS?|PARTNERS?|CAPITAL|FUND|VENTURES?|ENTERPRISES?|ASSOCIATES?|MANAGEMENT|ADVISORS?|SOLUTIONS|SERVICES|SYSTEMS|TECHNOLOGIES|INDUSTRIES|INTERNATIONAL|FOUNDATION|INSTITUTE|UNIVERSITY|CHURCH|FARMS?|BRANDS|LABS?|MEDIA|REALTY|PROPERTIES|DEVELOPMENT|CONSTRUCTION|RESTAURANT|CAFE|TAVERN|BREWING|BREWERY|DISTILL|WINERY|VINEYARD|CELLARS|SPIRITS|LIQUORS?|WINES?|MARKET|GROCERY|DELI|PIZZA|GRILL|CLUB|HOTEL|MOTEL|INN\b)')
"""

# business-form whitelist: person filings (3/4/5/144) are never in this set
FORMS = ("10-K", "10-K/A", "10-Q", "10-Q/A", "8-K", "8-K/A", "20-F", "40-F", "6-K",
         "S-1", "S-1/A", "S-3", "S-3/A", "S-4", "S-4/A", "F-1", "F-1/A",
         "424B1", "424B2", "424B3", "424B4", "424B5", "DEF 14A", "DEFM14A", "PRE 14A",
         "SC 13D", "SC 13D/A", "SC 13G", "SC 13G/A", "13F-HR", "13F-HR/A",
         "D", "D/A", "1-A", "1-A/A", "C", "C/A", "CB", "N-CSR", "N-2", "X-17A-5", "ARS")


def _con():
    import duckdb
    con = duckdb.connect()
    con.execute("PRAGMA threads=8")
    con.execute(MACROS)
    return con


def _get(url, dst=None, tries=4, timeout=600):
    import requests, time
    last = None
    for _ in range(tries):
        try:
            r = requests.get(url, headers=UA, timeout=timeout, stream=bool(dst))
            if r.status_code == 200:
                if dst:
                    with open(dst, "wb") as f:
                        for ch in r.iter_content(1 << 22):
                            f.write(ch)
                    return dst
                return r
            last = f"http {r.status_code}"
        except Exception as e:
            last = str(e)[:80]
        time.sleep(3)
    raise RuntimeError(f"GET {url}: {last}")


@app.function(image=img, volumes={"/out": fed}, timeout=10800, cpu=8.0, memory=32768)
def sec_filings(y0: int = 2015):
    """EDGAR form.idx quarters y0..now -> gov:sec_filings (whitelisted business
    forms, one record per filing, CIK strong-ID in attributes)."""
    import os, json, datetime, time
    rows_path = "/tmp/filings.jsonl"
    now = datetime.date.today()
    qtrs = [(y, q) for y in range(y0, now.year + 1) for q in (1, 2, 3, 4)
            if (y, q) <= (now.year, (now.month - 1) // 3 + 1)]
    allowed = set(FORMS)
    n_raw = n_kept = 0
    with open(rows_path, "w") as out:
        for y, q in qtrs:
            url = f"https://www.sec.gov/Archives/edgar/full-index/{y}/QTR{q}/form.idx"
            try:
                txt = _get(url).text
            except Exception as e:
                print(f"  {y}Q{q}: {str(e)[:80]}", flush=True)
                continue
            import re as _re
            lines = txt.splitlines()
            hdr = next((i for i, l in enumerate(lines) if l.startswith("Form Type")), None)
            if hdr is None:
                continue
            # data rows are NOT aligned to the header columns (offset varies) ->
            # split the form off at the first 2+ spaces, then tokenize the tail
            # from the RIGHT (name | cik | yyyy-mm-dd | path)
            for l in lines[hdr + 2:]:
                parts = l.split("  ", 1)
                if len(parts) < 2:
                    continue
                form = parts[0].strip()
                n_raw += 1
                if form not in allowed:
                    continue
                toks = parts[1].rsplit(None, 3)
                if len(toks) != 4:
                    continue
                name, cik, date, fn = toks[0].strip(), toks[1], toks[2], toks[3]
                if not cik.isdigit() or not _re.match(r"\d{4}-\d{2}-\d{2}$", date):
                    continue
                acc = fn.rsplit("/", 1)[-1].replace(".txt", "")
                out.write(json.dumps({"form": form, "name": name, "cik": cik,
                                      "date": date, "acc": acc}) + "\n")
                n_kept += 1
            print(f"  {y}Q{q}: kept so far {n_kept:,}", flush=True)
            time.sleep(0.3)   # SEC politeness
    con = _con()
    con.execute(f"""CREATE OR REPLACE TABLE t AS
      SELECT * FROM read_json('{rows_path}', format='newline_delimited',
        columns={{'form':'VARCHAR','name':'VARCHAR','cik':'VARCHAR','date':'VARCHAR','acc':'VARCHAR'}})""")
    # 13D/G filers can be natural-person activists: business-token required there
    con.execute("""CREATE OR REPLACE TABLE k AS SELECT * FROM t
      WHERE NOT (form LIKE 'SC 13%' AND NOT bizname(name))""")
    con.execute("""COPY (
      SELECT 'gov:sec_filings:'||acc||':'||cik record_id, 'gov:sec_filings' dataset,
        'sec_filing' dataset_type, 'US Federal' jurisdiction, 'entity' key_type,
        'SEC FILING '||form||' — '||collapse(name) title,
        TRY_CAST(date AS DATE) event_date, NULL address, NULL address_base, NULL parcel,
        NULL::DOUBLE lat, NULL::DOUBLE lon, collapse(name) entity_name, entkey(name) entity_key,
        form status, NULL::DOUBLE amount,
        json_object('cik', CAST(TRY_CAST(cik AS BIGINT) AS VARCHAR), 'form', form, 'accession', acc,
                    'url', 'https://www.sec.gov/Archives/edgar/data/'||cik||'/'||acc||'.txt') attributes,
        'sec_edgar_index' source_dataset, 'https://www.sec.gov/Archives/edgar/full-index/' source_url,
        'SEC EDGAR full index (federal public domain, 17 USC 105)' source_license,
        'entity_name' provenance, 0.95 confidence, now()::VARCHAR pulled_at
      FROM (SELECT *, row_number() OVER (PARTITION BY acc, cik) rn FROM k) WHERE rn = 1
    ) TO '/out/gov_sec_filings.parquet' (FORMAT PARQUET)""")
    fed.commit()
    r = con.execute("""SELECT count(*), count(DISTINCT json_extract_string(attributes,'$.cik')),
        CAST(min(event_date) AS VARCHAR), CAST(max(event_date) AS VARCHAR)
      FROM read_parquet('/out/gov_sec_filings.parquet')""").fetchone()
    print(f"sec_filings: {r[0]:,} filings ({n_raw:,} raw) | {r[1]:,} CIKs | {r[2]}..{r[3]}", flush=True)
    return list(r)


@app.function(image=img, volumes={"/out": fed}, timeout=7200, cpu=8.0, memory=32768)
def sec_formd(q0: str = "2019q1"):
    """Form D structured data sets q0..now -> gov:sec_formd (private-offering
    issuers, name+address+CIK+amounts). RELATEDPERSONS.tsv never read."""
    import os, io, json, zipfile, datetime, shutil
    d = "/tmp/formd"
    shutil.rmtree(d, ignore_errors=True); os.makedirs(d)
    now = datetime.date.today()
    y0, qq0 = int(q0[:4]), int(q0[-1])
    qtrs = [(y, q) for y in range(y0, now.year + 1) for q in (1, 2, 3, 4)
            if (y, q) >= (y0, qq0) and (y, q) <= (now.year, (now.month - 1) // 3 + 1)]
    got = []
    for y, q in qtrs:
        for pat in (f"https://www.sec.gov/files/structureddata/data/form-d-data-sets/{y}q{q}_d.zip",
                    f"https://www.sec.gov/files/dera/data/form-d-data-sets/{y}q{q}_d.zip"):
            try:
                _get(pat, f"{d}/{y}q{q}.zip")
                got.append((y, q))
                break
            except Exception:
                continue
    print(f"formd quarters fetched: {len(got)}/{len(qtrs)}", flush=True)
    for y, q in got:
        sub = f"{d}/x{y}q{q}"
        with zipfile.ZipFile(f"{d}/{y}q{q}.zip") as z:
            for nm in z.namelist():
                b = nm.rsplit("/", 1)[-1].upper()
                if b in ("FORMDSUBMISSION.TSV", "ISSUERS.TSV", "OFFERING.TSV"):
                    z.extract(nm, sub)   # RELATEDPERSONS.tsv intentionally never extracted
    con = _con()
    for tbl, fn in (("sub", "FORMDSUBMISSION.tsv"), ("iss", "ISSUERS.tsv"), ("off", "OFFERING.tsv")):
        con.execute(f"""CREATE OR REPLACE TABLE {tbl} AS
          SELECT * FROM read_csv('{d}/x*/**/{fn}', delim='\t', header=true, all_varchar=true,
                                 union_by_name=true, ignore_errors=true, null_padding=true)""")
    con.execute("""COPY (
      SELECT 'gov:sec_formd:'||s.ACCESSIONNUMBER record_id, 'gov:sec_formd' dataset,
        'sec_filing' dataset_type, 'US Federal' jurisdiction, 'entity' key_type,
        'SEC FORM D OFFERING — '||collapse(i.ENTITYNAME) title,
        coalesce(TRY_CAST(s.FILING_DATE AS DATE), CAST(try_strptime(s.FILING_DATE,'%d-%b-%Y') AS DATE)) event_date,
        collapse(trim(coalesce(i.STREET1,'')||' '||coalesce(i.CITY,''))) address,
        base(trim(coalesce(i.STREET1,'')||' '||coalesce(i.CITY,''))) address_base,
        NULL parcel, NULL::DOUBLE lat, NULL::DOUBLE lon,
        collapse(i.ENTITYNAME) entity_name, entkey(i.ENTITYNAME) entity_key,
        'form-d' status, TRY_CAST(o.TOTALAMOUNTSOLD AS DOUBLE) amount,
        json_object('cik', CAST(TRY_CAST(i.CIK AS BIGINT) AS VARCHAR), 'accession', s.ACCESSIONNUMBER,
          'entity_type', i.ENTITYTYPE, 'state', i.STATEORCOUNTRY, 'zip', i.ZIPCODE,
          'offering_total', o.TOTALOFFERINGAMOUNT, 'amount_sold', o.TOTALAMOUNTSOLD,
          'industry', o.INDUSTRYGROUPTYPE) attributes,
        'sec_formd' source_dataset,
        'https://www.sec.gov/data-research/sec-markets-data/form-d-data-sets' source_url,
        'SEC Form D data sets (federal public domain, 17 USC 105)' source_license,
        'entity+address' provenance, 0.95 confidence, now()::VARCHAR pulled_at
      FROM iss i
      JOIN sub s USING (ACCESSIONNUMBER)
      LEFT JOIN off o USING (ACCESSIONNUMBER)
      WHERE i.ENTITYNAME IS NOT NULL AND trim(i.ENTITYNAME) <> ''
      QUALIFY row_number() OVER (PARTITION BY s.ACCESSIONNUMBER) = 1
    ) TO '/out/gov_sec_formd.parquet' (FORMAT PARQUET)""")
    fed.commit()
    r = con.execute("""SELECT count(*), count(DISTINCT entity_key),
        CAST(min(event_date) AS VARCHAR), CAST(max(event_date) AS VARCHAR),
        sum(amount) FROM read_parquet('/out/gov_sec_formd.parquet')""").fetchone()
    print(f"formd: {r[0]:,} offerings | {r[1]:,} issuers | {r[2]}..{r[3]} | ${(r[4] or 0)/1e9:,.0f}B sold", flush=True)
    return [r[0], r[1], r[2], r[3]]


# ---- license + eviction specs (columns LIVE-VERIFIED 2026-08-01) ----
def _soc_rows(dom, ds, select=None, where=None):
    import json, urllib.parse
    page, off, out = 50000, 0, []
    while True:
        p = {"$limit": page, "$offset": off, "$order": ":id"}
        if select:
            p["$select"] = select
        if where:
            p["$where"] = where
        u = f"https://{dom}/resource/{ds}.json?" + urllib.parse.urlencode(p)
        d = _get(u, timeout=300).json()
        out += d
        if len(d) < page:
            break
        off += len(d)
    return out


LIC = {
 "ny_liquor_licenses": dict(dom="data.ny.gov", ds="9s3h-dpkz", st="NY", cat="alcohol",
   name="legalname", addr=("actualaddressofpremises", "city"), zipc="zipcode",
   lid="licensepermitid", ltype="type", issue="originalissuedate", expire="expirationdate",
   status=None, lic="NY State Liquor Authority active licenses (data.ny.gov, open — no restriction on use or reuse)"),
 "ct_liquor_permits": dict(dom="data.ct.gov", ds="gwv2-eswx", st="CT", cat="alcohol",
   name="backer", addr=("backer_address", "backer_city"), zipc="backer_zip",
   lid="credential", ltype="credential", issue="effective_date", expire="expire_date",
   status="status", dba="dba", lic="CT Dept of Consumer Protection liquor permits (data.ct.gov open data)"),
 "wa_cannabis_licenses": dict(dom="data.wa.gov", ds="brpd-b6zd", st="WA", cat="cannabis",
   name="tradename", addr=("streetaddress", "city"), zipc="zipcode",
   lid="license", ltype="l_a_type", issue="renewaldate", expire=None,
   status=None, ubi="ubi", lic="WA Liquor & Cannabis Board licensed businesses (data.wa.gov open data)"),
 "wa_liquor_licenses": dict(dom="data.wa.gov", ds="9dee-kzm5", st="WA", cat="alcohol",
   name="tradename", addr=("streetaddress", "city"), zipc="zipcode",
   lid="license", ltype="privdesc01", issue="renewaldate", expire=None,
   status=None, ubi="ubi", lic="WA Liquor & Cannabis Board licensed businesses (data.wa.gov open data)"),
 "tx_tabc_licenses": dict(dom="data.texas.gov", ds="7hf9-qc9f", st="TX", cat="alcohol",
   name="owner", addr=("address", "city"), zipc="zip",
   lid="license_id", ltype="license_type", issue="original_issue_date", expire="expiration_date",
   status="license_status", dba="trade_name", lic="TX Alcoholic Beverage Commission license roster (data.texas.gov open data)"),
 "co_liquor_licenses": dict(dom="data.colorado.gov", ds="ier5-5ms2", st="CO", cat="alcohol",
   name="licensee_name", addr=("street_address", "city"), zipc="zip",
   lid="license_number", ltype="license_type", issue=None, expire=None,
   status=None, dba="doing_business_as", lic="CO Dept of Revenue liquor licenses (data.colorado.gov open data; source publishes no dates)"),
}


@app.function(image=img, volumes={"/out": fed}, timeout=7200, cpu=4.0, memory=16384)
def licenses(only: str = ""):
    """Alcohol + cannabis license rosters -> one CANON staged file per state
    source. Individual licensees pass through and are name-withheld at serve."""
    import json
    con = _con()
    out = []
    for key, s in LIC.items():
        if only and only != key:
            continue
        rows = _soc_rows(s["dom"], s["ds"])
        jl = f"/tmp/{key}.jsonl"
        with open(jl, "w") as f:
            for r in rows:
                f.write(json.dumps(r) + "\n")
        g = lambda c: f"json_extract_string(line,'$.{c}')" if c else "NULL"
        a1, a2 = s["addr"]
        addr = f"trim(coalesce({g(a1)},'')||' '||coalesce({g(a2)},''))"
        dba = g(s.get("dba"))
        con.execute(f"""CREATE OR REPLACE TABLE lines AS SELECT line FROM read_csv('{jl}',
          delim=chr(31), header=false, quote='', columns={{'line':'VARCHAR'}}, ignore_errors=true)""")
        con.execute(f"""COPY (
          SELECT * FROM (
          SELECT '{key}:'||coalesce(nullif({g(s['lid'])},''), CAST(row_number() OVER () AS VARCHAR)) record_id,
            '{key}' dataset, 'business_license' dataset_type, '{s['st']} (state)' jurisdiction,
            'entity' key_type,
            upper('{s['cat']}')||' LICENSE ('||coalesce({g(s['ltype'])},'')||') — '||collapse({g(s['name'])}) title,
            coalesce(TRY_CAST({g(s['issue'])} AS DATE),
                     CAST(try_strptime({g(s['issue'])},'%m/%d/%Y') AS DATE)) event_date,
            collapse({addr}) address, base({addr}) address_base, NULL parcel,
            NULL::DOUBLE lat, NULL::DOUBLE lon,
            collapse({g(s['name'])}) entity_name, entkey({g(s['name'])}) entity_key,
            {g(s['status'])} status, NULL::DOUBLE amount,
            json_object('category','{s['cat']}','license_id',{g(s['lid'])},'license_type',{g(s['ltype'])},
              'issue_date',{g(s['issue'])},'expiration_date',{g(s['expire'])},'dba',{dba},
              'ubi',{g(s.get('ubi'))},'zip',{g(s['zipc'])},'state','{s['st']}') attributes,
            '{s['ds']}' source_dataset, 'https://{s['dom']}/d/{s['ds']}' source_url,
            '{s['lic']}' source_license,
            'entity+address' provenance, 0.9 confidence, now()::VARCHAR pulled_at
          FROM lines
          WHERE coalesce(trim({g(s['name'])}),'') <> '')
          QUALIFY row_number() OVER (PARTITION BY record_id) = 1
        ) TO '/out/lic_{key}.parquet' (FORMAT PARQUET)""")
        n, dmin, dmax = con.execute(f"""SELECT count(*), CAST(min(event_date) AS VARCHAR),
            CAST(max(event_date) AS VARCHAR) FROM read_parquet('/out/lic_{key}.parquet')""").fetchone()
        out.append({"key": key, "rows": n, "dates": f"{dmin}..{dmax}"})
        print(f"  {key:24} {n:>9,} rows | {dmin}..{dmax}", flush=True)
    fed.commit()
    return out


@app.function(image=img, volumes={"/out": fed}, timeout=3600, cpu=4.0, memory=16384)
def evictions():
    """Property-side eviction records. NYC executed evictions (BBL parcel key;
    marshal person-name columns never selected) + SF eviction notices
    (block-rounded addresses + cause flags). No plaintiff/defendant names exist
    in either source."""
    import json
    con = _con()
    out = []
    # NYC — select ONLY the non-person columns
    rows = _soc_rows("data.cityofnewyork.us", "6z8x-wfk4",
                     select="court_index_number,docket_number,eviction_address,eviction_apt_num,"
                            "eviction_zip,executed_date,residential_commercial_ind,borough,bbl,"
                            "ejectment,eviction_possession,latitude,longitude")
    with open("/tmp/nyc_ev.jsonl", "w") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")
    con.execute("""CREATE OR REPLACE TABLE lines AS SELECT line FROM read_csv('/tmp/nyc_ev.jsonl',
      delim=chr(31), header=false, quote='', columns={'line':'VARCHAR'}, ignore_errors=true)""")
    g = lambda c: f"json_extract_string(line,'$.{c}')"
    con.execute(f"""COPY (
      SELECT * FROM (
      SELECT 'nyc_evictions:'||coalesce(nullif({g('court_index_number')},''), CAST(row_number() OVER () AS VARCHAR))
               ||':'||coalesce({g('docket_number')},'') record_id,
        'nyc_evictions' dataset, 'eviction_filing' dataset_type, 'New York City' jurisdiction,
        'place' key_type,
        'EXECUTED EVICTION ('||coalesce({g('residential_commercial_ind')},'')||') — '||
          collapse(trim(coalesce({g('eviction_address')},'')||' '||coalesce({g('borough')},''))) title,
        TRY_CAST({g('executed_date')} AS DATE) event_date,
        collapse(trim(coalesce({g('eviction_address')},'')||' '||coalesce({g('borough')},''))) address,
        base(trim(coalesce({g('eviction_address')},'')||' '||coalesce({g('borough')},''))) address_base,
        NULL parcel, TRY_CAST({g('latitude')} AS DOUBLE) lat, TRY_CAST({g('longitude')} AS DOUBLE) lon,
        NULL entity_name, NULL entity_key,
        {g('residential_commercial_ind')} status, NULL::DOUBLE amount,
        json_object('bbl',{g('bbl')},'court_index_number',{g('court_index_number')},
          'zip',{g('eviction_zip')},'apt',{g('eviction_apt_num')},'borough',{g('borough')},
          'ejectment',{g('ejectment')},'possession',{g('eviction_possession')},'state','NY') attributes,
        '6z8x-wfk4' source_dataset, 'https://data.cityofnewyork.us/d/6z8x-wfk4' source_url,
        'NYC Open Data — DOI city marshal executed evictions (open)' source_license,
        'property_record(parcel-key)' provenance, 0.9 confidence, now()::VARCHAR pulled_at
      FROM lines)
      QUALIFY row_number() OVER (PARTITION BY record_id) = 1
    ) TO '/out/ev_nyc_evictions.parquet' (FORMAT PARQUET)""")
    n, dmin, dmax = con.execute("""SELECT count(*), CAST(min(event_date) AS VARCHAR),
        CAST(max(event_date) AS VARCHAR) FROM read_parquet('/out/ev_nyc_evictions.parquet')""").fetchone()
    out.append({"key": "nyc_evictions", "rows": n, "dates": f"{dmin}..{dmax}"})
    print(f"  nyc_evictions {n:,} | {dmin}..{dmax}", flush=True)
    # SF notices
    rows = _soc_rows("data.sfgov.org", "5cei-gny5",
                     select="eviction_id,address,city,zip,file_date,non_payment,breach,nuisance,"
                            "illegal_use,owner_move_in,demolition,ellis_act_withdrawal,development,"
                            "condo_conversion,substantial_rehab,late_payments")
    with open("/tmp/sf_ev.jsonl", "w") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")
    con.execute("""CREATE OR REPLACE TABLE lines AS SELECT line FROM read_csv('/tmp/sf_ev.jsonl',
      delim=chr(31), header=false, quote='', columns={'line':'VARCHAR'}, ignore_errors=true)""")
    con.execute(f"""COPY (
      SELECT * FROM (
      SELECT 'sf_eviction_notices:'||coalesce(nullif({g('eviction_id')},''), CAST(row_number() OVER () AS VARCHAR)) record_id,
        'sf_eviction_notices' dataset, 'eviction_filing' dataset_type, 'San Francisco, CA' jurisdiction,
        'place' key_type,
        'EVICTION NOTICE — '||collapse(trim(coalesce({g('address')},'')||' SAN FRANCISCO')) title,
        TRY_CAST({g('file_date')} AS DATE) event_date,
        collapse(trim(coalesce({g('address')},'')||' SAN FRANCISCO')) address,
        base(trim(coalesce({g('address')},'')||' SAN FRANCISCO')) address_base,
        NULL parcel, NULL::DOUBLE lat, NULL::DOUBLE lon, NULL entity_name, NULL entity_key,
        NULL status, NULL::DOUBLE amount,
        json_object('zip',{g('zip')},'non_payment',{g('non_payment')},'breach',{g('breach')},
          'nuisance',{g('nuisance')},'owner_move_in',{g('owner_move_in')},
          'ellis_act',{g('ellis_act_withdrawal')},'demolition',{g('demolition')},'state','CA') attributes,
        '5cei-gny5' source_dataset, 'https://data.sfgov.org/d/5cei-gny5' source_url,
        'SF Rent Board eviction notices (DataSF open data; addresses block-rounded by the city)' source_license,
        'address_only' provenance, 0.8 confidence, now()::VARCHAR pulled_at
      FROM lines)
      QUALIFY row_number() OVER (PARTITION BY record_id) = 1
    ) TO '/out/ev_sf_eviction_notices.parquet' (FORMAT PARQUET)""")
    n, dmin, dmax = con.execute("""SELECT count(*), CAST(min(event_date) AS VARCHAR),
        CAST(max(event_date) AS VARCHAR) FROM read_parquet('/out/ev_sf_eviction_notices.parquet')""").fetchone()
    out.append({"key": "sf_eviction_notices", "rows": n, "dates": f"{dmin}..{dmax}"})
    print(f"  sf_eviction_notices {n:,} | {dmin}..{dmax}", flush=True)
    fed.commit()
    return out


@app.local_entrypoint()
def main(step: str = "licenses"):
    if step == "sec_filings":
        print(sec_filings.remote())
    elif step == "sec_formd":
        print(sec_formd.remote())
    elif step == "licenses":
        print(licenses.remote())
    elif step == "evictions":
        print(evictions.remote())
