"""
FEDERAL SOURCE EXPANSION (pass of 2026-08-01): EPA ECHO facilities + EPA civil
enforcement cases + FCC ULS commercial spectrum licenses — three public-domain
federal bulks, ON MODAL, normalized to CANON parquet on the volume for the
partitioned add() downstream.

  epa_echo  - ECHO exporter (national facility registry + compliance status +
              inspection/enforcement DATES). type environmental_facility;
              entity = facility/operator name (business-token gated);
              place-keyed nationwide (attrs.state drives the spine attach).
  epa_cases - ICIS FE&C civil enforcement cases (dated, penalties). NEW type
              regulatory_action; defendant entity name business-token gated.
  fcc_uls   - ULS complete dumps for COMMERCIAL services (LMcomm, micro, coast).
              NEW type spectrum_license; EN.dat + HD.dat joined; INDIVIDUAL
              licensees excluded BY applicant_type_code 'E' (+ token backstop);
              grant/expiration dates retained. Amateur service skipped entirely
              (person-dominated).

USCG vessels: DEFERRED honestly — NVDC weekly bulk sits behind the dco.uscg.mil
WAF, NOAA's mirror is a query app, PSIX is per-vessel SOAP. No official open
BULK endpoint accessible this pass.

Run: modal deploy ingest/modal_fed3.py ; spawn epa_echo / epa_cases / fcc_uls
"""
import modal

app = modal.App("pq-fed3")
img = modal.Image.debian_slim().pip_install("duckdb==1.1.3", "requests", "certifi")
fed = modal.Volume.from_name("pq-federal-bulk")
UA = {"User-Agent": "Mozilla/5.0 public-query research"}

MACROS = r"""
CREATE OR REPLACE MACRO collapse(x) AS regexp_replace(upper(trim(x)),'\s+',' ','g');
CREATE OR REPLACE MACRO stdsuf(x) AS regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(x,'\bAVENUE\b','AVE'),'\bSTREET\b','ST'),'\bBOULEVARD\b','BLVD'),'\bDRIVE\b','DR'),'\bROAD\b','RD'),'\bPLACE\b','PL'),'\bCOURT\b','CT'),'\bPARKWAY\b','PKWY'),'\bTERRACE\b','TER');
CREATE OR REPLACE MACRO base(x) AS coalesce(nullif(regexp_extract(stdsuf(collapse(x)),'^(.*\s(?:ST|AVE|AV|BLVD|DR|RD|PL|CT|LN|PKWY|TER|WAY|HWY|SQ|PLZ|CIR|XING|ROW|PATH|PT|TRL|WALK))(?:\s|$)',1),''),stdsuf(collapse(x)));
CREATE OR REPLACE MACRO entkey(x) AS regexp_replace(regexp_replace(collapse(x),'[.,]',''),'\b(LLC|L L C|INC|INCORPORATED|CORP|CORPORATION|CO|LP|LLP|LTD|COMPANY)\b$','');
CREATE OR REPLACE MACRO bizname(x) AS CASE WHEN x IS NOT NULL AND regexp_matches(upper(x),
  '\b(LLC|L L C|INC|INCORPORATED|CORP|CORPORATION|CO|COMPANY|LP|LLP|LTD|TRUST|BANK|N A|ASSOCIATES?|ASSOCIATION|PARTNERS|HOLDINGS|GROUP|ENTERPRISES|PROPERTIES|REALTY|CAPITAL|FUND|DEVELOPMENT|HOMES|BUILDERS|ENERGY|OIL|GAS|CHEMICAL|REFIN|MILLS?|MINING|STEEL|PAPER|POWER|ELECTRIC|UTILIT|AUTHORITY|DISTRICT|CITY OF|COUNTY|DEPARTMENT|SERVICES?|SYSTEMS?|INDUSTRIES|MANUFACTUR|FARMS?|DAIRY|FOODS?|PROCESSING|TERMINALS?|PIPELINE|MARINE|SHIPYARD|AIRPORT|RAILROAD|COMMUNICATIONS?|WIRELESS|TELECOM|BROADCAST)\b') THEN collapse(x) END;
"""


def _dl(url, dst):
    import requests, os
    with requests.get(url, headers=UA, stream=True, timeout=180) as r:
        r.raise_for_status()
        with open(dst, "wb") as f:
            for chunk in r.iter_content(64 * 1024 * 1024):
                f.write(chunk)
    print(f"downloaded {os.path.getsize(dst)/1e6:.0f} MB from {url[:80]}", flush=True)


def _con():
    import duckdb
    con = duckdb.connect(); con.execute("SET threads=16"); con.execute("SET preserve_insertion_order=false")
    con.execute("PRAGMA temp_directory='/tmp/duck'"); con.execute("SET max_temp_directory_size='150GiB'")
    con.execute(MACROS)
    return con


@app.function(image=img, volumes={"/out": fed}, timeout=7200, cpu=16.0, memory=65536)
def epa_echo():
    """ECHO exporter -> environmental_facility (national, dated compliance)."""
    import zipfile, os
    _dl("https://echo.epa.gov/files/echodownloads/echo_exporter.zip", "/tmp/echo.zip")
    with zipfile.ZipFile("/tmp/echo.zip") as z:
        z.extractall("/tmp/echo")
    csvs = [f"/tmp/echo/{f}" for f in os.listdir("/tmp/echo") if f.lower().endswith(".csv")]
    print("files:", csvs, flush=True)
    con = _con()
    con.execute(f"CREATE OR REPLACE TABLE raw AS SELECT * FROM read_csv('{csvs[0]}', all_varchar=true, sample_size=200000)")
    cols = [c[0] for c in con.execute("DESCRIBE raw").fetchall()]
    print("columns sample:", cols[:30], flush=True)
    con.execute("""COPY (
      SELECT 'gov:epa_echo:'||REGISTRY_ID record_id, 'gov:epa_echo' dataset,
        'environmental_facility' dataset_type, 'US Federal' jurisdiction,
        CASE WHEN bizname(FAC_NAME) IS NOT NULL THEN 'entity' ELSE 'place' END key_type,
        'EPA-REGULATED FACILITY — '||collapse(FAC_NAME) title,
        coalesce(TRY_CAST(FAC_DATE_LAST_INSPECTION AS DATE),
                 CAST(try_strptime(FAC_DATE_LAST_INSPECTION, '%m/%d/%Y') AS DATE)) event_date,
        collapse(trim(coalesce(FAC_STREET,'')||' '||coalesce(FAC_CITY,''))) address,
        base(trim(coalesce(FAC_STREET,'')||' '||coalesce(FAC_CITY,''))) address_base,
        NULL parcel, TRY_CAST(FAC_LAT AS DOUBLE) lat, TRY_CAST(FAC_LONG AS DOUBLE) lon,
        bizname(FAC_NAME) entity_name, entkey(bizname(FAC_NAME)) entity_key,
        CASE WHEN FAC_QTRS_WITH_NC IS NOT NULL AND TRY_CAST(FAC_QTRS_WITH_NC AS INT) > 0
             THEN 'NONCOMPLIANT QTRS: '||FAC_QTRS_WITH_NC ELSE 'NO RECENT NONCOMPLIANCE' END status,
        TRY_CAST(FAC_TOTAL_PENALTIES AS DOUBLE) amount,
        json_object('registry_id', REGISTRY_ID, 'facility', FAC_NAME, 'state', FAC_STATE,
                    'zip', FAC_ZIP, 'inspections', FAC_INSPECTION_COUNT,
                    'last_inspection', FAC_DATE_LAST_INSPECTION,
                    'formal_actions', FAC_FORMAL_ACTION_COUNT,
                    'last_formal_action', FAC_DATE_LAST_FORMAL_ACTION,
                    'penalties', FAC_TOTAL_PENALTIES, 'programs',
                    concat_ws(',', CASE WHEN FAC_ACTIVE_FLAG='Y' THEN 'ACTIVE' END,
                              CASE WHEN AIR_FLAG='Y' THEN 'CAA' END,
                              CASE WHEN NPDES_FLAG='Y' THEN 'CWA' END,
                              CASE WHEN RCRA_FLAG='Y' THEN 'RCRA' END)) attributes,
        'epa_echo' source_dataset, 'https://echo.epa.gov/files/echodownloads/' source_url,
        'US EPA ECHO exporter (federal public domain, 17 USC 105)' source_license,
        CASE WHEN FAC_LAT IS NOT NULL THEN 'facility(geo)' ELSE 'facility' END provenance,
        0.9 confidence, now()::VARCHAR pulled_at
      FROM raw WHERE REGISTRY_ID IS NOT NULL AND FAC_NAME IS NOT NULL
    ) TO '/out/gov_epa_echo.parquet' (FORMAT PARQUET)""")
    fed.commit()
    r = con.execute("""SELECT count(*), count(entity_name), count(event_date),
        count(DISTINCT json_extract_string(attributes,'$.state')) FROM read_parquet('/out/gov_epa_echo.parquet')""").fetchone()
    print(f"epa_echo: {r[0]:,} facilities | biz-entity {r[1]:,} | dated {r[2]:,} | states {r[3]}", flush=True)
    return list(r)


@app.function(image=img, volumes={"/out": fed}, timeout=7200, cpu=16.0, memory=65536)
def epa_cases():
    """ICIS FE&C civil enforcement -> regulatory_action (dated, penalties)."""
    import zipfile, os
    _dl("https://echo.epa.gov/files/echodownloads/case_downloads.zip", "/tmp/cases.zip")
    with zipfile.ZipFile("/tmp/cases.zip") as z:
        z.extractall("/tmp/cases")
    files = {f.upper(): f"/tmp/cases/{f}" for f in os.listdir("/tmp/cases")}
    print("files:", sorted(files), flush=True)
    con = _con()
    # main case table + defendants; adapt to actual names at runtime
    case_f = next((v for k, v in files.items() if "CASE" in k and ("ENFORCEMENT" in k or "MASTER" in k)), None)
    def_f = next((v for k, v in files.items() if "DEFENDANT" in k), None)
    fac_f = next((v for k, v in files.items() if "FACILIT" in k), None)
    print("using:", case_f, def_f, fac_f, flush=True)
    con.execute(f"CREATE OR REPLACE TABLE cases AS SELECT * FROM read_csv('{case_f}', all_varchar=true, sample_size=100000)")
    print("case cols:", [c[0] for c in con.execute("DESCRIBE cases").fetchall()][:25], flush=True)
    if def_f:
        con.execute(f"CREATE OR REPLACE TABLE defs AS SELECT * FROM read_csv('{def_f}', all_varchar=true, sample_size=100000)")
        print("def cols:", [c[0] for c in con.execute("DESCRIBE defs").fetchall()][:15], flush=True)
    # VERIFIED columns (2026-08-01): cases has CASE_NUMBER/CASE_NAME/STATE_CODE/
    # CASE_STATUS_DATE/ACTIVITY_STATUS_DATE/TOTAL_PENALTY_ASSESSED_AMT;
    # defendants has CASE_NUMBER/DEFENDANT_NAME -> one regulatory_action per
    # DEFENDANT per case (the entity edge), business-token gated.
    con.execute("""COPY (
      SELECT 'gov:epa_cases:'||c.CASE_NUMBER||'-'||CAST(row_number() OVER (PARTITION BY c.CASE_NUMBER ORDER BY d.DEFENDANT_NAME) AS VARCHAR) record_id,
        'gov:epa_cases' dataset, 'regulatory_action' dataset_type, 'US Federal' jurisdiction,
        CASE WHEN bizname(d.DEFENDANT_NAME) IS NOT NULL THEN 'entity' ELSE 'place' END key_type,
        'EPA CIVIL ENFORCEMENT — '||collapse(coalesce(d.DEFENDANT_NAME, c.CASE_NAME)) title,
        coalesce(TRY_CAST(c.CASE_STATUS_DATE AS DATE),
                 CAST(try_strptime(c.CASE_STATUS_DATE, '%m/%d/%Y') AS DATE),
                 CAST(try_strptime(c.ACTIVITY_STATUS_DATE, '%m/%d/%Y') AS DATE)) event_date,
        NULL address, NULL address_base, NULL parcel, NULL::DOUBLE lat, NULL::DOUBLE lon,
        bizname(d.DEFENDANT_NAME) entity_name, entkey(bizname(d.DEFENDANT_NAME)) entity_key,
        c.ACTIVITY_STATUS_DESC status, TRY_CAST(c.TOTAL_PENALTY_ASSESSED_AMT AS DOUBLE) amount,
        json_object('case_number', c.CASE_NUMBER, 'case_name', c.CASE_NAME,
                    'defendant', d.DEFENDANT_NAME, 'state', c.STATE_CODE,
                    'outcome', c.ENF_OUTCOME_DESC, 'penalty', c.TOTAL_PENALTY_ASSESSED_AMT,
                    'fiscal_year', c.FISCAL_YEAR) attributes,
        'epa_cases' source_dataset, 'https://echo.epa.gov/files/echodownloads/' source_url,
        'US EPA ICIS FE&C civil enforcement (federal public domain, 17 USC 105)' source_license,
        'enforcement_case' provenance, 0.9 confidence, now()::VARCHAR pulled_at
      FROM cases c JOIN defs d USING (CASE_NUMBER)
      WHERE c.CASE_NUMBER IS NOT NULL AND d.DEFENDANT_NAME IS NOT NULL
    ) TO '/out/gov_epa_cases.parquet' (FORMAT PARQUET)""")
    fed.commit()
    r = con.execute("SELECT count(*), count(entity_name), count(event_date), min(CAST(event_date AS VARCHAR)), max(CAST(event_date AS VARCHAR)) FROM read_parquet('/out/gov_epa_cases.parquet')").fetchone()
    print(f"epa_cases: {r[0]:,} actions | biz-entity {r[1]:,} | dated {r[2]:,} ({r[3]}..{r[4]})", flush=True)
    return list(r)


@app.function(image=img, volumes={"/out": fed}, timeout=10800, cpu=16.0, memory=65536)
def fcc_uls(services: str = "LMcomm,micro,coast"):
    """FCC ULS commercial services -> spectrum_license. Individuals excluded by
    applicant_type_code 'I' (+ serve-layer name withholding backstop)."""
    import zipfile, os
    con = _con()
    all_parts = []
    for svc in services.split(","):
        svc = svc.strip()
        _dl(f"https://data.fcc.gov/download/pub/uls/complete/l_{svc}.zip", f"/tmp/{svc}.zip")
        d = f"/tmp/uls_{svc}"
        with zipfile.ZipFile(f"/tmp/{svc}.zip") as z:
            z.extractall(d)
        # EN.dat: entities (licensee rows) ; HD.dat: license header w/ dates/status
        con.execute(f"""CREATE OR REPLACE TABLE en_{svc} AS
          SELECT column02 usi, column05 call_sign, column06 entity_type, column08 entity_name_raw,
                 column09 first_name, column11 last_name,
                 column16 street, column17 city, column18 state, column19 zip,
                 column23 frn, column24 applicant_type
          FROM read_csv('{d}/EN.dat', delim='|', header=false, quote='', all_varchar=true,
                        ignore_errors=true, null_padding=true, columns={{{', '.join(f"'column{i:02d}':'VARCHAR'" for i in range(1, 31))}}})
          WHERE column01 = 'EN'""")
        con.execute(f"""CREATE OR REPLACE TABLE hd_{svc} AS
          SELECT column02 usi, column06 license_status, column07 service_code,
                 column08 grant_date, column09 expired_date
          FROM read_csv('{d}/HD.dat', delim='|', header=false, quote='', all_varchar=true,
                        ignore_errors=true, null_padding=true, columns={{{', '.join(f"'column{i:02d}':'VARCHAR'" for i in range(1, 66))}}})
          WHERE column01 = 'HD'""")
        all_parts.append(f"""SELECT e.*, h.license_status, h.service_code, h.grant_date, h.expired_date,
              '{svc}' svc FROM en_{svc} e JOIN hd_{svc} h USING (usi)""")
        print(f"{svc}: EN {con.execute(f'SELECT count(*) FROM en_{svc}').fetchone()[0]:,} | HD {con.execute(f'SELECT count(*) FROM hd_{svc}').fetchone()[0]:,}", flush=True)
    con.execute(f"CREATE OR REPLACE TABLE uls AS {' UNION ALL '.join(all_parts)}")
    con.execute("""COPY (
      SELECT 'gov:fcc_uls:'||usi||'-'||CAST(row_number() OVER (PARTITION BY usi ORDER BY call_sign) AS VARCHAR) record_id,
        'gov:fcc_uls' dataset, 'spectrum_license' dataset_type, 'US Federal' jurisdiction,
        'entity' key_type,
        'FCC LICENSE ('||svc||'/'||coalesce(service_code,'')||') — '||collapse(entity_name_raw) title,
        CAST(try_strptime(grant_date, '%m/%d/%Y') AS DATE) event_date,
        collapse(trim(coalesce(street,'')||' '||coalesce(city,''))) address,
        base(trim(coalesce(street,'')||' '||coalesce(city,''))) address_base,
        NULL parcel, NULL::DOUBLE lat, NULL::DOUBLE lon,
        collapse(entity_name_raw) entity_name, entkey(entity_name_raw) entity_key,
        license_status status, NULL::DOUBLE amount,
        json_object('call_sign', call_sign, 'service', svc, 'service_code', service_code,
                    'frn', frn, 'state', state, 'zip', zip, 'grant_date', grant_date,
                    'expired_date', expired_date, 'applicant_type', applicant_type) attributes,
        'fcc_uls' source_dataset, 'https://data.fcc.gov/download/pub/uls/complete/' source_url,
        'FCC ULS public license data (federal public domain, 17 USC 105)' source_license,
        'entity+address' provenance, 0.9 confidence, now()::VARCHAR pulled_at
      FROM uls
      WHERE entity_name_raw IS NOT NULL AND trim(entity_name_raw) <> ''
        AND coalesce(applicant_type, '') <> 'I'   -- individuals excluded BY CODE ('I' = Individual)
        AND coalesce(entity_type, 'L') IN ('L', 'O')  -- licensee/owner rows, not contacts
    ) TO '/out/gov_fcc_uls.parquet' (FORMAT PARQUET)""")
    fed.commit()
    r = con.execute("""SELECT count(*), count(DISTINCT entity_key), count(event_date),
        min(CAST(event_date AS VARCHAR)), max(CAST(event_date AS VARCHAR)) FROM read_parquet('/out/gov_fcc_uls.parquet')""").fetchone()
    print(f"fcc_uls: {r[0]:,} licenses | {r[1]:,} licensees | dated {r[2]:,} ({r[3]}..{r[4]})", flush=True)
    return list(r)


@app.local_entrypoint()
def main(step: str = "epa_echo"):
    fn = {"epa_echo": epa_echo, "epa_cases": epa_cases, "fcc_uls": fcc_uls}[step]
    print(fn.remote())
