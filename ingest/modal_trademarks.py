"""
USPTO TRADEMARK BULK (ENRICH THE CORE Part 4) — the last enrich-core leg.
Registered/pending trademarks as an IP layer on the entity graph: business
owners -> patent_trademark edges with filing + registration DATES retained (the
IP time axis). Source: the USPTO Open Data Portal BULK products (official,
public, within published terms), key = USPTO_API_KEY BY NAME from the Modal
Secret `pubquery-keys` (never hardcoded/logged).

Steps:
  probe    - list trademark bulk products + file names/sizes (pick the clean
             source-of-record product; TRCFECO2 = case-file economics CSVs is
             preferred over the daily XML if current).
  ingest   - download the chosen product files, extract mark + owner + dates,
             gate to BUSINESS owners (legal-entity code + business-token; the
             TM case-file owner table carries a legal-entity type, so individual
             owners are excluded by CODE first, token second), normalize to
             CANON -> /out/gov_uspto_trademarks.parquet. BOUNDED if the corpus
             is too big (live/registered marks, recent years) — reported.
  measure  - resolver pass over the full staged store: entity attach rate
             (MEDIUM name+address), owners gaining an IP edge, time depth.

COMPLIANCE: individual trademark owners (natural persons) are NEVER indexed as
entities — excluded before normalize (same rule as PLUTO individual owners and
patent individual inventors). Public USPTO records; source-authority = USPTO.

Run: modal run ingest/modal_trademarks.py::main --step probe
     modal run --detach ingest/modal_trademarks.py::main --step ingest
     modal run ingest/modal_trademarks.py::main --step measure
"""
import modal

# status_cd -> label, built EMPIRICALLY from TSDR (2026-08-07). DEAD is stated
# absolutely (irreversible); LIVE/PENDING are snapshot-relative. See
# ingest/modal_tm_status_fix.py for provenance and method.
TM_STATUS = {"710": "DEAD \u2014 REGISTRATION CANCELLED BECAUSE REGISTRANT DID NOT FILE AN ACCEPTABLE DECLARATION","700": "LIVE (AS OF 2024-03) \u2014 REGISTERED","602": "DEAD \u2014 ABANDONED BECAUSE THE APPLICANT FAILED TO RESPOND OR FILED A LATE RESPONSE TO AN","606": "DEAD \u2014 ABANDONED BECAUSE NO STATEMENT OF USE OR EXTENSION REQUEST TIMELY FILED AFTER NO","800": "LIVE (AS OF 2024-03) \u2014 THE REGISTRATION HAS BEEN RENEWED","630": "PENDING (AS OF 2024-03) \u2014 PRE-REGISTRATION STAGE","702": "LIVE (AS OF 2024-03) \u2014 A SECTIONS 8 AND 15 COMBINED DECLARATION HAS BEEN ACCEPTED AND ACKNOWLEDGED","900": "DEAD \u2014 THIS REGISTRATION WAS NOT RENEWED AND THEREFORE HAS EXPIRED","601": "DEAD \u2014 ABANDONED BECAUSE THE APPLICANT FILED AN EXPRESS ABANDONMENT","701": "LIVE (AS OF 2024-03) \u2014 THE REGISTRATION HAS BEEN RENEWED","604": "DEAD \u2014 SEE STATUS CODE 604","641": "DEAD \u2014 ABANDONED BECAUSE THE APPLICANT FAILED TO RESPOND OR FILED A LATE RESPONSE TO AN","686": "PENDING (AS OF 2024-03) \u2014 PRE-REGISTRATION STAGE","688": "PENDING (AS OF 2024-03) \u2014 PRE-REGISTRATION STAGE","404": "DEAD \u2014 U.S","605": "DEAD \u2014 ABANDONED AFTER PUBLICATION BECAUSE APPLICANT FILED AN EXPRESS ABANDONMENT","681": "PENDING (AS OF 2024-03) \u2014 PRE-REGISTRATION STAGE","730": "DEAD \u2014 ABANDONED BECAUSE NO STATEMENT OF USE OR EXTENSION REQUEST TIMELY FILED AFTER NO","709": "DEAD \u2014 REGISTRATION CANCELLED BECAUSE REGISTRANT DID NOT FILE AN ACCEPTABLE DECLARATION","706": "LIVE (AS OF 2024-03) \u2014 A SECTION 71 DECLARATION HAS BEEN ACCEPTED","402": "DEAD \u2014 SEE STATUS CODE 402","603": "DEAD \u2014 ABANDONED AFTER AN APPEAL OF THE EXAMINING ATTORNEY'S FINAL REFUSAL","654": "PENDING (AS OF 2024-03) \u2014 PRE-REGISTRATION STAGE","713": "DEAD \u2014 SEE STATUS CODE 713","600": "DEAD \u2014 ABANDONED DUE TO INCOMPLETE RESPONSE","731": "DEAD \u2014 ABANDONED BECAUSE NO STATEMENT OF USE OR EXTENSION REQUEST TIMELY FILED AFTER NO","711": "DEAD \u2014 REGISTRATION CANCELLED UNDER SECTION 7 BECAUSE THE REGISTRANT SURRENDERED THE RE","653": "PENDING (AS OF 2024-03) \u2014 PRE-REGISTRATION STAGE","732": "LIVE (AS OF 2024-03) \u2014 REGISTERED","622": "DEAD \u2014 APPLICATION IS VOID BECAUSE IT DID NOT MEET MINIMUM FILING DATE REQUIREMENTS","614": "DEAD \u2014 A PETITION TO REVIVE HAS BEEN DENIED; APPLICATION REMAINS ABANDONED","739": "LIVE (AS OF 2024-03) \u2014 A SECTION 71 AND 15 DECLARATION HAS BEEN ACCEPTED AND ACKNOWLEDGED","645": "DEAD \u2014 ABANDONED BECAUSE THE APPLICANT FAILED TO RESPOND OR FILED A LATE RESPONSE TO AN","661": "DEAD \u2014 ABANDONED AFTER AN APPEAL OF THE EXAMINING ATTORNEY'S FINAL REFUSAL","610": "DEAD \u2014 TERMINATED AFTER SANCTIONS","733": "DEAD \u2014 ABANDONED BECAUSE NO STATEMENT OF USE OR EXTENSION REQUEST TIMELY FILED AFTER NO","734": "LIVE (AS OF 2024-03) \u2014 REGISTERED","705": "LIVE (AS OF 2024-03) \u2014 A PARTIAL SECTIONS 8 AND 15 COMBINED DECLARATION HAS BEEN ACCEPTED AND ACKNOWLED","819": "LIVE (AS OF 2024-03) \u2014 REGISTERED","618": "DEAD \u2014 ABANDONED: REASON UNKNOWN","973": "DEAD \u2014 TERMINATED AFTER SANCTIONS","807": "DEAD \u2014 ABANDONED BECAUSE THE APPLICANT FAILED TO RESPOND OR FILED A LATE RESPONSE TO AN","748": "LIVE (AS OF 2024-03) \u2014 REGISTERED","616": "PENDING (AS OF 2024-03) \u2014 PRE-REGISTRATION STAGE","774": "LIVE (AS OF 2024-03) \u2014 REGISTERED","707": "DEAD \u2014 REGISTRATION CANCELLED BECAUSE REGISTRANT DID NOT FILE AN ACCEPTABLE DECLARATION","780": "LIVE (AS OF 2024-03) \u2014 REGISTERED","638": "DEAD \u2014 ABANDONED BECAUSE THE APPLICANT FAILED TO RESPOND OR FILED A LATE RESPONSE TO AN","607": "DEAD \u2014 ABANDONED BECAUSE STATEMENT OF USE FAILED TO MEET MINIMUM FILING REQUIREMENTS","651": "PENDING (AS OF 2024-03) \u2014 PRE-REGISTRATION STAGE","969": "UNVERIFIED (STATUS CODE 969)","708": "LIVE (AS OF 2024-03) \u2014 A SECTION 71 DECLARATION HAS BEEN ACCEPTED","694": "PENDING (AS OF 2024-03) \u2014 PRE-REGISTRATION STAGE","704": "LIVE (AS OF 2024-03) \u2014 A PARTIAL SECTION 8 DECLARATION HAS BEEN ACCEPTED","802": "LIVE (AS OF 2024-03) \u2014 A FIRST REQUEST FOR EXTENSION OF TIME TO FILE A STATEMENT OF USE HAS BEEN GRANTE","790": "LIVE (AS OF 2024-03) \u2014 REGISTERED","640": "PENDING (AS OF 2024-03) \u2014 PRE-REGISTRATION STAGE","692": "PENDING (AS OF 2024-03) \u2014 PRE-REGISTRATION STAGE","608": "DEAD \u2014 ABANDONED AFTER DECISION ON A PETITION TO THE DIRECTOR","760": "DEAD \u2014 ABANDONED AFTER AN APPEAL OF THE EXAMINING ATTORNEY'S FINAL REFUSAL","703": "DEAD \u2014 REGISTRATION CANCELLED BECAUSE REGISTRANT DID NOT FILE AN ACCEPTABLE DECLARATION","626": "DEAD \u2014 REGISTRATION - BACKFILE IS CANCELLED OR EXPIRED","401": "DEAD \u2014 U.S","647": "PENDING (AS OF 2024-03) \u2014 PRE-REGISTRATION STAGE","809": "LIVE (AS OF 2024-03) \u2014 REGISTERED","656": "PENDING (AS OF 2024-03) \u2014 PRE-REGISTRATION STAGE","643": "PENDING (AS OF 2024-03) \u2014 PRE-REGISTRATION STAGE","649": "PENDING (AS OF 2024-03) \u2014 PRE-REGISTRATION STAGE","814": "LIVE (AS OF 2024-03) \u2014 REGISTERED","658": "PENDING (AS OF 2024-03) \u2014 PRE-REGISTRATION STAGE","680": "PENDING (AS OF 2024-03) \u2014 PRE-REGISTRATION STAGE","612": "PENDING (AS OF 2024-03) \u2014 PRE-REGISTRATION STAGE","712": "DEAD \u2014 REGISTRATION CANCELLED BY COURT ORDER UNDER SECTION 37","782": "DEAD \u2014 CANCELLED - SECTION 16B","660": "PENDING (AS OF 2024-03) \u2014 PRE-REGISTRATION STAGE","794": "LIVE (AS OF 2024-03) \u2014 A SECOND REQUEST FOR EXTENSION OF TIME TO FILE A STATEMENT OF USE HAS BEEN GRANT","689": "DEAD \u2014 ABANDONED BECAUSE NO STATEMENT OF USE OR EXTENSION REQUEST TIMELY FILED AFTER NO","663": "PENDING (AS OF 2024-03) \u2014 PRE-REGISTRATION STAGE","666": "PENDING (AS OF 2024-03) \u2014 PRE-REGISTRATION STAGE","773": "LIVE (AS OF 2024-03) \u2014 REGISTERED","672": "DEAD \u2014 ABANDONED BECAUSE THE APPLICANT FAILED TO RESPOND OR FILED A LATE RESPONSE TO AN","406": "DEAD \u2014 SEE STATUS CODE 406","690": "PENDING (AS OF 2024-03) \u2014 PRE-REGISTRATION STAGE","813": "LIVE (AS OF 2024-03) \u2014 REGISTERED","815": "LIVE (AS OF 2024-03) \u2014 REGISTERED","405": "DEAD \u2014 SEE STATUS CODE 405","762": "DEAD \u2014 ABANDONED AFTER AN APPEAL OF THE EXAMINING ATTORNEY'S FINAL REFUSAL","781": "DEAD \u2014 CANCELLED - SECTION 16A","804": "DEAD \u2014 ABANDONED BECAUSE THE APPLICANT FAILED TO RESPOND OR FILED A LATE RESPONSE TO AN","811": "LIVE (AS OF 2024-03) \u2014 REGISTERED","715": "UNVERIFIED (STATUS CODE 715)","765": "LIVE (AS OF 2024-03) \u2014 REGISTERED","771": "LIVE (AS OF 2024-03) \u2014 REGISTERED","644": "DEAD \u2014 ABANDONED BECAUSE THE APPLICANT FAILED TO RESPOND OR FILED A LATE RESPONSE TO AN","968": "UNVERIFIED (STATUS CODE 968)","766": "LIVE (AS OF 2024-03) \u2014 THE REGISTRATION HAS BEEN RENEWED","775": "DEAD \u2014 SEE STATUS CODE 775","403": "DEAD \u2014 U.S","825": "LIVE (AS OF 2024-03) \u2014 REGISTERED","745": "DEAD \u2014 A PETITION TO REVIVE HAS BEEN DENIED; APPLICATION REMAINS ABANDONED","400": "DEAD \u2014 U.S","414": "DEAD \u2014 U.S","714": "DEAD \u2014 SEE STATUS CODE 714","652": "PENDING (AS OF 2024-03) \u2014 PRE-REGISTRATION STAGE","746": "LIVE (AS OF 2024-03) \u2014 A RESPONSE TO OFFICE ACTION HOLDING THE STATEMENT OF USE INFORMAL HAS BEEN ENTER","609": "DEAD \u2014 ABANDONED: DIVIDED APPLICATION WAS DEFECTIVE","415": "DEAD \u2014 SEE STATUS CODE 415","823": "LIVE (AS OF 2024-03) \u2014 REGISTERED","777": "LIVE (AS OF 2024-03) \u2014 REGISTERED","744": "LIVE (AS OF 2024-03) \u2014 REGISTERED","412": "DEAD \u2014 SEE STATUS CODE 412","821": "LIVE (AS OF 2024-03) \u2014 REGISTERED","411": "DEAD \u2014 U.S","801": "LIVE (AS OF 2024-03) \u2014 REGISTERED","665": "DEAD \u2014 ABANDONED BECAUSE NO STATEMENT OF USE OR EXTENSION REQUEST TIMELY FILED AFTER NO","806": "LIVE (AS OF 2024-03) \u2014 REGISTERED","757": "LIVE (AS OF 2024-03) \u2014 REGISTERED","646": "PENDING (AS OF 2024-03) \u2014 PRE-REGISTRATION STAGE","817": "UNVERIFIED (STATUS CODE 817)","718": "LIVE (AS OF 2024-03) \u2014 REGISTERED","648": "PENDING (AS OF 2024-03) \u2014 PRE-REGISTRATION STAGE","650": "DEAD \u2014 ABANDONED BECAUSE THE APPLICANT FAILED TO RESPOND OR FILED A LATE RESPONSE TO AN","631": "DEAD \u2014 APPLICATION IS VOID BECAUSE IT DID NOT MEET MINIMUM FILING DATE REQUIREMENTS","417": "UNVERIFIED (STATUS CODE 417)","642": "PENDING (AS OF 2024-03) \u2014 PRE-REGISTRATION STAGE","659": "PENDING (AS OF 2024-03) \u2014 PRE-REGISTRATION STAGE","657": "PENDING (AS OF 2024-03) \u2014 PRE-REGISTRATION STAGE","717": "UNVERIFIED (STATUS CODE 717)","719": "UNVERIFIED (STATUS CODE 719)","632": "PENDING (AS OF 2024-03) \u2014 PRE-REGISTRATION STAGE","720": "DEAD \u2014 ABANDONED BECAUSE NO STATEMENT OF USE OR EXTENSION REQUEST TIMELY FILED AFTER NO","655": "PENDING (AS OF 2024-03) \u2014 PRE-REGISTRATION STAGE"}


app = modal.App("pq-trademarks")
img = modal.Image.debian_slim().pip_install("duckdb==1.1.3")
vol = modal.Volume.from_name("pq-federal-bulk")
SEC = modal.Secret.from_name("pubquery-keys")
UA = {"User-Agent": "Mozilla/5.0 public-query research"}

MACROS = r"""
CREATE OR REPLACE MACRO collapse(x) AS regexp_replace(upper(trim(x)),'\s+',' ','g');
CREATE OR REPLACE MACRO stdsuf(x) AS regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(x,'\bAVENUE\b','AVE'),'\bSTREET\b','ST'),'\bBOULEVARD\b','BLVD'),'\bDRIVE\b','DR'),'\bROAD\b','RD'),'\bPLACE\b','PL'),'\bCOURT\b','CT'),'\bPARKWAY\b','PKWY'),'\bTERRACE\b','TER');
CREATE OR REPLACE MACRO base(x) AS coalesce(nullif(regexp_extract(stdsuf(collapse(x)),'^(.*\s(?:ST|AVE|AV|BLVD|DR|RD|PL|CT|LN|PKWY|TER|WAY|HWY|SQ|PLZ|CIR|XING|ROW|PATH|PT|TRL|WALK))(?:\s|$)',1),''),stdsuf(collapse(x)));
CREATE OR REPLACE MACRO entkey(x) AS regexp_replace(regexp_replace(collapse(x),'[.,]',''),'\b(LLC|L L C|INC|INCORPORATED|CORP|CORPORATION|CO|LP|LLP|LTD|COMPANY)\b$','');
"""
# business-token backstop (same family as modal_keyed BIZ)
BIZ = (r"\b(LLC|L\.?L\.?C\.?|INC|INCORPORATED|CORP|CORPORATION|COMPANY|CO\b|LP|LLP|LTD|LIMITED|"
       r"PLC|GMBH|AG|SA\b|NV|BV|KK|LTDA|PTY|TRUST|BANK|HOLDINGS?|GROUP|PARTNERS?|LABORATORIES|"
       r"TECHNOLOGIES|TECH|SYSTEMS|PHARMACEUTICALS?|PHARMA|BRANDS?|FOODS?|BEVERAGES?|WINES?|"
       r"ELECTRONICS|INDUSTRIES|MANUFACTURING|MEDICAL|MOTORS?|ENERGY|SOLUTIONS|ENTERPRISES|"
       r"UNIVERSITY|INSTITUTE|FOUNDATION|STUDIOS?|MEDIA|ENTERTAINMENT|APPAREL|COSMETICS)\b")


def _get(url, key, t=120, binary=False, tries=5):
    import urllib.request, json, time
    for i in range(tries):
        try:
            req = urllib.request.Request(url, headers={**UA, "X-Api-Key": key})
            with urllib.request.urlopen(req, timeout=t) as r:
                return r.read() if binary else json.loads(r.read().decode("utf-8", "replace"))
        except Exception as e:
            if i == tries - 1:
                print(f"  GET fail {url[:90]}: {str(e)[:100]}", flush=True)
            time.sleep(3 + i * 2)
    return None


@app.function(image=img, secrets=[SEC], timeout=900)
def probe():
    import os, json
    key = os.environ["USPTO_API_KEY"]
    d = _get("https://api.uspto.gov/api/v1/datasets/products/TRCFECO2", key)
    bag = (d.get("bulkDataProductBag") or [d]) if d else []
    out = []
    for p in bag:
        files = ((p.get("productFileBag") or {}).get("fileDataBag")) or []
        for f in files:
            nm = f.get("fileName") or ""
            if nm.endswith(".csv.zip") or nm.endswith(".pdf") or nm.endswith(".txt"):
                out.append({"name": nm, "size_mb": round((f.get("fileSize") or 0) / 1e6, 1),
                            "date": f.get("fileDataFromDate"), "url": (f.get("fileDownloadURI") or "")[:120]})
    print(json.dumps(out, indent=1), flush=True)
    return out


BASE = "https://api.uspto.gov/api/v1/datasets/products/files/TRCFECO2/2023"


@app.function(image=img, volumes={"/out": vol}, secrets=[SEC], timeout=10800, cpu=16.0, memory=65536)
def ingest():
    """Download case_file + owner (2023 vintage, full 1884->2024-03 corpus), gate to
    BUSINESS owners (legal-entity CODE first, business-token backstop), normalize to
    CANON with filing + registration dates retained."""
    import os, duckdb, zipfile, json
    key = os.environ["USPTO_API_KEY"]
    os.makedirs("/out/_tm_raw", exist_ok=True)
    for fn in ["case_file.csv.zip", "owner.csv.zip"]:
        dst = f"/out/_tm_raw/{fn}"
        if not os.path.exists(dst):
            print(f"downloading {fn} ...", flush=True)
            data = _get(f"{BASE}/{fn}", key, t=1800, binary=True)
            open(dst, "wb").write(data); vol.commit()
        with zipfile.ZipFile(dst) as z:
            z.extractall("/tmp/tm")
        print(f"  {fn}: {os.path.getsize(dst)/1e6:.0f}MB zipped", flush=True)
    con = duckdb.connect(); con.execute("SET threads=16"); con.execute("SET preserve_insertion_order=false")
    con.execute("PRAGMA temp_directory='/out/_tm_raw/tmp'"); con.execute("SET max_temp_directory_size='150GiB'")
    con.execute(MACROS)
    csvs = {f.lower(): f"/tmp/tm/{f}" for f in os.listdir("/tmp/tm")}
    print("extracted:", list(csvs), flush=True)
    cf, ow = csvs.get("case_file.csv"), csvs.get("owner.csv")
    for label, p in [("case_file", cf), ("owner", ow)]:
        cols = [c[0] for c in con.execute(f"DESCRIBE SELECT * FROM read_csv('{p}', all_varchar=true, sample_size=20000)").fetchall()]
        print(f"{label} columns: {cols}", flush=True)
    # load (all varchar; TRY_CAST later)
    con.execute(f"CREATE OR REPLACE TABLE cfile AS SELECT * FROM read_csv('{cf}', all_varchar=true, sample_size=200000)")
    con.execute(f"CREATE OR REPLACE TABLE owner AS SELECT * FROM read_csv('{ow}', all_varchar=true, sample_size=200000)")
    print(f"case_file rows: {con.execute('SELECT count(*) FROM cfile').fetchone()[0]:,} | owner rows: {con.execute('SELECT count(*) FROM owner').fetchone()[0]:,}", flush=True)
    # legal-entity code distribution (the person-level gate is BY CODE)
    dist = con.execute("""SELECT own_entity_cd, any_value(own_entity_desc) descr, count(*) n, any_value(own_name) ex_name
      FROM owner GROUP BY 1 ORDER BY n DESC LIMIT 15""").fetchall()
    print("owner entity-code distribution:", flush=True)
    for cd, descr, n, s in dist:
        print(f"  cd={cd} ({str(descr)[:24]}): {n:,}  e.g. {str(s)[:50]}", flush=True)
    # one CURRENT owner per serial: highest own_type_cd (post-reg assignee > registrant > applicant)
    con.execute("""CREATE OR REPLACE TABLE own1 AS
      SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY serial_no
                 ORDER BY TRY_CAST(own_type_cd AS INT) DESC NULLS LAST) rn FROM owner) WHERE rn=1""")
    # BUSINESS gate (strict person-level exclusion):
    #   cd=1 (Individual) ALWAYS excluded;
    #   clearly-corporate codes (corp/LLC/foreign corporate forms/ltd/JSC/trust/
    #   instrumentality — verified against the code distribution) pass;
    #   everything else (partnership 2, sole-proprietor 19, unknown 27, messy 13,
    #   null, ...) requires the business-token backstop (person names dropped).
    con.execute(f"""CREATE OR REPLACE TABLE own_biz AS
      SELECT * FROM own1
      WHERE own_name IS NOT NULL AND trim(own_name)<>''
        AND coalesce(TRY_CAST(own_entity_cd AS INT), -1) <> 1
        AND (coalesce(TRY_CAST(own_entity_cd AS INT), -1) IN (3,9,10,11,14,16,17,24,98,99)
             OR regexp_matches(upper(own_name), '{BIZ}'))""")
    tot1, biz = con.execute("SELECT (SELECT count(*) FROM own1), count(*) FROM own_biz").fetchone()
    print(f"owners: {tot1:,} case files w/ owner -> business-gated {biz:,} ({100*biz/tot1:.1f}%; individuals excluded by code 1 + token backstop)", flush=True)
    # status mapping table (TM_STATUS constant above)
    con.execute("CREATE OR REPLACE TABLE smap(cd VARCHAR, label VARCHAR)")
    con.executemany("INSERT INTO smap VALUES (?,?)", list(TM_STATUS.items()))
    # normalize to CANON
    con.execute("""CREATE OR REPLACE TABLE t AS
      SELECT 'gov:uspto_trademarks:'||c.serial_no record_id,
        'gov:uspto_trademarks' dataset, 'patent_trademark' dataset_type,
        'US Federal' jurisdiction, 'entity' key_type,
        'TRADEMARK — '||coalesce(collapse(c.mark_id_char),'(no text mark)')||' — '||collapse(o.own_name) title,
        TRY_CAST(c.filing_dt AS DATE) event_date,
        collapse(nullif(trim(coalesce(o.own_addr_1,'')||' '||coalesce(o.own_addr_city,'')),'')) address,
        base(nullif(trim(coalesce(o.own_addr_1,'')||' '||coalesce(o.own_addr_city,'')),'')) address_base,
        NULL parcel, NULL::DOUBLE lat, NULL::DOUBLE lon,
        collapse(o.own_name) entity_name, entkey(o.own_name) entity_key,
        coalesce(sm.label, 'UNVERIFIED (STATUS CODE '||coalesce(c.cfh_status_cd,'?')||')') status,  -- TSDR-verified map; the old registration_dt heuristic called 2.51M cancelled marks REGISTERED
        NULL::DOUBLE amount,
        json_object('serial', c.serial_no, 'registration_no', c.registration_no,
                    'filing_date', c.filing_dt, 'registration_date', c.registration_dt,
                    'mark_text', c.mark_id_char, 'status_cd', c.cfh_status_cd,
                    'owner_entity_cd', o.own_entity_cd, 'state', o.own_addr_state_cd,
                    'ip_kind', 'trademark') attributes,
        'uspto_trademarks' source_dataset, 'https://public-query/gov/uspto_trademarks' source_url,
        'USPTO ODP Trademark Case File Data TRCFECO2 (public)' source_license,
        CASE WHEN o.own_addr_1 IS NOT NULL THEN 'entity+address' ELSE 'entity_name' END provenance,
        CASE WHEN o.own_addr_1 IS NOT NULL THEN 0.9 ELSE 0.85 END confidence,
        now()::VARCHAR pulled_at
      FROM cfile c JOIN own_biz o USING (serial_no) LEFT JOIN smap sm ON sm.cd = c.cfh_status_cd""")
    con.execute("COPY t TO '/out/gov_uspto_trademarks.parquet' (FORMAT PARQUET)")
    vol.commit()
    stats = con.execute("""SELECT count(*), count(DISTINCT entity_key),
        sum((status='REGISTERED')::INT), sum((event_date IS NOT NULL)::INT),
        CAST(min(event_date) AS VARCHAR), CAST(max(event_date) AS VARCHAR),
        sum((address IS NOT NULL)::INT) FROM t""").fetchone()
    print(f"\nWROTE gov_uspto_trademarks.parquet: {stats[0]:,} marks | {stats[1]:,} distinct owner keys | "
          f"registered {stats[2]:,} | dated {stats[3]:,} ({stats[4]}..{stats[5]}) | with address {stats[6]:,}", flush=True)
    return {"marks": stats[0], "owners": stats[1], "registered": stats[2], "dated": stats[3],
            "date_min": stats[4], "date_max": stats[5], "with_address": stats[6],
            "case_files_with_owner": tot1, "business_gated": biz}


CANON_ID = r"""
CASE
  WHEN json_extract_string(r.attributes,'$.uei')<>'' AND json_extract_string(r.attributes,'$.uei') IS NOT NULL THEN 'UEI:'||json_extract_string(r.attributes,'$.uei')
  WHEN json_extract_string(r.attributes,'$.ein')<>'' AND json_extract_string(r.attributes,'$.ein') IS NOT NULL THEN 'EIN:'||json_extract_string(r.attributes,'$.ein')
  WHEN json_extract_string(r.attributes,'$.cik')<>'' AND json_extract_string(r.attributes,'$.cik') IS NOT NULL THEN 'CIK:'||json_extract_string(r.attributes,'$.cik')
  WHEN json_extract_string(r.attributes,'$.npi')<>'' AND json_extract_string(r.attributes,'$.npi') IS NOT NULL THEN 'NPI:'||json_extract_string(r.attributes,'$.npi')
  WHEN r.dataset='federal:fdic' THEN 'FDIC:'||replace(r.record_id,'federal:fdic:','')
  WHEN r.dataset='federal:fec'  THEN 'FEC:'||replace(r.record_id,'federal:fec:','')
  WHEN x.uei IS NOT NULL THEN 'UEI:'||x.uei
  WHEN r.entity_key<>'' AND r.entity_key IS NOT NULL AND r.address_base<>'' AND r.address_base IS NOT NULL THEN 'NA:'||md5(r.entity_key||'|'||r.address_base)
  ELSE 'REC:'||r.record_id
END"""


@app.function(image=img, volumes={"/out": vol}, timeout=3600, cpu=8.0, memory=32768)
def measure():
    """Resolver pass over the FULL staged store: trademark entity attach (MEDIUM
    name+address / strong-ID via SAM xwalk), owners gaining an IP edge, and a
    worked multi-source example (trademarks + patents/awards on one entity)."""
    import duckdb, glob, os
    con = duckdb.connect(); con.execute("PRAGMA threads=8"); con.execute("SET preserve_insertion_order=false")
    con.execute("PRAGMA temp_directory='/out/_dtmp'"); con.execute(MACROS)
    cols = "record_id, dataset, dataset_type, attributes, entity_key, address_base, entity_name, event_date"
    extra = sorted(glob.glob("/out/soc_*_sos.parquet")) + sorted(glob.glob("/out/soc_tx_biz.parquet")) \
        + sorted(glob.glob("/out/soc_la_biz.parquet")) + sorted(glob.glob("/out/soc_sf_biz.parquet")) \
        + sorted(glob.glob("/out/gov_*.parquet"))
    parts = [f"SELECT {cols} FROM read_parquet('/out/records.parquet')"] + \
            [f"SELECT {cols} FROM read_parquet('{p}')" for p in extra]
    con.execute("CREATE OR REPLACE VIEW store AS " + " UNION ALL BY NAME ".join(parts))
    con.execute("""CREATE OR REPLACE TABLE sam_xwalk AS
      SELECT entity_key ek, address_base ab, any_value(json_extract_string(attributes,'$.uei')) uei
      FROM store WHERE dataset='federal:sam_entity' AND entity_key<>'' AND entity_key IS NOT NULL
        AND address_base<>'' AND address_base IS NOT NULL
      GROUP BY 1,2 HAVING count(DISTINCT json_extract_string(attributes,'$.uei'))=1""")
    con.execute(f"""CREATE OR REPLACE TABLE cmap AS
      SELECT r.record_id, r.dataset, r.dataset_type, r.entity_name, r.event_date, {CANON_ID} cid
      FROM store r LEFT JOIN sam_xwalk x ON x.ek=r.entity_key AND x.ab=r.address_base""")
    tm = con.execute("""SELECT count(*), count(*) FILTER(WHERE cid NOT LIKE 'REC:%'),
        count(*) FILTER(WHERE cid LIKE 'UEI:%' OR cid LIKE 'EIN:%' OR cid LIKE 'CIK:%')
      FROM cmap WHERE dataset='gov:uspto_trademarks'""").fetchone()
    ents = con.execute("""WITH e AS (SELECT cid,
        max(CASE WHEN dataset='gov:uspto_trademarks' THEN 1 ELSE 0 END) ht,
        max(CASE WHEN dataset='gov:uspto_patents' THEN 1 ELSE 0 END) hp,
        max(CASE WHEN dataset NOT IN ('gov:uspto_trademarks','gov:uspto_patents') THEN 1 ELSE 0 END) ho
        FROM cmap WHERE cid NOT LIKE 'REC:%' GROUP BY 1)
      SELECT count(*) FILTER(WHERE ht=1), count(*) FILTER(WHERE ht=1 AND ho=1),
             count(*) FILTER(WHERE ht=1 AND hp=1) FROM e""").fetchone()
    print(f"TRADEMARKS: {tm[0]:,} marks | merged-to-entity {tm[1]:,} ({100*tm[1]/max(tm[0],1):.1f}%) | strong-ID {tm[2]:,}", flush=True)
    print(f"ENTITIES: {ents[0]:,} canonical entities carry a trademark edge | {ents[1]:,} thickened (also non-IP record) | {ents[2]:,} have BOTH trademarks AND patents", flush=True)
    # worked example: an entity with trademarks + patents + another source, show the dated mark timeline
    ex = con.execute("""WITH e AS (SELECT cid,
        sum(CASE WHEN dataset='gov:uspto_trademarks' THEN 1 ELSE 0 END) nt,
        max(CASE WHEN dataset='gov:uspto_patents' THEN 1 ELSE 0 END) hp,
        count(DISTINCT dataset) nds
        FROM cmap WHERE cid NOT LIKE 'REC:%' GROUP BY 1)
      SELECT cid, nt, nds FROM e WHERE nt>=1 AND hp=1 ORDER BY nds DESC, nt DESC LIMIT 3""").fetchall()
    demos = []
    for cid, nt, nds in ex:
        recs = con.execute("""SELECT dataset, count(*), min(CAST(event_date AS VARCHAR)), max(CAST(event_date AS VARCHAR)), any_value(entity_name)
          FROM cmap WHERE cid=? GROUP BY 1 ORDER BY 1""", [cid]).fetchall()
        marks = con.execute("""SELECT CAST(event_date AS VARCHAR), entity_name FROM cmap
          WHERE cid=? AND dataset='gov:uspto_trademarks' ORDER BY event_date LIMIT 6""", [cid]).fetchall()
        demos.append({"cid": cid, "n_marks": nt, "n_datasets": nds,
                      "sources": [{"dataset": d, "n": n, "from": a, "to": b, "name": nm} for d, n, a, b, nm in recs],
                      "mark_timeline": [m[0] for m in marks]})
        print(f"\nDEMO {cid} ({nt} marks, {nds} datasets):", flush=True)
        for d, n, a, b, nm in recs:
            print(f"   {d:32} x{n:<5} {a}..{b}  {str(nm)[:40]}", flush=True)
    return {"tm_total": tm[0], "tm_merged": tm[1], "tm_strong": tm[2],
            "entities_with_tm": ents[0], "thickened": ents[1], "tm_and_patents": ents[2], "demos": demos}


@app.local_entrypoint()
def main(step: str = "probe"):
    import json
    if step == "probe":
        print(json.dumps(probe.remote(), indent=1))
    elif step == "ingest":
        print(json.dumps(ingest.remote(), indent=1))
    elif step == "measure":
        print(json.dumps(measure.remote(), indent=1))
