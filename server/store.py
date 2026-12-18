"""
Query core over the unified public-records store (data/records.parquet).
Shared by the REST API and the MCP server. We are the ACCESS + NORMALIZATION
layer; the county/agency remains the record of authority (every row carries
source lineage + a confidence/provenance field).
"""
import os, json, hashlib, duckdb

HERE = os.path.dirname(os.path.abspath(__file__))
# PQ_DATA_DIR overrides the data directory (the hosted deployment points this at its
# R2-synced cache); default = the repo's local data/ (unchanged local behavior).
DATA_DIR = os.environ.get("PQ_DATA_DIR") or os.path.join(HERE, "..", "data")
# PARTITIONED layout (served_p/<store>/dataset=<id>/*.parquet) is preferred when
# present — merges are per-dataset file appends, never monolith rewrites.
_PART = os.path.join(DATA_DIR, "served_p")

def _src(name, mono):
    """SQL source expression for a store: hive-partitioned dir if present, else monolith.

    union_by_name=1 is the fix for the served_p glob fragility: a plain glob resolves
    its schema from FILE ORDER, so one drifting file (historical type/column drift
    anywhere in the ~1,100-file set) throws 'schema mismatch in glob' and 500s the
    read path. union_by_name resolves by column NAME across all files (promoting to a
    common type, filling missing columns NULL), so no single file can break the glob."""
    d = os.path.join(_PART, name)
    if os.path.isdir(d):
        return f"read_parquet('{d}/*/*.parquet', hive_partitioning=1, union_by_name=1)"
    return f"read_parquet('{mono}')"


# union_by_name resolves the glob by column NAME, but it also PROMOTES a drifted
# column to a common super-type (e.g. one file's amount as VARCHAR -> the whole
# column reads VARCHAR). This REPLACE forces the drift-prone numeric/date/varchar
# columns back to their CANON types so a stray file can neither break the read NOR
# change a served column's type. Applied to every records read (full view + fetch).
_RECAST = ("TRY_CAST(amount AS DOUBLE) AS amount, "
           # event_date sentinel sanity: sources carry absurd-future sentinels
           # ('9999-12-31', '2300-08-21', and — the P17 finding — 2068/2092/2098/2099) as
           # the event date, corrupting max(event_date)/latest and any range. The old >2100
           # cutoff was too lenient (2092-2099 slipped through). Null anything MORE THAN 40
           # YEARS out: a real permit/award/license expiry sits well inside that, and the
           # DQ scan confirmed no served dataset has a legit date in 2028-2066 (only the
           # sentinels live beyond ~40y). Cleans the served dates + the downstream coverage.
           "CASE WHEN TRY_CAST(event_date AS DATE) > (current_date + INTERVAL 40 YEAR) THEN NULL "
           "ELSE TRY_CAST(event_date AS DATE) END AS event_date, "
           "TRY_CAST(lat AS DOUBLE) AS lat, TRY_CAST(lon AS DOUBLE) AS lon, "
           "TRY_CAST(confidence AS DOUBLE) AS confidence, "
           # parcel_id float-coercion fix (2026-08-13, contract-gate finding): a source
           # numeric parcel_id stringifies to '18419.00000000' / '379.0' and never
           # matches the real APN. Strip trailing .0* ONLY on all-digit float-shaped
           # ids; dashed ('123-45-678'), real-decimal ('123.456') and lettered APNs are
           # untouched, and leading zeros preserved (split_part, not numeric cast).
           "CASE WHEN regexp_full_match(CAST(parcel AS VARCHAR),'[0-9]+\\.0+') "
           "THEN split_part(CAST(parcel AS VARCHAR),'.',1) ELSE CAST(parcel AS VARCHAR) END AS parcel, "
           "CAST(attributes AS VARCHAR) AS attributes, "
           "CAST(status AS VARCHAR) AS status")


def _records_src():
    """Type-robust records source: union_by_name (via _src) + CANON recast."""
    return f"(SELECT * REPLACE ({_RECAST}) FROM {_src('records', STORE)})"

STORE = os.path.join(DATA_DIR, "records.parquet")
CMAP = os.path.join(DATA_DIR, "canonical_map.parquet")
PMAP = os.path.join(DATA_DIR, "parcel_map.parquet")   # record -> parcel_id (the spine)
PIDX = os.path.join(DATA_DIR, "parcel_index.parquet") # parcel_id -> owner (READ-ONLY lake, derived)
OWNS = os.path.join(DATA_DIR, "owns_edges.parquet")   # canonical_entity -> parcel_id (the OWNS edge)
OENT = os.path.join(DATA_DIR, "owner_entity.parquet") # owner-entity crosswalk (portfolio summary)
NUE = os.path.join(DATA_DIR, "name_unique_edges.parquet")   # labelled name-unique tier
EIX = os.path.join(DATA_DIR, "entity_index.parquet")        # sorted entity -> (record_id, dataset)
GIXC = os.path.join(DATA_DIR, "geo_index_county.parquet")   # #9 sorted county_fips -> (record_id, dataset)
GIXP = os.path.join(DATA_DIR, "geo_index_place.parquet")    # #9 sorted place_geoid -> (record_id, dataset)
PGEO = os.path.join(DATA_DIR, "parcel_geometry.parquet")    # #6 pilot monolith (fallback)
PGEO_DIR = os.path.join(_PART, "parcel_geometry")           # #6 full base: partitioned by state, sorted by parcel_id
# rough US state bounding boxes (minlon,minlat,maxlon,maxlat) — to prune the state-
# partitioned parcel_geometry for a parcels_near point. Border overlap only affects which
# partition is read (a parcel just across a state line may be missed), never correctness.
_STATE_BBOX = {
 "AL":(-88.5,30.1,-84.9,35.1),"AZ":(-114.9,31.3,-109.0,37.1),"AR":(-94.7,33.0,-89.6,36.6),
 "CA":(-124.5,32.5,-114.1,42.1),"CO":(-109.1,36.9,-102.0,41.1),"CT":(-73.8,40.9,-71.7,42.1),
 "DE":(-75.8,38.4,-75.0,39.9),"FL":(-87.7,24.4,-79.9,31.1),"GA":(-85.7,30.3,-80.8,35.1),
 "ID":(-117.3,41.9,-111.0,49.1),"IL":(-91.6,36.9,-87.0,42.6),"IN":(-88.1,37.7,-84.7,41.8),
 "IA":(-96.7,40.3,-90.1,43.6),"KS":(-102.1,36.9,-94.6,40.1),"KY":(-89.6,36.4,-81.9,39.2),
 "LA":(-94.1,28.9,-88.8,33.1),"ME":(-71.2,42.9,-66.9,47.5),"MD":(-79.5,37.8,-75.0,39.8),
 "MA":(-73.6,41.2,-69.9,42.9),"MI":(-90.5,41.6,-82.3,48.3),"MN":(-97.3,43.4,-89.4,49.5),
 "MS":(-91.7,30.1,-88.0,35.1),"MO":(-95.8,35.9,-89.0,40.7),"MT":(-116.1,44.3,-104.0,49.1),
 "NE":(-104.1,39.9,-95.2,43.1),"NV":(-120.1,35.0,-114.0,42.1),"NH":(-72.6,42.6,-70.6,45.4),
 "NJ":(-75.6,38.9,-73.9,41.4),"NM":(-109.1,31.3,-103.0,37.1),"NY":(-79.8,40.4,-71.8,45.1),
 "NC":(-84.4,33.8,-75.4,36.6),"ND":(-104.1,45.9,-96.5,49.1),"OH":(-84.9,38.3,-80.5,42.1),
 "OK":(-103.1,33.6,-94.4,37.1),"OR":(-124.6,41.9,-116.4,46.3),"PA":(-80.6,39.7,-74.6,42.3),
 "RI":(-71.9,41.1,-71.1,42.1),"SC":(-83.4,32.0,-78.5,35.3),"SD":(-104.1,42.4,-96.4,45.9),
 "TN":(-90.4,34.9,-81.6,36.7),"TX":(-106.7,25.8,-93.5,36.6),"UT":(-114.1,36.9,-109.0,42.1),
 "VT":(-73.5,42.7,-71.5,45.1),"VA":(-83.7,36.5,-75.2,39.5),"WA":(-124.9,45.5,-116.9,49.1),
 "WV":(-82.7,37.1,-77.7,40.7),"WI":(-92.9,42.4,-86.8,47.1),"WY":(-111.1,40.9,-104.0,45.1),
}

def _state_of_point(lat, lon):
    if lat is None or lon is None:
        return None
    for st, (mnx, mny, mxx, mxy) in _STATE_BBOX.items():
        if mnx <= lon <= mxx and mny <= lat <= mxy:
            return st
    return None

def _pg_src(state=None):
    """parcel_geometry source: the state-partitioned dir (pruned to a state when known,
    else all states) if present, else the pilot monolith, else None."""
    import glob as _g
    if os.path.isdir(PGEO_DIR):
        if state:
            d = os.path.join(PGEO_DIR, "state=" + state.upper())
            if _g.glob(os.path.join(d, "*.parquet")):
                return f"read_parquet('{d}/*.parquet', hive_partitioning=1)"
        if _g.glob(os.path.join(PGEO_DIR, "state=*", "*.parquet")):
            return f"read_parquet('{PGEO_DIR}/state=*/*.parquet', hive_partitioning=1)"
    if os.path.exists(PGEO):
        return f"read_parquet('{PGEO}')"
    return None
# Max name_unique edges ATTACHED to one /entity/id response. The true total is
# still reported in edge_counts.name_unique_edges. Without this a high-edge entity
# makes the response unbounded (measured: 35s warm, timeouts cold).
EDGE_ATTACH_CAP = int(os.environ.get("PQ_EDGE_ATTACH_CAP", "50"))
XWK = os.path.join(DATA_DIR, "id_crosswalk_edges.parquet")  # labelled shared-strong-id links
SPL = os.path.join(_PART, "splink_edges", "data.parquet")  # #8 probabilistic name+address links (calibrated), labelled/reported never merged
EXT = os.path.join(_PART, "external_entity", "data.parquet")  # #7 GLEIF LEI + hierarchy + EDGAR CIK/ticker crosswalk, labelled/reported never merged
GSPL = os.path.join(_PART, "gleif_splink_edges", "data.parquet")  # #7x8 FUZZY (Splink) LEI match, calibrated prob, labelled/reported never merged
IDT = os.path.join(DATA_DIR, "identifier_table_nameaddr.parquet")  # C1 (2026-08-17): NA entity -> strong-id BRIDGE via shared normalized name+addr (exactly-1-strong group); labelled/reported never merged
CTX = os.path.join(DATA_DIR, "context.parquet")       # geographic CONTEXT layers (ACS/FEMA/BLS/NOAA/EIA), geo-keyed + dated
CXW = os.path.join(DATA_DIR, "ctx_county_xwalk.parquet")  # county NAME -> FIPS
JGEO = os.path.join(DATA_DIR, "jurisdiction_geo.parquet")  # jurisdiction -> state_abbr/state_fips/scope (canonical geography L1)
GEO = os.path.join(DATA_DIR, "geo_county.parquet")    # record_id -> county_fips/county_state (canonical geography L2, point-in-polygon)
GEOP = os.path.join(DATA_DIR, "geo_place.parquet")    # record_id -> place_geoid/place_name/place_state (canonical geography L2, city/place PIP)
FRESH = os.path.join(_PART, "_freshness.parquet")       # refresh state (pq-refresh scheduler)
DQ = os.path.join(_PART, "_dq_alerts.parquet")          # precomputed data-quality anomalies (modal_dq_alerts.py)
CATALOG = os.path.join(_PART, "_datasets_catalog.parquet")  # precomputed datasets() aggregate (modal_datasets_catalog.py)

# state abbrev -> full name (for the county-name crosswalk)
_ST_NAME = {'AL':'ALABAMA','AK':'ALASKA','AZ':'ARIZONA','AR':'ARKANSAS','CA':'CALIFORNIA','CO':'COLORADO',
 'CT':'CONNECTICUT','DE':'DELAWARE','FL':'FLORIDA','GA':'GEORGIA','HI':'HAWAII','ID':'IDAHO','IL':'ILLINOIS',
 'IN':'INDIANA','IA':'IOWA','KS':'KANSAS','KY':'KENTUCKY','LA':'LOUISIANA','ME':'MAINE','MD':'MARYLAND',
 'MA':'MASSACHUSETTS','MI':'MICHIGAN','MN':'MINNESOTA','MS':'MISSISSIPPI','MO':'MISSOURI','MT':'MONTANA',
 'NE':'NEBRASKA','NV':'NEVADA','NH':'NEW HAMPSHIRE','NJ':'NEW JERSEY','NM':'NEW MEXICO','NY':'NEW YORK',
 'NC':'NORTH CAROLINA','ND':'NORTH DAKOTA','OH':'OHIO','OK':'OKLAHOMA','OR':'OREGON','PA':'PENNSYLVANIA',
 'RI':'RHODE ISLAND','SC':'SOUTH CAROLINA','SD':'SOUTH DAKOTA','TN':'TENNESSEE','TX':'TEXAS','UT':'UTAH',
 'VT':'VERMONT','VA':'VIRGINIA','WA':'WASHINGTON','WV':'WEST VIRGINIA','WI':'WISCONSIN','WY':'WYOMING',
 'DC':'DISTRICT OF COLUMBIA'}

_MACROS = r"""
CREATE OR REPLACE MACRO collapse(x) AS regexp_replace(upper(trim(x)),'\s+',' ','g');
CREATE OR REPLACE MACRO stdsuf(x) AS
  regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(x,
  '\bAVENUE\b','AVE'),'\bSTREET\b','ST'),'\bBOULEVARD\b','BLVD'),'\bDRIVE\b','DR'),'\bROAD\b','RD'),
  '\bPLACE\b','PL'),'\bCOURT\b','CT'),'\bPARKWAY\b','PKWY'),'\bTERRACE\b','TER');
CREATE OR REPLACE MACRO base(x) AS coalesce(nullif(regexp_extract(stdsuf(collapse(x)),
  '^(.*\s(?:ST|AVE|AV|BLVD|DR|RD|PL|CT|LN|PKWY|TER|WAY|HWY|SQ|PLZ|CIR|XING|ROW|PATH|PT|TRL|WALK))(?:\s|$)',1),''),
  stdsuf(collapse(x)));
CREATE OR REPLACE MACRO entkey(x) AS regexp_replace(regexp_replace(collapse(x),
  '[.,]',''),'\b(LLC|L L C|INC|INCORPORATED|CORP|CORPORATION|CO|LP|LLP|LTD|COMPANY)\b$','');
CREATE OR REPLACE MACRO is_person_vehicle(x) AS (
  regexp_matches(x, '\bTRUSTS?\b') OR regexp_matches(x, '\bTRUSTEES?\b')
  OR regexp_matches(x, '\b(TRS|TRUS|TRU|TR|PTRN|TTEES?|TSTEE|TRSTE|TRTEE|TRUSTE|COTRUSTEES?)\b')
  OR regexp_matches(x, '\bCO-?T\b')
  OR regexp_matches(x, '\bESTATE OF\b|\bLIFE ESTATE\b|\bET AL\b|\bET UX\b')
);
CREATE OR REPLACE MACRO is_biz(x) AS x IS NOT NULL AND regexp_matches(upper(x),
  '\b(LLC|L\.?L\.?C\.?|INC|INCORPORATED|CORP|CORPORATION|COMPANY|CO|LP|LLP|LLLP|LTD|LIMITED|PLC|GMBH|AG|NV|BV|PTY|LTDA|TRUST|TR|BANK|CREDIT UNION|N\.?A\.?|ASSOCIATES?|ASSOCIATION|ASSN|PARTNERS?|PARTNERSHIP|HOLDINGS?|GROUP|ENTERPRISES?|PROPERTIES|PROPERTY|REALTY|REAL ESTATE|CAPITAL|FUND|INVESTMENTS?|VENTURES?|DEVELOPMENT|HOMES|BUILDERS|CONSTRUCTION|SERVICES?|SYSTEMS?|SOLUTIONS?|MANAGEMENT|MGMT|CONSULTING|INTERNATIONAL|INDUSTRIES|MANUFACTURING|LABORATORIES|TECHNOLOGIES|TECH|PHARMACEUTICALS?|PHARMA|ELECTRONICS|MOTORS?|ENERGY|FOODS?|BRANDS?|STUDIOS?|MEDIA|CHURCH|MINISTRIES|TEMPLE|SYNAGOGUE|MOSQUE|UNIVERSITY|COLLEGE|SCHOOL|INSTITUTE|FOUNDATION|SOCIETY|CLUB|LODGE|POST|CHAPTER|COMMITTEE|COUNCIL|COALITION|ALLIANCE|CITY OF|COUNTY OF|COUNTY|STATE OF|TOWN OF|VILLAGE OF|BOROUGH|AUTHORITY|DISTRICT|BOARD|DEPARTMENT|DEPT|COMMISSION|AGENCY|BUREAU|CONDOMINIUM|CONDO|COOPERATIVE|COOP|HOA|APARTMENTS?|PLAZA|CENTER|CENTRE|FARMS?|RANCH|VINEYARDS?|ORCHARDS?|NURSERY|CLINIC|HOSPITAL|MEDICAL|HEALTH|DENTAL|LAW OFFICES?|AGENTS?|BROKERAGE|INSURANCE|TITLE|ESCROW|MORTGAGE|LENDING|FINANCIAL|LEASING|RENTALS?|STORAGE|LOGISTICS|TRANSPORT|TRUCKING|AIRLINES?|RAILROAD|RAILWAY|UTILITIES|TELECOM|COMMUNICATIONS?|NETWORKS?|1031|ET AL)\b');
CREATE OR REPLACE MACRO person_strong(x) AS x IS NOT NULL
  AND regexp_matches(upper(x), '(LIVING\s*TRUST|FAMILY\s*TRUST|TRUST\s+DATED|TRUST\s+AGREEMENT\s+DATED|\bDTD\b|\bUTD\b|\bU/?A/?D\b|REVOCABLE|IRREVOCABLE|ESTATE\s+OF|\bHEIRS?\b|\bET\s+AL\b|\bET\s+UX\b|LIFE\s+ESTATE|SURVIVING\s+SPOUSE|DECEASED|\bJT\s+TEN\b|TENANTS?\s+IN\s+COMMON|\bH/W\b|\bW/H\b|HIS\s+WIFE|HER\s+HUSBAND|\bBY\s+[A-Z][A-Z''.-]+\s+[A-Z]+\b)');
-- weak markers name a person ONLY when no corporate/institutional identity is present
CREATE OR REPLACE MACRO trustee_lead(x) AS regexp_extract(upper(x), '^(.*?)\bTRUSTEES?\b', 1);
CREATE OR REPLACE MACRO trustee_trail(x) AS regexp_extract(upper(x), '\bTRUSTEES?\b\s*(?:OF|FOR|UNDER)?\s*(?:THE)?\s*(.*)$', 1);
-- a natural person is ACTING as trustee: nothing corporate/institutional appears
-- before the word TRUSTEE ("JOSE M GARCIA AS TRUSTEE OF ...").
CREATE OR REPLACE MACRO person_acting_trustee(x) AS x IS NOT NULL
  AND regexp_matches(upper(x), '\bTRUSTEES?\b')
  AND NOT regexp_matches(trustee_lead(x), '\b(LLC|L\.?L\.?C|INC|INCORPORATED|CORP|CORPORATION|COMPANY|LTD|LP|LLP|LLLP|PLLC|PLC|BANK|BANCORP|N\.?A\.?|SAVINGS|MORTGAGE|FINANCIAL|TITLE|ESCROW|INSURANCE|CAPITAL|HOLDINGS?|REIT)\b')
  AND NOT regexp_matches(trustee_lead(x), '\b(BOARD|UNIVERSITY|COLLEGE|SCHOOL|DISTRICT|CHURCH|TEMPLE|SYNAGOGUE|MOSQUE|MINISTRIES|FOUNDATION|INSTITUTE|SOCIETY|ASSOCIATION|ASSN|COUNCIL|COMMISSION|AUTHORITY|DEPARTMENT|AGENCY|BUREAU|CITY\s+OF|COUNTY|STATE\s+OF|TOWN\s+OF|VILLAGE\s+OF|MUNICIPAL|PUBLIC|HOSPITAL|CLINIC|MEDICAL\s+CENTER|HOA|CONDOMINIUM|COOPERATIVE)\b');
-- the trust is NAMED FOR a person: the trust name carries no corporate,
-- institutional or financial vocabulary ("... TRUSTEE OF THE KIMBERLY GARCIA
-- SPECIAL NEEDS TRUST") — the beneficiary is a real person.
CREATE OR REPLACE MACRO person_named_trust(x) AS x IS NOT NULL
  AND regexp_matches(upper(x), '\bTRUSTEES?\b')
  AND regexp_matches(trustee_trail(x), '[A-Z]{2,}\s+[A-Z]{2,}')
  AND NOT regexp_matches(trustee_trail(x), '\b(LLC|L\.?L\.?C|INC|INCORPORATED|CORP|CORPORATION|COMPANY|LTD|LP|LLP|LLLP|PLLC|PLC|BANK|BANCORP|N\.?A\.?|SAVINGS|MORTGAGE|FINANCIAL|TITLE|ESCROW|INSURANCE|CAPITAL|HOLDINGS?|REIT)\b')
  AND NOT regexp_matches(trustee_trail(x), '\b(BOARD|UNIVERSITY|COLLEGE|SCHOOL|DISTRICT|CHURCH|TEMPLE|SYNAGOGUE|MOSQUE|MINISTRIES|FOUNDATION|INSTITUTE|SOCIETY|ASSOCIATION|ASSN|COUNCIL|COMMISSION|AUTHORITY|DEPARTMENT|AGENCY|BUREAU|CITY\s+OF|COUNTY|STATE\s+OF|TOWN\s+OF|VILLAGE\s+OF|MUNICIPAL|PUBLIC|HOSPITAL|CLINIC|MEDICAL\s+CENTER|HOA|CONDOMINIUM|COOPERATIVE)\b')
  AND NOT regexp_matches(trustee_trail(x), '\b(LOAN|REMIC|MORTGAGE|SECURITIZ|SERIES|FUND|POOL|CERTIFICATE|PASS|ASSET|RECEIVABLE|INDENTURE|LAND|REALTY|BUSINESS|NUMBER|PORTFOLIO|EQUITY|INVESTMENT|VOTING|LIQUIDAT|SETTLEMENT|LITIGATION|BANKRUPT|PENSION|RETIREMENT|PROFIT\s+SHARING|EMPLOYEE)\b');
CREATE OR REPLACE MACRO person_weak(x) AS person_acting_trustee(x) OR person_named_trust(x);
-- a natural person is named in the string. STRONG markers (a personal/living/family
-- trust, an estate, "BY <person>") win even when a corporate trustee is also named:
-- "BMO BANK NA AS SUCCESSOR TRUSTEE OF THE <person> LIVING TRUST" names a real person.
CREATE OR REPLACE MACRO has_person_marker(x) AS person_strong(x) OR person_weak(x);
-- PRIVACY GATE: a name is treated as a business ONLY if it carries a business
-- token AND no natural-person marker. Personal/living/family trusts, estates and
-- "X, TRUSTEE OF ..." strings name real people even though they say TRUST.
-- STRUCTURAL PERSON-NAME GATE for trust/estate strings ------------------------
-- Rules could not catch person names in arbitrary positions ("AARON J. GARCIA
-- 2014 TRUST, ANB BANK SUCCESSOR TRUSTEE" puts the person first and the bank
-- later). So for ANY string carrying trust/estate/fiduciary language the default
-- is MASK, and a name serves only if it looks institutional AND shows no
-- person-shape. Over-masking a non-allowlisted corporate trust is the accepted,
-- safe direction; a private individual's name must never serve.
CREATE OR REPLACE MACRO trust_language(x) AS x IS NOT NULL
  AND regexp_matches(upper(x), '\b(TRUSTS?|TRUSTEES?|ESTATES?|HEIRS?|CONSERVATOR|GUARDIAN|EXECUTOR|EXECUTRIX|ADMINISTRATOR|ADMINISTRATRIX|BENEFICIAR)');
CREATE OR REPLACE MACRO institutional_trustee(x) AS x IS NOT NULL
  AND regexp_matches(upper(x), '\bBANK\b|\bBANCORP\b|\bBANCSHARES\b|\bBANKERS\b|\bN\.?A\.?\b|NATIONAL\s+ASSOCIATION|SAVINGS\s+(BANK|AND\s+LOAN|&\s+LOAN)|FEDERAL\s+SAVINGS|CREDIT\s+UNION|\bF\.?S\.?B\.?\b|TRUST\s+(COMPANY|CO\b|COMPANIES|BANK|SERVICES)|CORPORATE\s+TRUST|FIDUCIARY|TITLE\s+(COMPANY|CO\b|INSURANCE|GUARANTY|AGENCY)|ESCROW|BOARD\s+OF\s+TRUSTEES|\bUNIVERSITY\b|\bCOLLEGE\b|SCHOOL\s+DISTRICT|CITY\s+OF|COUNTY\s+OF|STATE\s+OF|TOWN\s+OF|VILLAGE\s+OF|TOWNSHIP\s+OF|COMMONWEALTH|HOUSING\s+AUTHORITY|\bAUTHORITY\b|\bCOMMISSION\b|\bDEPARTMENT\b|MUNICIPAL|WELLS\s+FARGO|DEUTSCHE\s+BANK|U\.?S\.?\s+BANK|BANK\s+OF\s+NEW\s+YORK|\bMELLON\b|JPMORGAN|JP\s+MORGAN|\bCHASE\b|CITIBANK|CITIGROUP|\bHSBC\b|\bPNC\b|FIFTH\s+THIRD|\bREGIONS\b|\bTRUIST\b|\bBMO\b|\bANB\b|BUSEY|CHICAGO\s+TITLE|FIDELITY\s+NATIONAL|FIRST\s+AMERICAN|OLD\s+REPUBLIC|STEWART\s+TITLE|NORTH\s+STAR\s+TRUST|WILMINGTON\s+TRUST|COMPUTERSHARE|EQUITY\s+TRUST|MILLENNIUM\s+TRUST|\bPENSCO\b|\bLASALLE\b|\bMIDFIRST\b');
-- a personal-name shape anywhere in the string (middle initial, "LAST FIRST M",
-- or the existing personal-trust markers) vetoes the allowlist.
CREATE OR REPLACE MACRO person_shape(x) AS x IS NOT NULL
  AND (regexp_matches(upper(x), '\b[A-Z][A-Z''-]{1,}\s+[A-Z]\.?\s+[A-Z][A-Z''-]{1,}\b')
       OR regexp_matches(upper(x), '\b[A-Z][A-Z''-]{2,}\s+[A-Z][A-Z''-]{2,}\s+[A-Z]\b')
       OR person_strong(x) OR person_weak(x));
-- FAIL-SAFE: trust language => must be institutional AND person-shape-free.
-- PART B: the business vocabulary was US-suffix-centric, so real companies were
-- masked (Sanofi, Bristol-Myers Squibb, foreign B.V./OY/GmbH firms). These widen
-- what counts as a BUSINESS. They sit behind the Part A trust gate below, so they
-- can never un-mask a person named inside a trust/estate string.
CREATE OR REPLACE MACRO intl_suffix(x) AS x IS NOT NULL
  AND (regexp_matches(upper(x), 'GMBH|\bMBH\b|SARL|S\.A\.R\.L|\bBHD\b|\bSDN\b|\bPTE\b|LTDA|KABUSHIKI|AKTIENGESELLSCHAFT|AKTIEBOLAG|SOCIEDAD|SOCIETE|ANONIMA|LIMITADA|NAAMLOZE|BESLOTEN|VENNOOTSCHAP|AKTIESELSKAB|OSAKEYHTIO|SPOLKA|AKCYJNA')
       OR regexp_matches(upper(x), '(\bAB|\bAG|\bOYJ|\bOY|\bN\.?V|\bB\.?V|\bS\.?A|\bS\.?P\.?A|\bS\.?R\.?L|\bS\.?A\.?S|\bK\.?K|\bA/S|\bAPS|\bKFT|\bPLC|\bPTY|\bSL)\.?\s*$'));
CREATE OR REPLACE MACRO major_brand(x) AS x IS NOT NULL
  AND regexp_matches(upper(x), '\bWALMART\b|\bWAL-MART\b|\bCOSTCO\b|\bKROGER\b|\bSAFEWAY\b|\bALBERTSONS\b|\bPUBLIX\b|\bAMAZON\b|\bMICROSOFT\b|\bNETFLIX\b|\bORACLE\b|\bNVIDIA\b|\bCISCO\b|\bADOBE\b|\bSALESFORCE\b|\bSIEMENS\b|\bPHILIPS\b|\bUNILEVER\b|\bNESTLE\b|\bDANONE\b|\bSANOFI\b|\bBRISTOL-?MYERS\b|\bSQUIBB\b|\bGLAXOSMITHKLINE\b|\bPFIZER\b|\bNOVARTIS\b|\bASTRAZENECA\b|\bAMGEN\b|\bBIOGEN\b|\bMODERNA\b|\bGENENTECH\b|\bABBVIE\b|\bABBOTT\b|\bTAKEDA\b|\bBOEHRINGER\b|\bREGENERON\b|\bGILEAD\b|\bNOVO\s+NORDISK\b|\bEISAI\b|\bASTELLAS\b|\bDAIICHI\b|\bOTSUKA\b|\bSUMITOMO\b|\bMITSUBISHI\b|\bTOYOTA\b|\bNISSAN\b|\bSAMSUNG\b|\bHYUNDAI\b|\bHALLIBURTON\b|\bSCHLUMBERGER\b|\bCHEVRON\b|\bEXXON\b|\bCONOCO\b|\bSHERATON\b|\bEMBASSY\s+SUITES\b|\bRADISSON\b|\bWESTIN\b|\bCARRABBA\b|\bOUTBACK\b|\bBLOOMIN\b|\bAPPLEBEE\b|\bSTARBUCKS\b|\bCHIPOTLE\b|\bPANERA\b|\bPOPEYES\b|\bCHICK-?FIL-?A\b|\bDHL\b|\bFEDEX\b|\bXPO\b|\bPEPSI\b|\bCOCA-?COLA\b|\bKEURIG\b|\bKRAFT\b|\bHEINZ\b|\bGENERAL\s+MILLS\b|\bCARGILL\b|\bBOEING\b|\bLOCKHEED\b|\bRAYTHEON\b|\bNORTHROP\b|\bHONEYWELL\b|\bCATERPILLAR\b|\bACCENTURE\b|\bDELOITTE\b|\bACCENTURE\b|\bINFOSYS\b|\bWIPRO\b|\bGLAXO\b|\bVERTEX\s+PHARM\b');
CREATE OR REPLACE MACRO generic_biz(x) AS x IS NOT NULL
  AND regexp_matches(upper(x), 'SUITES|HOTELS?|MOTELS?|RESORTS?|MUSEUM|FREIGHT|SUPPLY|GRILL|PIZZA|DELI\b|BAKERY|SALON|LAUNDRY|CLEANERS|AUTOMOTIVE|COLLISION|PLUMBING|ROOFING|LANDSCAPING|CATERING|STAFFING|CONSULTANTS|OUTFITTERS|BOUTIQUE|CREAMERY|DISTRIBUT|WHOLESALE|RETAILERS?|FCU|CREDIT\s+UNION|MINING|MINES?|QUARR(Y|IES)|COLLIERY|AGGREGATES|LIMESTONE|GRAVEL');
CREATE OR REPLACE MACRO biz_vocab(x) AS is_biz(x) OR intl_suffix(x) OR major_brand(x) OR generic_biz(x);
-- SURNAME/BUSINESS-WORD COLLISION GUARD: "RAYMOND A. GRILL" and "LEWIS E. TEMPLE"
-- are people whose surnames are business words (GRILL, TEMPLE). A personal-name
-- SHAPE with no hard corporate suffix is a person, regardless of vocabulary.
-- SURNAME/BUSINESS-WORD COLLISION GUARD, evaluated PER PARTY.
-- A permit/deed string often names several parties ("GERALD ROPER; NA",
-- "DAVID T FONTANA; NVR INC"). Testing the whole string let one party's
-- corporate suffix rescue another party's PERSONAL name, so every person in a
-- mixed string leaked. Each party is now judged on its own: if any party is a
-- personal name that itself carries no corporate suffix, the whole value is
-- withheld. ("NA" = "not applicable" in these feeds, so only "N.A." with
-- periods counts as the bank suffix.)
CREATE OR REPLACE MACRO hard_corp_suffix(x) AS x IS NOT NULL
  AND regexp_matches(upper(x), '\b(LLC|L\.?L\.?C|INC|INCORPORATED|CORP|CORPORATION|COMPANY|CO|LTD|LIMITED|LP|LLP|LLLP|PLLC|PLC|PC|BANK|N\.A\.|TRUST|GROUP|HOLDINGS?|PARTNERS?|ASSOCIATES?|ASSOCIATION|ENTERPRISES?|SERVICES|SOLUTIONS|SYSTEMS|PROPERTIES|DEVELOPMENT|CONSTRUCTION|GMBH|B\.?V|S\.?A|PTY|OY|AB|SARL|S\.?A\.?R\.?L|SAS|SRL|SPA|APS|NV|AG|KG|INTERNATIONAL|INCORPORATED?)\b');
CREATE OR REPLACE MACRO parties(x) AS
  regexp_split_to_array(upper(coalesce(x, '')), '[;,&/]|\bAND\b');
-- LEAK FIX (2026-08-16): the first name allowed only {2,} chars after its initial
-- (so a 2-letter first name 'BO' in 'MORMAN, BO' slipped) and only ONE optional
-- trailing token (so 'PRICE, MALCOLM B JR' / '... SR' with a middle + generational
-- suffix slipped). Now: first name is 2+ chars ([A-Z][A-Z''-]+ -> 'BO' matches), and
-- ZERO-OR-MORE trailing tokens incl generational suffixes (JR/SR/II/III/IV). Businesses
-- stay protected by the hard_corp_suffix exemption in looks_personal ('SUNDANCE, INC',
-- 'DEVOS, LTD', 'X, CO'/'X, LP' still pass — those suffixes are hard_corp_suffix).
CREATE OR REPLACE MACRO last_comma_first(x) AS x IS NOT NULL
  AND regexp_matches(upper(x), '^[A-Z][A-Z''-]{2,},\s*[A-Z][A-Z''-]+(\s+([A-Z][A-Z''-]*|JR|SR|II|III|IV)\.?)*$');
CREATE OR REPLACE MACRO looks_personal(x) AS x IS NOT NULL
  AND ((last_comma_first(x) AND NOT hard_corp_suffix(x)) OR len(list_filter(parties(x), p -> regexp_matches(trim(p), '^(AARON|ABIGAIL|ADAM|ALAN|ALBERT|ALEXANDER|ALEXIS|ALFRED|ALICE|ALLEN|AMANDA|AMBER|AMY|ANDREA|ANDRES|ANDREW|ANGEL|ANGELA|ANN|ANNA|ANTHONY|ARTHUR|ASHLEY|AUSTIN|BARBARA|BENJAMIN|BERNARD|BETTY|BEVERLY|BILLY|BOBBY|BRANDON|BRENDA|BRIAN|BRITTANY|BRUCE|BRYAN|CALEB|CAMILA|CARL|CARLOS|CARMEN|CAROL|CAROLYN|CATHERINE|CECIL|CHAD|CHARLES|CHERYL|CHRISTIAN|CHRISTINA|CHRISTINE|CHRISTOPHER|CLARENCE|CLIFFORD|CLYDE|CODY|CONNOR|COREY|CRYSTAL|CURTIS|CYNTHIA|DALE|DANIEL|DANIELLE|DANNY|DARRELL|DARRYL|DAVID|DEAN|DEBORAH|DEBRA|DENISE|DENNIS|DERRICK|DIANA|DIANE|DIEGO|DONALD|DONNA|DORIS|DOROTHY|DOUGLAS|DUANE|DWIGHT|DYLAN|EARL|EDDIE|EDWARD|ELENA|ELIZABETH|ELMER|EMILY|EMMA|ERIC|ETHAN|EUGENE|EVAN|EVELYN|FERNANDO|FLOYD|FRANCES|FRANCISCO|FRANK|GABRIEL|GARY|GEORGE|GERALD|GLENN|GLORIA|GRACE|GREGORY|GUADALUPE|HANNAH|HAROLD|HEATHER|HECTOR|HENRY|HOWARD|HUNTER|IAN|ISAAC|ISABELLA|IVAN|JACK|JACOB|JACQUELINE|JAMES|JANET|JANICE|JARED|JASON|JEAN|JEFFREY|JENNIFER|JEREMY|JERRY|JESSE|JESSICA|JIMMY|JOAN|JOE|JOHN|JOHNNY|JONATHAN|JORDAN|JORGE|JOSE|JOSEPH|JOSHUA|JOYCE|JUAN|JUANITA|JUDITH|JUDY|JULIA|JULIAN|JULIE|JUSTIN|KAREN|KATHERINE|KATHLEEN|KATHRYN|KAYLA|KEITH|KELLY|KENNETH|KEVIN|KIMBERLY|KYLE|LARRY|LAURA|LAUREN|LAWRENCE|LEO|LEON|LEONARD|LEROY|LEVI|LEWIS|LINDA|LISA|LOGAN|LORI|LOUIS|LUCIA|LUIS|LUKE|MADISON|MANUEL|MARCUS|MARGARET|MARIA|MARIE|MARILYN|MARIO|MARK|MARTHA|MARTIN|MARVIN|MARY|MASON|MATTHEW|MEGAN|MELISSA|MELVIN|MICHAEL|MICHELLE|MIGUEL|NANCY|NATALIE|NATHAN|NICHOLAS|NICOLE|NOAH|NORMAN|OLIVIA|OSCAR|PAMELA|PATRICIA|PATRICK|PAUL|PEDRO|PETER|PHILIP|RACHEL|RALPH|RANDY|RAYMOND|REBECCA|REGINALD|RICARDO|RICHARD|RICKY|ROBERT|RODNEY|ROGER|RONALD|ROSA|ROSE|ROY|RUSSELL|RUTH|RYAN|SAMANTHA|SAMUEL|SANDRA|SARA|SARAH|SCOTT|SEAN|SERGIO|SETH|SHARON|SHAWN|SHIRLEY|SOFIA|SOPHIA|SPENCER|STANLEY|STEPHANIE|STEPHEN|STEVEN|SUSAN|TERESA|TERRY|THERESA|THOMAS|TIFFANY|TIMOTHY|TOMMY|TRAVIS|TREVOR|TYLER|VALERIA|VICTORIA|VINCENT|VIRGINIA|WALTER|WARREN|WAYNE|WENDELL|WILLIAM|WILLIE|ZACHARY)(\s+[A-Z]\.?)?\s+[A-Z][A-Z''-]{1,}\.?(\s+(JR|SR|II|III|IV))?(\s+[A-Z]{2,4})?\.?[\s0-9()-]*$')
                                   AND NOT regexp_matches(trim(p), '\b(LLC|L\.?L\.?C|INC|INCORPORATED|CORP|CORPORATION|COMPANY|CO|LTD|LIMITED|LP|LLP|LLLP|PLLC|PLC|PC|BANK|N\.A\.|TRUST|GROUP|HOLDINGS?|PARTNERS?|ASSOCIATES?|ASSOCIATION|ENTERPRISES?|SERVICES|SOLUTIONS|SYSTEMS|PROPERTIES|DEVELOPMENT|CONSTRUCTION|GMBH|B\.?V|S\.?A|PTY|OY|AB|SARL|S\.?A\.?R\.?L|SAS|SRL|SPA|APS|NV|AG|KG|INTERNATIONAL|INCORPORATED?)\b'))) > 0);
-- JUNK / PERSON-NOISE shapes (2026-08-07). A name carrying a standalone NA/NULL/
-- NONE placeholder token, a ';'-delimited applicant list, or an "AS OWNER OF" /
-- "AS AUTHORIZED SIGNATORY" clause is either garbage or a person smuggled past the
-- corporate-suffix rescue (e.g. 'MOHAMMAD KHOKHAR; NA', 'X AS OWNER OF Y LLC').
-- No clean business name has these. ADDITIVE: this can only WITHHOLD more, never
-- reveal. Bare trailing ' NA' is deliberately NOT matched (bank 'National
-- Association'); the doubled 'NA NA' garble is matched and withholds ~8 malformed
-- bank property-records — accepted (precision over recall on person safety).
CREATE OR REPLACE MACRO junk_noise(x) AS x IS NOT NULL AND (
     upper(x) LIKE '%; NA%' OR upper(x) LIKE 'NA ;%' OR upper(x) LIKE 'NA NA%'
  OR upper(x) LIKE '%NULL NULL%' OR upper(x) LIKE 'NULL %'
  OR regexp_matches(upper(x), '(^| )NONE( |;|$)')
  OR upper(x) LIKE '%AS OWNER OF %' OR upper(x) LIKE '%AS AUTHORIZED SIGNATORY%'
  OR regexp_matches(upper(x), ' ; NA| NA ; | NA NA')
  -- standalone NA placeholder flanked by letters ('NANCY NA BONAMY'); does NOT
  -- match bare trailing ' NA' (bank National Association) which has no letter after.
  OR regexp_matches(upper(x), '[A-Z] NA [A-Z]'));
CREATE OR REPLACE MACRO is_biz_safe_v1(x) AS biz_vocab(x) AND NOT looks_personal(x)
  AND NOT has_person_marker(x) AND NOT junk_noise(x)
  AND (NOT trust_language(x) OR (institutional_trustee(x) AND NOT person_shape(x)));
CREATE OR REPLACE MACRO is_biz_safe(x) AS is_biz_safe_v1(x);
"""
# Serve-layer natural-person withholding (privacy-first): when an owner/party name
# carries NO business token it is treated as a NATURAL PERSON (ambiguous -> withheld)
# and the name is masked on every surface. Toggle: PQ_WITHHOLD_INDIVIDUALS=0.
WITHHOLD = os.environ.get("PQ_WITHHOLD_INDIVIDUALS", "1") != "0"

# Every attribute key that can carry a natural person's name (default-deny).
# Values are is_biz-gated: business names pass, anything else is withheld.
ATTR_NAME_KEYS = (
    # transaction / filing parties
    "buyer", "seller", "debtor", "owner", "secured_party", "grantor", "grantee",
    "contractor", "applicant", "owner_business", "owner_name", "ownername",
    "defendant", "respondent", "plaintiff", "petitioner", "filer", "holder",
    "operator", "lessee", "lessor", "borrower", "trustee",
    # people attached to a business/filing
    "officer", "officer_name", "agent", "agent_name", "registered_agent",
    "registrant", "registrant_name", "licensee", "licensee_name", "principal",
    "principal_name", "designatedsignee", "signee", "attorney", "attorney_name",
    "broker", "broker_name", "contact", "contact_name", "person", "person_name",
    "manager", "member", "partner", "president", "director",
    # explicit person fields
    "first_name", "last_name", "middle_name", "full_name", "name",
    "marshal_first_name", "marshal_last_name", "employer", "occupation",
    "contributor_name", "candidate_name", "individual_name",
    # LEAK FIX (2026-08-16): the assessor surface carries the raw owner name in a
    # 'source_name' attribute that was a raw-passthrough (only rule-(b)'s person-shape
    # backstop guarded it, and that missed 2-letter/generational shapes like 'MORMAN, BO').
    # As an explicit name-key it is now is_biz-gated by rule (a): a non-business value is
    # withheld regardless of shape.
    "source_name",
)
# substrings that indicate a row MIGHT carry one of the above (short-circuit guard)
ATTR_NAME_HINTS = ("name", "owner", "agent", "officer", "employer", "occupation",
                   "principal", "signee", "attorney", "broker", "contact", "person",
                   "buyer", "seller", "debtor", "grantor", "grantee", "contractor",
                   "applicant", "defendant", "respondent", "plaintiff", "licensee",
                   "registrant", "filer", "holder", "operator", "lessee", "lessor",
                   "borrower", "trustee", "manager", "member", "partner",
                   "president", "director", "candidate", "contributor")
WITHHELD = "[INDIVIDUAL — NAME WITHHELD]"
# datasets whose TITLE is a synthesized institutional code that can never be a natural
# person (so the person-shape heuristic only false-positives on it). The TITLE mask is
# skipped for these; entity_name/entity_key masking stays universal. Keep this to sources
# proven to carry NO individual in the title field.
INSTITUTIONAL_TITLE_SRC = ("blm_mlrs",)
INSTITUTIONAL_TITLE_SRC_SQL = ", ".join("'" + s + "'" for s in INSTITUTIONAL_TITLE_SRC)
import re as _re
_BIZ_PY = _re.compile(r'\b(LLC|L\.?L\.?C\.?|INC|INCORPORATED|CORP|CORPORATION|COMPANY|CO|LP|LLP|LLLP|LTD|LIMITED|PLC|GMBH|AG|NV|BV|PTY|LTDA|TRUST|TR|BANK|CREDIT UNION|N\.?A\.?|ASSOCIATES?|ASSOCIATION|ASSN|PARTNERS?|PARTNERSHIP|HOLDINGS?|GROUP|ENTERPRISES?|PROPERTIES|PROPERTY|REALTY|REAL ESTATE|CAPITAL|FUND|INVESTMENTS?|VENTURES?|DEVELOPMENT|HOMES|BUILDERS|CONSTRUCTION|SERVICES?|SYSTEMS?|SOLUTIONS?|MANAGEMENT|MGMT|CONSULTING|INTERNATIONAL|INDUSTRIES|MANUFACTURING|LABORATORIES|TECHNOLOGIES|TECH|PHARMACEUTICALS?|PHARMA|ELECTRONICS|MOTORS?|ENERGY|FOODS?|BRANDS?|STUDIOS?|MEDIA|CHURCH|MINISTRIES|TEMPLE|SYNAGOGUE|MOSQUE|UNIVERSITY|COLLEGE|SCHOOL|INSTITUTE|FOUNDATION|SOCIETY|CLUB|LODGE|POST|CHAPTER|COMMITTEE|COUNCIL|COALITION|ALLIANCE|CITY OF|COUNTY OF|COUNTY|STATE OF|TOWN OF|VILLAGE OF|BOROUGH|AUTHORITY|DISTRICT|BOARD|DEPARTMENT|DEPT|COMMISSION|AGENCY|BUREAU|CONDOMINIUM|CONDO|COOPERATIVE|COOP|HOA|APARTMENTS?|PLAZA|CENTER|CENTRE|FARMS?|RANCH|VINEYARDS?|ORCHARDS?|NURSERY|CLINIC|HOSPITAL|MEDICAL|HEALTH|DENTAL|LAW OFFICES?|AGENTS?|BROKERAGE|INSURANCE|TITLE|ESCROW|MORTGAGE|LENDING|FINANCIAL|LEASING|RENTALS?|STORAGE|LOGISTICS|TRANSPORT|TRUCKING|AIRLINES?|RAILROAD|RAILWAY|UTILITIES|TELECOM|COMMUNICATIONS?|NETWORKS?|1031|ET AL)\b')

_PERSON_STRONG = _re.compile(
    r"(LIVING\s*TRUST|FAMILY\s*TRUST|TRUST\s+DATED|TRUST\s+AGREEMENT\s+DATED|\bDTD\b|\bUTD\b|"
    r"\bU/?A/?D\b|REVOCABLE|IRREVOCABLE|ESTATE\s+OF|\bHEIRS?\b|\bET\s+AL\b|"
    r"\bET\s+UX\b|LIFE\s+ESTATE|SURVIVING\s+SPOUSE|DECEASED|\bJT\s+TEN\b|TENANTS?\s+IN\s+COMMON|"
    r"\bH/W\b|\bW/H\b|HIS\s+WIFE|HER\s+HUSBAND|\bBY\s+[A-Z][A-Z'.-]+\s+[A-Z]+\b)", _re.I)
_TRUSTEE_RE = _re.compile(r"\bTRUSTEES?\b", _re.I)
_FIN_VOCAB = _re.compile(
    r"\b(LOAN|REMIC|MORTGAGE|SECURITIZ|SERIES|FUND|POOL|CERTIFICATE|PASS|ASSET|RECEIVABLE|"
    r"INDENTURE|LAND|REALTY|BUSINESS|NUMBER|PORTFOLIO|EQUITY|INVESTMENT|VOTING|LIQUIDAT|"
    r"SETTLEMENT|LITIGATION|BANKRUPT|PENSION|RETIREMENT|PROFIT\s+SHARING|EMPLOYEE)\b", _re.I)
_HARD_CORP = _re.compile(
    r"\b(LLC|L\.?L\.?C|INC|INCORPORATED|CORP|CORPORATION|COMPANY|LTD|LP|LLP|LLLP|PLLC|PLC|BANK|"
    r"BANCORP|N\.?A\.?|SAVINGS|MORTGAGE|FINANCIAL|TITLE|ESCROW|INSURANCE|CAPITAL|HOLDINGS?|REIT)\b", _re.I)
_INSTITUTION = _re.compile(
    r"\b(BOARD|UNIVERSITY|COLLEGE|SCHOOL|DISTRICT|CHURCH|TEMPLE|SYNAGOGUE|MOSQUE|MINISTRIES|"
    r"FOUNDATION|INSTITUTE|SOCIETY|ASSOCIATION|ASSN|COUNCIL|COMMISSION|AUTHORITY|DEPARTMENT|AGENCY|"
    r"BUREAU|CITY\s+OF|COUNTY|STATE\s+OF|TOWN\s+OF|VILLAGE\s+OF|MUNICIPAL|PUBLIC|HOSPITAL|CLINIC|"
    r"MEDICAL\s+CENTER|HOA|CONDOMINIUM|COOPERATIVE)\b", _re.I)


def _has_person_marker(name):
    """A natural person is named in the string (personal trust / estate / co-owner
    language), and it is not a corporate trustee or a public institution."""
    if not name:
        return False
    if _PERSON_STRONG.search(name):
        return True
    m = _TRUSTEE_RE.search(name)
    if not m:
        return False
    lead, trail = name[:m.start()], name[m.end():]
    trail = _re.sub(r"^\s*(?:OF|FOR|UNDER)?\s*(?:THE)?\s*", "", trail, flags=_re.I)
    # a person is ACTING as trustee (nothing corporate/institutional before the word)
    if not _HARD_CORP.search(lead) and not _INSTITUTION.search(lead):
        return True
    # or the trust is NAMED FOR a person (no corporate/institutional/financial vocab)
    if _re.search(r"[A-Za-z]{2,}\s+[A-Za-z]{2,}", trail) and not _HARD_CORP.search(trail) \
            and not _INSTITUTION.search(trail) and not _FIN_VOCAB.search(trail):
        return True
    return False


_TRUST_LANG = _re.compile(
    r"\b(TRUSTS?|TRUSTEES?|ESTATES?|HEIRS?|CONSERVATOR|GUARDIAN|EXECUTOR|EXECUTRIX|"
    r"ADMINISTRATOR|ADMINISTRATRIX|BENEFICIAR)", _re.I)
_INSTITUTIONAL = _re.compile(
    r"\bBANK\b|\bBANCORP\b|\bBANCSHARES\b|\bBANKERS\b|\bN\.?A\.?\b|NATIONAL\s+ASSOCIATION|"
    r"SAVINGS\s+(BANK|AND\s+LOAN|&\s+LOAN)|FEDERAL\s+SAVINGS|CREDIT\s+UNION|\bF\.?S\.?B\.?\b|"
    r"TRUST\s+(COMPANY|CO\b|COMPANIES|BANK|SERVICES)|CORPORATE\s+TRUST|FIDUCIARY|"
    r"TITLE\s+(COMPANY|CO\b|INSURANCE|GUARANTY|AGENCY)|ESCROW|"
    r"BOARD\s+OF\s+TRUSTEES|\bUNIVERSITY\b|\bCOLLEGE\b|SCHOOL\s+DISTRICT|"
    r"CITY\s+OF|COUNTY\s+OF|STATE\s+OF|TOWN\s+OF|VILLAGE\s+OF|TOWNSHIP\s+OF|COMMONWEALTH|"
    r"HOUSING\s+AUTHORITY|\bAUTHORITY\b|\bCOMMISSION\b|\bDEPARTMENT\b|MUNICIPAL|"
    r"WELLS\s+FARGO|DEUTSCHE\s+BANK|U\.?S\.?\s+BANK|BANK\s+OF\s+NEW\s+YORK|\bMELLON\b|"
    r"JPMORGAN|JP\s+MORGAN|\bCHASE\b|CITIBANK|CITIGROUP|\bHSBC\b|\bPNC\b|FIFTH\s+THIRD|"
    r"\bREGIONS\b|\bTRUIST\b|\bBMO\b|\bANB\b|BUSEY|CHICAGO\s+TITLE|FIDELITY\s+NATIONAL|"
    r"FIRST\s+AMERICAN|OLD\s+REPUBLIC|STEWART\s+TITLE|NORTH\s+STAR\s+TRUST|WILMINGTON\s+TRUST|"
    r"COMPUTERSHARE|EQUITY\s+TRUST|MILLENNIUM\s+TRUST|\bPENSCO\b|\bLASALLE\b|\bMIDFIRST\b", _re.I)
_NAME_SHAPE = _re.compile(r"\b[A-Z][A-Z'-]{1,}\s+[A-Z]\.?\s+[A-Z][A-Z'-]{1,}\b"
                          r"|\b[A-Z][A-Z'-]{2,}\s+[A-Z][A-Z'-]{2,}\s+[A-Z]\b")



# PART B vocabulary — identical patterns to the SQL macros above, so the Python
# twin (assessor owner names) and the SQL view classify names the same way.
_INTL_ANY = _re.compile(r"""GMBH|\bMBH\b|SARL|S\.A\.R\.L|\bBHD\b|\bSDN\b|\bPTE\b|LTDA|KABUSHIKI|AKTIENGESELLSCHAFT|AKTIEBOLAG|SOCIEDAD|SOCIETE|ANONIMA|LIMITADA|NAAMLOZE|BESLOTEN|VENNOOTSCHAP|AKTIESELSKAB|OSAKEYHTIO|SPOLKA|AKCYJNA""", _re.I)
_INTL_END = _re.compile(r"""(\bAB|\bAG|\bOYJ|\bOY|\bN\.?V|\bB\.?V|\bS\.?A|\bS\.?P\.?A|\bS\.?R\.?L|\bS\.?A\.?S|\bK\.?K|\bA/S|\bAPS|\bKFT|\bPLC|\bPTY|\bSL)\.?\s*$""", _re.I)
_MAJOR_BRAND = _re.compile(r"""\bWALMART\b|\bWAL-MART\b|\bCOSTCO\b|\bKROGER\b|\bSAFEWAY\b|\bALBERTSONS\b|\bPUBLIX\b|\bAMAZON\b|\bMICROSOFT\b|\bNETFLIX\b|\bORACLE\b|\bNVIDIA\b|\bCISCO\b|\bADOBE\b|\bSALESFORCE\b|\bSIEMENS\b|\bPHILIPS\b|\bUNILEVER\b|\bNESTLE\b|\bDANONE\b|\bSANOFI\b|\bBRISTOL-?MYERS\b|\bSQUIBB\b|\bGLAXOSMITHKLINE\b|\bPFIZER\b|\bNOVARTIS\b|\bASTRAZENECA\b|\bAMGEN\b|\bBIOGEN\b|\bMODERNA\b|\bGENENTECH\b|\bABBVIE\b|\bABBOTT\b|\bTAKEDA\b|\bBOEHRINGER\b|\bREGENERON\b|\bGILEAD\b|\bNOVO\s+NORDISK\b|\bEISAI\b|\bASTELLAS\b|\bDAIICHI\b|\bOTSUKA\b|\bSUMITOMO\b|\bMITSUBISHI\b|\bTOYOTA\b|\bNISSAN\b|\bSAMSUNG\b|\bHYUNDAI\b|\bHALLIBURTON\b|\bSCHLUMBERGER\b|\bCHEVRON\b|\bEXXON\b|\bCONOCO\b|\bSHERATON\b|\bEMBASSY\s+SUITES\b|\bRADISSON\b|\bWESTIN\b|\bCARRABBA\b|\bOUTBACK\b|\bBLOOMIN\b|\bAPPLEBEE\b|\bSTARBUCKS\b|\bCHIPOTLE\b|\bPANERA\b|\bPOPEYES\b|\bCHICK-?FIL-?A\b|\bDHL\b|\bFEDEX\b|\bXPO\b|\bPEPSI\b|\bCOCA-?COLA\b|\bKEURIG\b|\bKRAFT\b|\bHEINZ\b|\bGENERAL\s+MILLS\b|\bCARGILL\b|\bBOEING\b|\bLOCKHEED\b|\bRAYTHEON\b|\bNORTHROP\b|\bHONEYWELL\b|\bCATERPILLAR\b|\bACCENTURE\b|\bDELOITTE\b|\bACCENTURE\b|\bINFOSYS\b|\bWIPRO\b|\bGLAXO\b|\bVERTEX\s+PHARM\b""", _re.I)
_GENERIC_BIZ = _re.compile(r"""SUITES|HOTELS?|MOTELS?|RESORTS?|MUSEUM|FREIGHT|SUPPLY|GRILL|PIZZA|DELI\b|BAKERY|SALON|LAUNDRY|CLEANERS|AUTOMOTIVE|COLLISION|PLUMBING|ROOFING|LANDSCAPING|CATERING|STAFFING|CONSULTANTS|OUTFITTERS|BOUTIQUE|CREAMERY|DISTRIBUT|WHOLESALE|RETAILERS?|FCU|CREDIT\s+UNION|MINING|MINES?|QUARR(Y|IES)|COLLIERY|AGGREGATES|LIMESTONE|GRAVEL""", _re.I)


def _biz_vocab(s):
    return bool(_BIZ_PY.search(s) or _INTL_ANY.search(s) or _INTL_END.search(s)
                or _MAJOR_BRAND.search(s) or _GENERIC_BIZ.search(s))

def _person_shape(s):
    return bool(_NAME_SHAPE.search(s)) or _has_person_marker(s)


_HARD_SUFFIX = _re.compile(r"\b(LLC|L\.?L\.?C|INC|INCORPORATED|CORP|CORPORATION|COMPANY|CO|LTD|LIMITED|LP|LLP|LLLP|PLLC|PLC|PC|BANK|N\.A\.|TRUST|GROUP|HOLDINGS?|PARTNERS?|ASSOCIATES?|ASSOCIATION|ENTERPRISES?|SERVICES|SOLUTIONS|SYSTEMS|PROPERTIES|DEVELOPMENT|CONSTRUCTION|GMBH|B\.?V|S\.?A|PTY|OY|AB|SARL|S\.?A\.?R\.?L|SAS|SRL|SPA|APS|NV|AG|KG|INTERNATIONAL|INCORPORATED?)\b", _re.I)
_PERSON_PARTY = _re.compile(r"^(AARON|ABIGAIL|ADAM|ALAN|ALBERT|ALEXANDER|ALEXIS|ALFRED|ALICE|ALLEN|AMANDA|AMBER|AMY|ANDREA|ANDRES|ANDREW|ANGEL|ANGELA|ANN|ANNA|ANTHONY|ARTHUR|ASHLEY|AUSTIN|BARBARA|BENJAMIN|BERNARD|BETTY|BEVERLY|BILLY|BOBBY|BRANDON|BRENDA|BRIAN|BRITTANY|BRUCE|BRYAN|CALEB|CAMILA|CARL|CARLOS|CARMEN|CAROL|CAROLYN|CATHERINE|CECIL|CHAD|CHARLES|CHERYL|CHRISTIAN|CHRISTINA|CHRISTINE|CHRISTOPHER|CLARENCE|CLIFFORD|CLYDE|CODY|CONNOR|COREY|CRYSTAL|CURTIS|CYNTHIA|DALE|DANIEL|DANIELLE|DANNY|DARRELL|DARRYL|DAVID|DEAN|DEBORAH|DEBRA|DENISE|DENNIS|DERRICK|DIANA|DIANE|DIEGO|DONALD|DONNA|DORIS|DOROTHY|DOUGLAS|DUANE|DWIGHT|DYLAN|EARL|EDDIE|EDWARD|ELENA|ELIZABETH|ELMER|EMILY|EMMA|ERIC|ETHAN|EUGENE|EVAN|EVELYN|FERNANDO|FLOYD|FRANCES|FRANCISCO|FRANK|GABRIEL|GARY|GEORGE|GERALD|GLENN|GLORIA|GRACE|GREGORY|GUADALUPE|HANNAH|HAROLD|HEATHER|HECTOR|HENRY|HOWARD|HUNTER|IAN|ISAAC|ISABELLA|IVAN|JACK|JACOB|JACQUELINE|JAMES|JANET|JANICE|JARED|JASON|JEAN|JEFFREY|JENNIFER|JEREMY|JERRY|JESSE|JESSICA|JIMMY|JOAN|JOE|JOHN|JOHNNY|JONATHAN|JORDAN|JORGE|JOSE|JOSEPH|JOSHUA|JOYCE|JUAN|JUANITA|JUDITH|JUDY|JULIA|JULIAN|JULIE|JUSTIN|KAREN|KATHERINE|KATHLEEN|KATHRYN|KAYLA|KEITH|KELLY|KENNETH|KEVIN|KIMBERLY|KYLE|LARRY|LAURA|LAUREN|LAWRENCE|LEO|LEON|LEONARD|LEROY|LEVI|LEWIS|LINDA|LISA|LOGAN|LORI|LOUIS|LUCIA|LUIS|LUKE|MADISON|MANUEL|MARCUS|MARGARET|MARIA|MARIE|MARILYN|MARIO|MARK|MARTHA|MARTIN|MARVIN|MARY|MASON|MATTHEW|MEGAN|MELISSA|MELVIN|MICHAEL|MICHELLE|MIGUEL|NANCY|NATALIE|NATHAN|NICHOLAS|NICOLE|NOAH|NORMAN|OLIVIA|OSCAR|PAMELA|PATRICIA|PATRICK|PAUL|PEDRO|PETER|PHILIP|RACHEL|RALPH|RANDY|RAYMOND|REBECCA|REGINALD|RICARDO|RICHARD|RICKY|ROBERT|RODNEY|ROGER|RONALD|ROSA|ROSE|ROY|RUSSELL|RUTH|RYAN|SAMANTHA|SAMUEL|SANDRA|SARA|SARAH|SCOTT|SEAN|SERGIO|SETH|SHARON|SHAWN|SHIRLEY|SOFIA|SOPHIA|SPENCER|STANLEY|STEPHANIE|STEPHEN|STEVEN|SUSAN|TERESA|TERRY|THERESA|THOMAS|TIFFANY|TIMOTHY|TOMMY|TRAVIS|TREVOR|TYLER|VALERIA|VICTORIA|VINCENT|VIRGINIA|WALTER|WARREN|WAYNE|WENDELL|WILLIAM|WILLIE|ZACHARY)(\s+[A-Z]\.?)?\s+[A-Z][A-Z'-]{1,}\.?(\s+(JR|SR|II|III|IV))?(\s+[A-Z]{2,4})?\.?[\s0-9()-]*$", _re.I)
_PARTY_SPLIT = _re.compile(r"[;,&/]|\bAND\b", _re.I)


# LEAK FIX (2026-08-16): mirror the SQL last_comma_first relaxation — 2-letter first
# names ('BO') + multi-trailing tokens + generational suffixes (JR/SR/II/III/IV).
_LAST_COMMA_FIRST = _re.compile(r"^[A-Z][A-Z'-]{2,},\s*[A-Z][A-Z'-]+(\s+([A-Z][A-Z'-]*|JR|SR|II|III|IV)\.?)*$", _re.I)


def _looks_personal(s):
    t = (s or "").strip()
    if _LAST_COMMA_FIRST.match(t) and not _HARD_SUFFIX.search(t):
        return True
    return any(_PERSON_PARTY.match(p.strip()) and not _HARD_SUFFIX.search(p)
               for p in _PARTY_SPLIT.split(t))


# Geo codes (token1 position) and COUNTRY codes (token2 position). A formation-jurisdiction value
# is 'REGION, COUNTRY' ('AB, CAN', 'DE, US', 'NY, US') — token1 a state/province, token2 a country.
# Exemption requires token2 to be a COUNTRY specifically (builder-2): the earlier both-in-geo rule
# leaked real people whose name-tokens both collide with state codes ('MA, AL' = Al Ma — MA is a
# common surname, AL a first name; short surnames MA/LA/GA/MO/HI/NE/PA/DE all sit in the state set).
_GEO_CODES = frozenset("""
AL AK AZ AR CA CO CT DE FL GA HI ID IL IN IA KS KY LA ME MD MA MI MN MS MO MT NE NV NH NJ NM NY
NC ND OH OK OR PA RI SC SD TN TX UT VT VA WA WV WI WY DC PR VI GU AS MP
AB BC MB NB NL NS NT NU ON PE QC SK YT
""".split())
_COUNTRY_CODES = frozenset("US USA CAN MEX MX UK GB GBR UAE EU".split())
# Anchored + alpha-only trailing tokens (builder-2): without the end anchor, 'CHICAGO, IL 60614'
# (CITY, ST ZIP — a pervasive mailing/process-address shape) would newly mask = address
# destruction. The trailing group accepts alpha name tokens ('GO, LICERIO T') but any digit/ZIP
# breaks the `$` anchor so addresses no longer match.
_COMMA_PERSON_RE = _re.compile(
    r"^\s*([A-Za-z][A-Za-z'-]{1,})\s*,\s*([A-Za-z][A-Za-z'-]{1,})(\s+[A-Za-z][A-Za-z'-]*\.?)*\s*$", _re.I)


def _is_comma_person(v):
    """ATTRIBUTE-path backstop for 'LAST, FIRST' person names that _looks_personal misses:
    2-char surnames ('XU, HUI', 'YU, CHIEN-HSIUNG', 'GO, LICERIO T') and garbled spacing
    ('KEVIN ,MOORE'). Exempts REGION,COUNTRY jurisdiction pairs ('AB, CAN', 'DE, US', 'NY, US')
    where token1 is a geo code and token2 a COUNTRY code. Callers gate on `not _is_biz_py`, so
    businesses with a hard suffix ('SMITH, INC') still serve."""
    if not v:
        return False
    m = _COMMA_PERSON_RE.match(v)
    if not m:
        return False
    last, first = m.group(1).upper(), m.group(2).upper()
    if last in _GEO_CODES and first in _COUNTRY_CODES:
        return False
    return True


def _affirmative_surname_v2(s):
    """AFFIRMATIVE-SURNAME detector (2026-08-25, review) -- Python twin of the SQL
    title-segment addition, ported here because `_mask_attributes`'s scrub() shares the
    SAME structural gap: it only masks a value that AFFIRMATIVELY looks personal
    (_looks_personal/_person_shape/_is_comma_person), so a real FIRST-MIDDLE-LAST name
    with a full middle name ('CAROL JEAN WHEELER') or a first name outside
    _PERSON_PARTY's ~230-name Anglo-centric dictionary ('PRIYA SINGH') survives
    unmasked in an attribute value exactly as it did in the title field -- verified
    empirically (store._mask_attributes leaked all 5 of today's real leak names when
    embedded as a bare attribute value before this fix).

    Rule: for an exactly-2 or exactly-3 token string, the LAST token is a common US
    census surname (_SURNAMES_COMMON, ~7,500 @freq>=0.002 -- large and not
    Anglo-skewed the way the given-name dictionary is) AND the FIRST token is NOT
    itself a common surname (else 'GRESHAM SMITH' style two-surname business names
    false-positive). Middle token unconstrained for the 3-token case.

    TRIED relaxing the 3-token rule to drop the first-not-surname check too (to catch
    'THAI HOA NGUYEN', where THAI is itself a common surname) -- REVERTED, it reopened
    5 over-masks on the adjudicated set ('BARNES & NOBLE', 'GRACE LUTHERAN CHURCH',
    'CITY OF SMILEY' -- CHURCH/NOBLE/SMILEY are all real surnames too, so this
    collision is common at 3 tokens, not rare). Thai-Hoa-Nguyen-class (both ends
    double as surnames) is an accepted, narrower residual. Verified: 0 new over-masks
    on the 68-case adjudicated set; 1 accepted residual FP ('NFA BURGER', same as the
    SQL twin)."""
    toks = (s or "").strip().upper().split()
    if len(toks) not in (2, 3):
        return False
    first, last = toks[0], toks[-1]
    return last in _SURNAMES_COMMON and first not in _SURNAMES_COMMON


_JUNK_NOISE = _re.compile(
    r"; ?NA|^NA ?;|^NA NA|NULL NULL|^NULL |(^| )NONE( |;|$)"
    r"|AS OWNER OF |AS AUTHORIZED SIGNATORY| ; NA| NA ; | NA NA"
    r"|[A-Z] NA [A-Z]", _re.I)


def _junk_noise(s):
    """Standalone NA/NULL/NONE placeholder, ';'-list, or 'AS OWNER OF' clause =
    junk or a person past the corp-suffix rescue. Mirrors junk_noise() in SQL."""
    return bool(s) and bool(_JUNK_NOISE.search(s))


def _is_biz_py_v1(name):
    """Business ONLY if it has a business token, names no natural person, and —
    when the string carries trust/estate language — looks institutional with no
    person-shape. Mirrors is_biz_safe() in SQL; fail-safe toward masking."""
    if not name:
        return False
    s = str(name).upper()
    if not _biz_vocab(s) or _has_person_marker(s) or _looks_personal(s):
        return False
    if _junk_noise(s):        # mirrors junk_noise() in SQL (2026-08-07)
        return False
    if _TRUST_LANG.search(s):
        return bool(_INSTITUTIONAL.search(s)) and not _person_shape(s)
    return True


# ===== CLASSIFIER v2 (env flag PQ_CLASSIFIER_V2, additive, keep->withheld ONLY) =====
# review rule-deltas 2026-08-21. v2 can only reclassify a v1-BUSINESS as a person
# (never the reverse), so it never newly leaks. Rollback floor = flag off. When this
# lands + re-masks, the parcels _mask_owner shim is deleted (serve+ingest reconverge).
_CLS_V2 = os.environ.get("PQ_CLASSIFIER_V2") == "1"


def _load_given_clean():
    try:
        p = os.environ.get("PQ_GIVEN_NAMES") or os.path.join(HERE, "census_given_names_v1.json")
        d = json.load(open(p))
        return frozenset(n["name"].upper() for n in d.get("names", [])
                         if n.get("collision") is None and (n.get("freq_pct") or 0) >= 0.001)
    except Exception:
        return frozenset()


_GIVEN_CLEAN = _load_given_clean()


def _load_surnames_common():
    try:
        p = os.environ.get("PQ_SURNAMES") or os.path.join(HERE, "census_surnames_common_v1.json")
        d = json.load(open(p))
        return frozenset(k.upper() for k in (d.get("surnames") or {}).keys())
    except Exception:
        return frozenset()


_SURNAMES_COMMON = _load_surnames_common()


def _sql_str_array(names):
    """SQL array literal of the (already upper-cased) census names, single-quote-escaped.
    Subquery-FREE so the v2 census membership check is legal INSIDE the title segment-lambda
    (DuckDB forbids `x IN (SELECT ...)` in a lambda body). Built from the SAME frozensets the
    table-based path used, so verdicts are byte-identical (review parity-verifies)."""
    return "[" + ",".join("'" + n.replace("'", "''") + "'" for n in sorted(names)) + "]"


_GIVEN_ARR_SQL = _sql_str_array(_GIVEN_CLEAN)
_SURNAMES_ARR_SQL = _sql_str_array(_SURNAMES_COMMON)


# ---- SQL twin of the v2 overrides (parity with the Python _v2_person_override) ----
# Real lookup tables (given_clean_v2 / surnames_common_v2) created per-connection in
# _fresh_con when the flag is on — the name sets ARE the semantics (review), not a
# regex approximation. Macros resolve lazily, so the tables exist before any query.
_V2_SQL = r"""
CREATE OR REPLACE MACRO generic_biz_v2(x) AS x IS NOT NULL AND regexp_matches(upper(x),
  '\b(SUITES|HOTELS?|MOTELS?|RESORTS?|MUSEUM|FREIGHT|SUPPLY|GRILL|PIZZA|DELI|BAKERY|SALON|LAUNDRY|CLEANERS|AUTOMOTIVE|COLLISION|PLUMBING|ROOFING|LANDSCAPING|CATERING|STAFFING|CONSULTANTS|OUTFITTERS|BOUTIQUE|CREAMERY|DISTRIBUT\w*|WHOLESALE|RETAILERS?|FCU|CREDIT\s+UNION|MINING|MINES?|QUARRY|QUARRIES|COLLIERY|AGGREGATES|LIMESTONE|GRAVEL)\b');
-- #4 strip trailing trust/role tokens (repeated), a trailing parenthetical role, and
-- comma-attached suffixes; NEVER strip TRUST; strip EST/ESTATE only when the whole
-- string has no 'REAL ESTATE' (RE2 has no lookbehind, so gate at the CASE level).
-- SUBQUERY-FREE (2026-08-25): was a WITH...SELECT CTE (illegal inside the title segment-lambda);
-- rewritten as nested regexp_replace with the paren-stripped base (A) and role-stripped (B)
-- inlined. Identical semantics: strip trailing paren-role, strip repeated role suffixes, then
-- strip EST/ESTATE ONLY when 'REAL ESTATE' is absent, then trim trailing punctuation.
CREATE OR REPLACE MACRO strip_role_v2(x) AS
  trim(regexp_replace(
    CASE WHEN regexp_matches(regexp_replace(upper(trim(x)), '\s*\([^)]*\)\s*$', ''), 'REAL\s+ESTATE')
         THEN regexp_replace(regexp_replace(upper(trim(x)), '\s*\([^)]*\)\s*$', ''), '([,\s]+(TR|TTEE|TRUSTEES?|REV|LIV|FAM|ETAL|LE|JT|JTRS|TEN|COM|ENT|JR|SR|II|III|IV|C/O|C-O|ET\s+AL|LIFE\s+ESTATE)\.?)+\s*$', '')
         ELSE regexp_replace(regexp_replace(regexp_replace(upper(trim(x)), '\s*\([^)]*\)\s*$', ''), '([,\s]+(TR|TTEE|TRUSTEES?|REV|LIV|FAM|ETAL|LE|JT|JTRS|TEN|COM|ENT|JR|SR|II|III|IV|C/O|C-O|ET\s+AL|LIFE\s+ESTATE)\.?)+\s*$', ''), '([,\s]+(EST|ESTATE)\.?)+\s*$', '')
    END, '[,\s.]+$', ''));
-- #3 short-CJK 'LAST, FIRST' with a 2-char romanized surname; guarded on hard corp
-- suffix + geo. (Institution guard handled by hard_corp_suffix breadth here.)
CREATE OR REPLACE MACRO short_comma_person_v2(x) AS x IS NOT NULL
  AND regexp_matches(upper(trim(x)), '^[A-Z]{2}\s*,\s*[A-Z][A-Z''-]*(\s+[A-Z][A-Z''-]*)?$')
  AND NOT hard_corp_suffix(x)
  AND NOT regexp_matches(upper(x), '\b(BOARD|UNIVERSITY|COLLEGE|SCHOOL|DISTRICT|CHURCH|TEMPLE|FOUNDATION|INSTITUTE|SOCIETY|ASSOCIATION|COUNCIL|COMMISSION|AUTHORITY|DEPARTMENT|BUREAU|HOSPITAL|CLINIC)\b')
  AND NOT (regexp_extract(upper(trim(x)), '^([A-Z]{2})', 1) IN ('AL','AK','AZ','AR','CA','CO','CT','DE','FL','GA','HI','ID','IL','IN','IA','KS','KY','LA','ME','MD','MA','MI','MN','MS','MO','MT','NE','NV','NH','NJ','NM','NY','NC','ND','OH','OK','OR','PA','RI','SC','SD','TN','TX','UT','VT','VA','WA','WV','WI','WY','DC','PR','AB','BC','MB','NB','NL','NS','NT','NU','ON','PE','QC','SK','YT'));
-- AFFIRMATIVE person-shape: no digit/&//, 2-4 alpha tokens (comma as separator).
CREATE OR REPLACE MACRO affirmative_person_v2(x) AS x IS NOT NULL
  AND NOT regexp_matches(x, '[0-9&/]')
  AND NOT regexp_matches(upper(x), '''S\b')                                     -- possessive
  AND NOT regexp_matches(upper(regexp_replace(x, ',', ' ', 'g')), '(^| )(OF|AND|THE)( |$)')  -- stop-words
  AND regexp_matches(upper(trim(regexp_replace(x, ',', ' ', 'g'))),
                     '^[A-Z][A-Z''.-]*(\s+[A-Z][A-Z''.-]*){1,3}$');
-- 1b first-name authority via REAL table lookups; org-noun token2 (incl is_biz words
-- like CENTER) gates on the surname set.
CREATE OR REPLACE MACRO fname_authority_v2(x) AS x IS NOT NULL
  AND len(string_split(upper(trim(x)), ' ')) = 2
  AND regexp_matches(upper(trim(x)), '^[A-Z][A-Z''-]+\s+[A-Z][A-Z''-]+$')
  AND NOT hard_corp_suffix(x)
  AND (upper(string_split(trim(x), ' ')[1]) IN (SELECT name FROM given_clean_v2))
  AND (
    NOT (is_biz(string_split(upper(trim(x)), ' ')[2])
         OR generic_biz_v2(string_split(upper(trim(x)), ' ')[2])
         OR regexp_matches(string_split(upper(trim(x)), ' ')[2], '\b(BOARD|UNIVERSITY|COLLEGE|SCHOOL|DISTRICT|CHURCH|TEMPLE|FOUNDATION|INSTITUTE|SOCIETY|ASSOCIATION|COUNCIL|COMMISSION|AUTHORITY|DEPARTMENT|BUREAU|HOSPITAL|CLINIC)\b')
         OR major_brand(string_split(upper(trim(x)), ' ')[2]))
    OR (upper(string_split(trim(x), ' ')[2]) IN (SELECT name FROM surnames_common_v2))
  );
CREATE OR REPLACE MACRO v2_person_override(x) AS x IS NOT NULL AND (
     (generic_biz(x) AND NOT generic_biz_v2(x) AND NOT (is_biz(x) OR intl_suffix(x) OR major_brand(x)) AND affirmative_person_v2(x))
  OR (strip_role_v2(x) <> upper(trim(x)) AND NOT is_biz_safe_v1(strip_role_v2(x)) AND affirmative_person_v2(strip_role_v2(x)))
  OR short_comma_person_v2(x)
  OR fname_authority_v2(x));
CREATE OR REPLACE MACRO is_biz_safe(x) AS is_biz_safe_v1(x) AND NOT v2_person_override(x);
"""
# LAMBDA-SAFETY REFACTOR (2026-08-25): the census membership was `x IN (SELECT name FROM
# given_clean_v2/surnames_common_v2)` — a correlated subquery, ILLEGAL inside the title
# segment-lambda (list_filter(..., s -> ... is_biz_safe(s))), which is why v2 could never be
# turned on at serve (it would 500 the records view). Swap to `list_contains(<const array>, x)`
# — subquery-free, lambda-legal, and constant-folded (also drops per-row subquery re-plan). The
# arrays are built from the SAME _GIVEN_CLEAN / _SURNAMES_COMMON frozensets, so membership is
# identical. _v2_setup_tables is now vestigial (no macro references the tables) but left inert.
_V2_SQL = _V2_SQL.replace(
    "(upper(string_split(trim(x), ' ')[1]) IN (SELECT name FROM given_clean_v2))",
    f"list_contains({_GIVEN_ARR_SQL}, upper(string_split(trim(x), ' ')[1]))")
_V2_SQL = _V2_SQL.replace(
    "(upper(string_split(trim(x), ' ')[2]) IN (SELECT name FROM surnames_common_v2))",
    f"list_contains({_SURNAMES_ARR_SQL}, upper(string_split(trim(x), ' ')[2]))")
if _CLS_V2:
    _MACROS = _MACROS + _V2_SQL


PERSON_RULE_HASH_PRE_REFACTOR = "16e9741d906a"
# ONE EXPECTED HASH PER FLAG STATE (2026-09-10, the external reviewer step 1). The composed hash covers
# _MACROS, which differs by PQ_CLASSIFIER_V2, and the graph DDL itself differs too (the
# v2_person_override term is only definable when the v2 macros exist). A single expected
# constant proven flag-on turned the flag-off "rollback" into a crash on every connection.
# Each constant is set ONLY after its own independent equivalence proof
# (qa/resolution/PERSON_GATE_EQUIVALENCE_PROOF.json for v2, _V1.json for v1). A None here
# means "no proof yet" and the guard REFUSES; it is never pinned to whatever hash happens
# to come out, because that would be the assertion weakened to boot.
EXPECTED_PERSON_RULE_HASH_V2 = "c22c5e14ca0a"
EXPECTED_PERSON_RULE_HASH_V1 = "7194bff83f4f"   # pinned 2026-09-10: PERSON_GATE_EQUIVALENCE_PROOF_V1.json (0/3,777,021 disagreements), review review cleared
EXPECTED_PERSON_RULE_HASH = EXPECTED_PERSON_RULE_HASH_V2 if _CLS_V2 else EXPECTED_PERSON_RULE_HASH_V1


def person_gate_state():
    """The classifier state every artifact must record beside the person-rule hash:
    which flag state composed the gate, and the hash it composed to. Read this, never
    the flag alone; a hash without its state is a number nobody can re-verify."""
    _, h = graph_person_surface()
    return {"classifier": "v2" if _CLS_V2 else "v1", "person_rule_hash": h,
            "person_rule_hash_pre_refactor": PERSON_RULE_HASH_PRE_REFACTOR}


def _compose_graph_person(guard=True):
    """Compose the graph person-gate DDL for the ACTIVE flag state and return
    (ddl, composed_hash, state). With guard=True (the only way serve and ingest call
    it, via graph_person_surface) the hash is checked against this state's proven
    constant and REFUSES on drift or on no proof. guard=False exists for exactly one
    caller, the equivalence proof runner, which must observe an unproven surface in
    order to prove it; nothing that serves or writes an artifact may pass it."""
    return _graph_person_impl(guard)


def graph_person_surface():
    """Return the single graph person-gate DDL and its composed rule hash.

    Consumers execute ``_MACROS`` and then this DDL.  Keeping both the repaired
    surname-segment rule and the WITHHELD sentinel here prevents extraction,
    materialization, and verification from assembling subtly different gates.
    EXPECTED_PERSON_RULE_HASH is bumped only after re-running the person-gate
    equivalence proof, never reflexively edited to silence this runtime guard.
    """
    ddl, composed_hash, _state = _graph_person_impl(True)
    return ddl, composed_hash


def _graph_person_impl(guard):
    withheld = WITHHELD.replace("'", "''")
    ddl = """
CREATE OR REPLACE MACRO surname_seg_person(x) AS
len(list_filter(regexp_split_to_array(x, '—| - '),
    s -> (looks_personal(trim(s)) OR has_person_marker(trim(s)) OR person_shape(trim(s))
          OR (len(string_split(trim(s), ' ')) = 2
              AND list_contains({_SURNAMES_ARR_SQL}, upper(string_split(trim(s),' ')[2]))
              AND NOT list_contains({_SURNAMES_ARR_SQL}, upper(string_split(trim(s),' ')[1])))
          OR (len(string_split(trim(s), ' ')) = 3
              AND list_contains({_SURNAMES_ARR_SQL}, upper(string_split(trim(s),' ')[3]))
              AND NOT list_contains({_SURNAMES_ARR_SQL}, upper(string_split(trim(s),' ')[1]))))
         AND NOT coalesce(is_biz_safe(trim(s)), FALSE))) > 0;
CREATE OR REPLACE MACRO graph_person(x) AS (
  is_person_vehicle(upper(x)) OR looks_personal(x) OR person_shape(x)
  OR has_person_marker(x) OR junk_noise(x){v2_term}
  OR surname_seg_person(x) OR x='{withheld}'
);
""".format(v2_term=" OR v2_person_override(x)" if _CLS_V2 else "", withheld=withheld,
           _SURNAMES_ARR_SQL=_SURNAMES_ARR_SQL)
    state = "v2" if _CLS_V2 else "v1"
    expected = EXPECTED_PERSON_RULE_HASH_V2 if _CLS_V2 else EXPECTED_PERSON_RULE_HASH_V1
    composed_hash = hashlib.sha1((_MACROS + ddl).encode("utf-8")).hexdigest()[:12]
    if not guard:
        return ddl, composed_hash, state
    if expected is None:
        raise RuntimeError(
            f"Person gate ({state}) has NO equivalence proof on record (composed hash "
            f"{composed_hash}). Refusing to serve an unproven person gate. Run "
            f"qa/resolution/person_gate_equivalence_proof.py for this flag state, review the "
            f"JSON it writes, then pin EXPECTED_PERSON_RULE_HASH_{state.upper()}."
        )
    if composed_hash != expected:
        raise RuntimeError(
            f"Person gate ({state}) changed "
            f"(composed hash {composed_hash} != expected {expected}). "
            "A deliberate change requires re-running the person-gate equivalence proof "
            "for THIS flag state and updating its PERSON_GATE_EQUIVALENCE_PROOF json, then "
            f"updating EXPECTED_PERSON_RULE_HASH_{state.upper()} and re-verifying."
        )
    return ddl, composed_hash, state


def _v2_setup_tables(con):
    """Create the census lookup tables the SQL v2 macros join against (flag-on only)."""
    if not _CLS_V2:
        return
    con.execute("CREATE TABLE IF NOT EXISTS given_clean_v2(name VARCHAR)")
    con.execute("CREATE TABLE IF NOT EXISTS surnames_common_v2(name VARCHAR)")
    if not con.execute("SELECT count(*) FROM given_clean_v2").fetchone()[0]:
        con.executemany("INSERT INTO given_clean_v2 VALUES (?)", [(n,) for n in _GIVEN_CLEAN])
    if not con.execute("SELECT count(*) FROM surnames_common_v2").fetchone()[0]:
        con.executemany("INSERT INTO surnames_common_v2 VALUES (?)", [(n,) for n in _SURNAMES_COMMON])

# #1 every _GENERIC_BIZ alternative \b-anchored so it can't substring-match a name
_GENERIC_BIZ_V2 = _re.compile(
    r"\b(SUITES|HOTELS?|MOTELS?|RESORTS?|MUSEUM|FREIGHT|SUPPLY|GRILL|PIZZA|DELI|BAKERY|SALON|"
    r"LAUNDRY|CLEANERS|AUTOMOTIVE|COLLISION|PLUMBING|ROOFING|LANDSCAPING|CATERING|STAFFING|"
    r"CONSULTANTS|OUTFITTERS|BOUTIQUE|CREAMERY|DISTRIBUT\w*|WHOLESALE|RETAILERS?|FCU|"
    r"CREDIT\s+UNION|MINING|MINES?|QUARRY|QUARRIES|COLLIERY|AGGREGATES|LIMESTONE|GRAVEL)\b", _re.I)

# #3 short-CJK comma: 2-char romanized surname + given part
_SHORT_COMMA_RE = _re.compile(
    r"^\s*([A-Za-z]{2})\s*,\s*([A-Za-z][A-Za-z'-]*(?:\s+[A-Za-z][A-Za-z'-]*)?)\s*$")

# #4 trailing trust/role tokens to strip from a COPY (doc list)
_ROLE_SUFFIX_V2 = {"TR", "TTEE", "TRUSTEE", "TRUSTEES", "REV", "LIV", "FAM", "EST", "ETAL",
                   "LE", "JT", "JTRS", "TEN", "COM", "ENT", "JR", "SR", "II", "III", "IV"}
_PAREN_ROLE = _re.compile(r"\s*\([^)]*\)\s*$")


def _strip_role_suffix_v2(name):
    """Peel trailing role/trust suffixes + a trailing parenthetical role. GUARDS:
    never strip TRUST/TRUSTS, never strip ESTATE after REAL."""
    s = _PAREN_ROLE.sub("", name.strip())
    changed = True
    while changed and s:
        changed = False
        s2 = s.rstrip(" ,.")                          # normalize trailing punctuation so
        if s2 != s:                                   # comma-attached roles ('..., JR.') peel
            s = s2; changed = True; continue
        up = s.upper()
        if up.endswith(" ET AL"):
            s = s[:-6].strip(); changed = True; continue
        if up.endswith(" LIFE ESTATE"):
            s = s[:-len(" LIFE ESTATE")].strip(); changed = True; continue
        if up.endswith(" C/O") or up.endswith(" C-O"):
            s = s[:-4].strip(); changed = True; continue
        toks = s.split()
        if len(toks) < 2:
            break
        last = toks[-1].upper().strip(".,")
        if last in ("TRUST", "TRUSTS"):
            break
        if last in ("EST", "ESTATE") and toks[-2].upper() == "REAL":
            break
        if last in _ROLE_SUFFIX_V2:
            s = " ".join(toks[:-1]); changed = True
    return s


def _short_comma_person(name):
    m = _SHORT_COMMA_RE.match(name)
    if not m:
        return False
    last, first = m.group(1).upper(), m.group(2).upper()
    if _HARD_SUFFIX.search(name) or _INSTITUTION.search(name.upper()):
        return False                                  # 'MCI, LLC' / org token -> not a person
    if last in _GEO_CODES and first.split()[0] in _COUNTRY_CODES:
        return False                                  # jurisdiction pair
    return True


def _affirmative_person(s):
    """AFFIRMATIVE person-shape (review final-pass): 2-4 alpha tokens (comma treated
    as a separator for LAST,FIRST), NO digits / '&' / '/'. Branches #1 and #4 must
    require this before reclassifying — absence-of-biz alone flips coined single tokens
    (SALONCENTRIC), statutory trusts (4801 CIMARRON STATUTORY TR), and correct-compound
    substrings (WATERPROOFING) to person. Compound multi-person names ('&'/'/') revert
    to v1 (residual class #5)."""
    if not s or any(c.isdigit() for c in s) or "&" in s or "/" in s:
        return False
    if _re.search(r"'S\b", s, _re.I):          # possessive ('JASMINE'S ...') is never a bare person
        return False
    toks = [t for t in s.replace(",", " ").split() if t]
    if not (2 <= len(toks) <= 4) or any(t.upper() in ("OF", "AND", "THE") for t in toks):
        return False                            # no person name contains OF/AND/THE
    return all(_re.match(r"^[A-Z][A-Z'.-]*$", t, _re.I) for t in toks)


def _v2_person_override(name):
    """Called ONLY when v1 said business. True => reclassify as person (withhold).
    Additive: every branch is a person-signal that v1 missed."""
    s = name.upper().strip()
    # (#1) v1's biz match was an UNANCHORED generic-biz substring (MINE in JASMINE) AND
    # the name is affirmatively person-shaped
    if (_GENERIC_BIZ.search(s) and not _GENERIC_BIZ_V2.search(s) and not (
            _BIZ_PY.search(s) or _INTL_ANY.search(s) or _INTL_END.search(s)
            or _MAJOR_BRAND.search(s)) and _affirmative_person(s)):
        return True
    # (#4) trust/role suffix: strip a COPY; person only if the remainder is not a
    # business AND is affirmatively person-shaped (blocks HYF/statutory-trust/digit forms)
    stripped = _strip_role_suffix_v2(name)
    if stripped != name and not _is_biz_py_v1(stripped) and _affirmative_person(stripped):
        return True
    # (#3) short-CJK 'LAST, FIRST' with a 2-char surname
    if _short_comma_person(name):
        return True
    # (#1b / CMS) first-name authority: bare 2-token 'GIVEN SURNAME', GIVEN in CLEAN
    # census, no org suffix/institution -> the surname is just an org-token collision
    toks = [t for t in s.replace(",", " ").split() if t]
    if (len(toks) == 2 and toks[0] in _GIVEN_CLEAN and toks[0].isalpha()
            and _re.match(r"^[A-Z'-]+$", toks[1]) and not _HARD_SUFFIX.search(s)):
        # bare 2-token 'CLEAN-GIVEN token2'. If token2 is an ORG-WORD (SALON/GRILL/
        # CHURCH), the pattern is ambiguous — 'JENNIFER SALON' is a real small business.
        # builder-2 amendment: fire ONLY when token2 is ALSO a common surname (CHURCH/
        # COUNCIL/MOORE .003+, but SALON/GRILL/BAKERY absent). Non-org-word token2
        # (LEEK, GHUKASYAN) is a surname by default and fires directly.
        t2 = toks[1]
        is_orgword = bool(_BIZ_PY.search(t2) or _GENERIC_BIZ_V2.search(t2)
                          or _INSTITUTION.search(t2) or _MAJOR_BRAND.search(t2))
        if not is_orgword or t2 in _SURNAMES_COMMON:
            return True
    return False


def _is_biz_py(name):
    """v1 result, then the v2 person-overrides when PQ_CLASSIFIER_V2 is on."""
    biz = _is_biz_py_v1(name)
    if biz and _CLS_V2 and _v2_person_override(name):
        return False
    return biz


def _mask_name(name):
    """Python-side mask for owner/party names outside the SQL view."""
    if not WITHHOLD or name is None:
        return name, "entity"
    return (name, "entity") if _is_biz_py(name) else (WITHHELD, "individual")

SUP = os.path.join(DATA_DIR, "suppressions.json")
_sup_cache = {"mtime": None, "records": [], "parcels": [], "addr_base": [], "names": [], "datasets": []}

def _suppressions():
    """Load the suppression list (removal requests / NJ Daniel's Law / takedowns).
    Entries: {type: record|parcel|name_address, ...}. Reloads on file change.
    Over-suppression is the safe direction — an address match hides every record
    at that address regardless of name."""
    import json
    if not os.path.exists(SUP):
        _sup_cache.update({"mtime": None, "records": [], "parcels": [], "addr_base": [], "names": [], "datasets": []})
        return _sup_cache
    m = os.path.getmtime(SUP)
    if m == _sup_cache["mtime"]:
        return _sup_cache
    entries = json.load(open(SUP))
    recs, pars, addrs, names, dsets = [], [], [], [], []
    for e in entries:
        t = e.get("type")
        if t == "record" and e.get("record_id"):
            recs.append(e["record_id"])
        elif t == "parcel" and e.get("parcel_id"):
            pars.append(e["parcel_id"])
        elif t == "dataset" and e.get("dataset"):
            dsets.append(e["dataset"])   # license gate: whole dataset off the served surface
        elif t == "name_address" and e.get("address"):
            addrs.append(e["address"])
            if e.get("name"):
                names.append(e["name"].strip().upper())
    # normalize addresses with the SAME base() the store uses
    ab = []
    if addrs:
        c = duckdb.connect(); c.execute(_MACROS)
        for a in addrs:
            r = c.execute("SELECT base(?)", [a]).fetchone()[0]
            if r:
                ab.append(r)
    _sup_cache.update({"mtime": m, "records": recs, "parcels": pars, "addr_base": ab, "names": names, "datasets": dsets})
    return _sup_cache

def _sql_lit(vals):
    return ",".join("'" + v.replace("'", "''") + "'" for v in vals)

SEARCH_DB = os.path.join(DATA_DIR, "search", "search.duckdb")


def _view_sql(view_name, rec_src, cmap_src, pmap_src, has_cmap, has_pmap,
              gmap_src="", has_gmap=False, pgmap_src="", has_pgmap=False):
    """The ONE definition of the served view: person-name masking, the canonical,
    parcel, and county/place-geography joins, and the suppression filter. Both the
    global view and the pruned fast-path view are built from this, so the fast path
    cannot drift from the slow path on any privacy or licensing gate."""
    cm = (f"LEFT JOIN (SELECT record_id, canonical_entity_id, entity_link, entity_confidence "
          f"FROM {cmap_src}) m USING (record_id)" if has_cmap else "")
    # PERSON-SAFETY RE-IDENTIFICATION FIX (2026-08-25). canonical_entity_id is
    # 'NA:'||md5(entkey(name)||'|'||base(address)) (ingest/resolver.py:31 + ~13 builders). For a
    # WITHHELD individual that id is md5 of their REAL name and their (displayed) address — a
    # re-identification CONFIRMATION ORACLE any API-key holder can run: iterate candidate names,
    # recompute the md5, match the exposed id. Confirmed 12/12 by review; ~74% of masked
    # individuals across 15+ datasets carried a recomputable id. Serve containment: NULL the WHOLE
    # resolution triple whenever entity_name is masked to the sentinel (entity_link='name+address'
    # is itself a tell that the id was name-keyed, so NULL it too, not just the id). base masks
    # entity_name to the sentinel in the WITHHOLD path, so r.entity_name here IS the masked value.
    # Env-flaggable rollback floor (PQ_MASK_RESOLUTION_IDS=0). The deeper build-time fix — never
    # compute NA: for person-shaped records — must follow; the raw ids remain in canonical_map and
    # any reader of the map (vs this masked view) is still exposed.
    _mask_res = os.environ.get("PQ_MASK_RESOLUTION_IDS", "1") == "1"
    if not has_cmap:
        cmsel = "NULL canonical_entity_id, NULL entity_confidence, NULL entity_link"
    elif WITHHOLD and _mask_res:
        cmsel = (f"CASE WHEN r.entity_name = '{WITHHELD}' THEN NULL ELSE m.canonical_entity_id END canonical_entity_id, "
                 f"CASE WHEN r.entity_name = '{WITHHELD}' THEN NULL ELSE m.entity_confidence END entity_confidence, "
                 f"CASE WHEN r.entity_name = '{WITHHELD}' THEN NULL ELSE m.entity_link END entity_link")
    else:
        cmsel = "m.canonical_entity_id, m.entity_confidence, m.entity_link"
    pm = (f"LEFT JOIN (SELECT * EXCLUDE (dataset, key_type) FROM {pmap_src}) p USING (record_id)"
          if has_pmap else "")
    pmsel = ("p.parcel_id, p.parcel_id_kind, p.parcel_state, p.parcel_county, "
             "p.match_method spine_match, p.match_confidence spine_confidence, p.parcel_candidates"
             if has_pmap else
             "NULL parcel_id, NULL parcel_id_kind, NULL parcel_state, NULL parcel_county, "
             "NULL spine_match, NULL spine_confidence, NULL parcel_candidates")
    # CANONICAL GEOGRAPHY L2: precise county FIPS + place/city GEOID resolved per-record
    # by point-in-polygon (lat/lon vs Census TIGER). FIPS/GEOID/name carry no PII, no mask.
    gm = (f"LEFT JOIN (SELECT record_id, county_fips, county_state FROM {gmap_src}) g USING (record_id)"
          if has_gmap else "")
    gsel = ("g.county_fips, g.county_state"
            if has_gmap else "NULL county_fips, NULL county_state")
    pgm = (f"LEFT JOIN (SELECT record_id, place_geoid, place_name, place_state FROM {pgmap_src}) gp USING (record_id)"
           if has_pgmap else "")
    pgsel = ("gp.place_geoid, gp.place_name, gp.place_state"
             if has_pgmap else "NULL place_geoid, NULL place_name, NULL place_state")
    sup = _suppressions()
    conds = []
    if sup["datasets"]:
        conds.append(f"r.dataset NOT IN ({_sql_lit(sup['datasets'])})")
    if sup["records"]:
        conds.append(f"r.record_id NOT IN ({_sql_lit(sup['records'])})")
    if sup["parcels"]:
        conds.append(f"(p.parcel_id IS NULL OR p.parcel_id NOT IN ({_sql_lit(sup['parcels'])}))"
                     if has_pmap else "1=1")
        conds.append(f"(r.parcel IS NULL OR r.parcel NOT IN ({_sql_lit(sup['parcels'])}))")
    if sup["addr_base"]:
        conds.append(f"(r.address_base IS NULL OR r.address_base NOT IN ({_sql_lit(sup['addr_base'])}))")
    where = ("WHERE " + " AND ".join(conds)) if conds else ""
    if WITHHOLD:
        # TITLE masking is gated on the TITLE's OWN person-shape, NOT on entity_name.
        # The old rule ("withhold title whenever entity_name isn't biz-safe") blanked
        # every permit's DESCRIPTION ("ROOF - 123 MAIN ST") just because the contractor
        # was an individual — destroying utility (e.g. CO permits) with no privacy gain,
        # since a description is not a person. Now: withhold title only when the title
        # itself reads as a natural person (looks_personal / person markers / person
        # shape), OR when the title is literally the withheld entity name (entity records
        # where title = the person's name). Permit descriptions pass; person-name titles
        # are still withheld — person-exclusion holds.
        base = f"""(SELECT * REPLACE (
            CASE WHEN entity_name IS NULL OR is_biz_safe(entity_name) THEN entity_name
                 ELSE '{WITHHELD}' END AS entity_name,
            CASE WHEN entity_name IS NULL OR is_biz_safe(entity_name) THEN entity_key
                 ELSE NULL END AS entity_key,
            CASE WHEN source_dataset IN ({INSTITUTIONAL_TITLE_SRC_SQL})
                   -- institutional-title-only datasets: the title is a synthesized code
                   -- (e.g. a BLM MLRS product description like 'REMOTE CON BL V COM S T'),
                   -- never a natural person, so the person-shape heuristic only ever
                   -- FALSE-POSITIVES here. entity_name/entity_key masking above is
                   -- universal and unchanged — this exempts the TITLE only.
                   OR title IS NULL
                   -- NULL-SAFE: when entity_name IS NULL the (title = entity_name ...) term
                   -- is NULL, which without this coalesce makes the whole WHEN NULL and the
                   -- CASE fall to ELSE — silently withholding the title of EVERY null-
                   -- entity_name record with a benign title (FEMA claims, many permits).
                   -- The shape predicates already catch person-name titles; a null entity
                   -- carries no person, so coalesce the person test to FALSE.
                   -- R2 FIX (2026-08-16 regression): the person-shape TITLE triggers must be
                   -- SUBORDINATE to is_biz_safe. person_shape is looser than is_biz_safe (the
                   -- latter does NOT subtract person_shape), so a biz-safe name shown as
                   -- entity_name (SEC funds/LPs, TX-franchise REITs like 'GREYSTAR STUDENT
                   -- HOUSING GROWTH & INCOME FUND, LP') tripped person_shape on its IDENTICAL
                   -- title -> title withheld while entity_name rendered = self-contradiction,
                   -- corrupting the field. Gate behind NOT is_biz_safe(title): a biz-safe title
                   -- is never person-masked (same authority that governs entity_name). A real
                   -- person-name title (not biz_safe) still withholds. (looks_personal/
                   -- has_person_marker are already inside is_biz_safe's negation, so the guard
                   -- only changes person_shape — the exact over-mask.)
                   OR NOT coalesce(
                       -- OWNER-GATED person-shape (2026-08-18): the person-shape TITLE test is
                       -- gated on the OWNER's biz-safeness, NOT the composed title's. A category
                       -- suffix injects business words into the title ('JEREMY J. COHEN — PEDDLER,
                       -- NON-FOOD' -> 'FOOD' makes is_biz_safe(title) spuriously TRUE), which under
                       -- the old NOT is_biz_safe(title) gate un-masked the person's name. Gating on
                       -- the OWNER fixes that AND still avoids over-masking: person_shape(title) is
                       -- FALSE for suffix-less BUSINESSES ('MCDONALD''S', 'MOTI CAFE'), so their
                       -- titles still show even though their entity_name is withheld; it only fires
                       -- on genuinely person-shaped titles ('JEREMY J. COHEN'). Biz-safe owners
                       -- (GREYSTAR ... FUND, LP) still show (no self-contradiction).
                       -- SEGMENT-WISE person-shape (2026-08-18): titles are composed
                       -- ('OWNER — CATEGORY' for licenses, 'PREFIX — OWNER' for assessments), so
                       -- a whole-title person check fails two ways: a category suffix injects biz
                       -- words that flip is_biz_safe(title) TRUE and un-mask the person ('JEREMY J.
                       -- COHEN — PEDDLER, NON-FOOD'), and a person in the title while entity_name is
                       -- a biz legal name never gets checked ('PATRICK J. ALLEN — REGULATED BUSINESS
                       -- LICENSE'). Split the title on the em-dash and withhold if ANY segment is a
                       -- person AND that segment is not itself biz-safe. Each segment is the clean
                       -- name/category portion, so no category-word pollution: suffix-less BUSINESSES
                       -- ('MCDONALD''S') and biz-safe owners ('GREYSTAR ... FUND, LP') still show;
                       -- person-shaped business puns ('GOTTA B CREPES') over-mask (accepted safe
                       -- direction). Handles both composition orders.
                       -- ASYMMETRIC-SURNAME AFFIRMATIVE DETECTOR (2026-08-25, review): closes the
                       -- leak class person_shape/looks_personal structurally can't see -- a real
                       -- FIRST-MIDDLE-LAST name where MIDDLE is a full name not a bare initial
                       -- ('CAROL JEAN WHEELER'), and a FIRST-LAST name whose first token isn't in the
                       -- ~230-name Anglo-centric looks_personal dictionary ('PRIYA SINGH'). Neither
                       -- regex-shape nor dictionary-membership on the FIRST token can catch these
                       -- (person_shape's regexes require a single-letter middle; looks_personal's
                       -- list structurally under-covers non-Western given names -- widening it is a
                       -- fairness gap, not just coverage). Fix sidesteps the given-name dictionary
                       -- entirely: for an exactly-2 or exactly-3 token segment, if the LAST token is a
                       -- common US census surname (the 7,500-name freq>=0.002 list -- large, not
                       -- Anglo-skewed the way the ~230-name given-name list is) AND the FIRST token is
                       -- NOT itself a common surname, it reads as First(+Middle)+Last, not two
                       -- surnames stapled together. Verified empirically (0 misses on 5 real leak
                       -- names incl. non-Western; 0 new over-masks on the full 68-case adjudicated
                       -- set; 1 accepted residual FP in an extended battery -- 'NFA BURGER', a rare
                       -- acronym+occupational-surname collision, same accepted-safe-direction
                       -- posture as 'GOTTA B CREPES' above). Subquery-free (list_contains against
                       -- the same const array the census check uses) so it's legal inside this lambda.
                       surname_seg_person(title)
                       OR (title = entity_name AND NOT is_biz_safe(entity_name))
                       -- LEAK FIX (2026-08-16): property_assessment titles are OWNER-COMPOSED
                       -- ('PROPERTY ASSESSMENT — MORMAN, BO') so the person name is embedded
                       -- behind an institutional prefix and the whole-string shape checks miss
                       -- it. Gate on the OWNER (entity_name) biz-safeness, NOT the composed
                       -- title's — the prefix 'PROPERTY ASSESSMENT' contains the biz word
                       -- 'PROPERTY', so is_biz_safe(title) is spuriously TRUE. title embeds
                       -- entity_name (both from source_name), so withhold the title exactly
                       -- when the owner is withheld. Biz/institutional owners (CITY OF..., a
                       -- REIT, SUNDANCE INC) still SHOW; individuals withheld. coalesce->FALSE
                       -- so a NULL-owner property title over-masks (accepted safe direction;
                       -- the address field is intact).
                       OR (dataset_type = 'property_assessment'
                           AND NOT coalesce(is_biz_safe(entity_name), FALSE))
                       -- REVERTED 2026-09-10 to the broad rule (was narrowed 2026-08-25 to an
                       -- exact-sentinel check). The narrowing leaked person names into composed
                       -- license titles ('BUSINESS LICENSE — AMI NIANG') that the segment
                       -- detector structurally misses: measured on real data, 15+ real people
                       -- (many non-Western surnames outside the census list) showed while their
                       -- entity_name was withheld. No affirmative name-list detector closes that
                       -- gap by construction (two-builder review + the external reviewer). Title must follow the
                       -- entity_name masking decision, so gate on the owner exactly like
                       -- property_assessment above. The WELLS FARGO over-mask the narrowing tried
                       -- to fix belongs to the entity_name classifier (an affirmative-person-shape
                       -- gate, not this title clause) and is a separate two-builder change.
                       OR (dataset_type IN ('business_license','license')
                           AND NOT coalesce(is_biz_safe(entity_name), FALSE)), FALSE)
                 THEN title ELSE '{WITHHELD}' END AS title
          ) FROM {rec_src})"""
    else:
        base = rec_src
    return (f"CREATE OR REPLACE VIEW {view_name} AS "
            f"SELECT r.*, {cmsel}, {pmsel}, {gsel}, {pgsel} FROM {base} r {cm} {pm} {gm} {pgm} {where}")


import threading as _threading
_tlcon = _threading.local()


def _con():
    """PER-THREAD connection cache (2026-08-06). Building a fresh connection per
    request — macros, suppression read, and a view over 1161 FUSE-mounted parquet
    files — measured ~10s of FIXED overhead on every API call (a 1-record REC:
    lookup took 10.0s while the entity-index point read is 0.05s). Each FastAPI
    worker thread now keeps one connection, invalidated when the suppression file
    changes (the view bakes suppressions in, so that is the only staleness risk).
    DuckDB connections are not shareable across threads; thread-local keeps this
    safe with a bounded threadpool."""
    sup_key = os.path.getmtime(SUP) if os.path.exists(SUP) else None
    cached = getattr(_tlcon, "con", None)
    if cached is not None and getattr(_tlcon, "sup_key", "∅") == sup_key:
        try:
            cached.execute("SELECT 1")   # self-heal: a poisoned con is rebuilt
            return cached
        except Exception:
            pass
    con = _fresh_con()
    _tlcon.con, _tlcon.sup_key = con, sup_key
    return con


def _fresh_con():
    con = duckdb.connect()
    con.execute(_MACROS)
    graph_person_ddl, _ = graph_person_surface()
    con.execute(graph_person_ddl)
    _v2_setup_tables(con)   # census lookup tables for the SQL v2 macros (flag-on only)
    # DUCKDB-VERSION-SENSITIVE ORDER: this MACROS-then-tables order relies on the serve's duckdb
    # resolving macro table-refs lazily. duckdb 1.1.3 validates them at CREATE MACRO time, so
    # fname_authority_v2 fails there unless given_clean_v2/surnames_common_v2 exist FIRST. Any
    # off-serve consumer of _MACROS on an older duckdb must call _v2_setup_tables BEFORE _MACROS
    # (see ingest/modal_publish_candidates.py::_load_cls).
    # DuckDB memory guard — env-gated, so this is INERT on Modal (var unset) and the
    # served behaviour there is byte-identical. On a fixed-RAM host (Fly) an unbounded
    # scan consumes all RAM and the kernel OOM-kills the process; a memory_limit makes
    # DuckDB SPILL to temp_directory instead. Applied per connection.
    _ml = os.environ.get("PQ_DUCKDB_MEMORY_LIMIT")
    if _ml:
        con.execute(f"SET memory_limit='{_ml}'")
        con.execute(f"SET temp_directory='{os.environ.get('PQ_DUCKDB_TEMP', '/data/duckdb_tmp')}'")
        _th = os.environ.get("PQ_DUCKDB_THREADS")
        if _th:
            con.execute(f"SET threads={int(_th)}")
        # cache parquet footers/metadata so repeat reads skip a round-trip; the real
        # hot-data caching is the OS page cache, which is why memory_limit is kept LOW
        # (leave RAM free for it) on a fixed-RAM serving host. (env-gated -> inert on Modal)
        if os.environ.get("PQ_DUCKDB_OBJECT_CACHE") == "1":
            try:
                con.execute("SET enable_object_cache=true")
            except Exception:
                pass
    _has_cmap = os.path.exists(CMAP) or os.path.isdir(os.path.join(_PART, "canonical_map"))
    cm = (f"LEFT JOIN (SELECT record_id, canonical_entity_id, entity_link, entity_confidence FROM {_src('canonical_map', CMAP)}) m USING (record_id)"
          if _has_cmap else "")
    cmsel = ("m.canonical_entity_id, m.entity_confidence, m.entity_link"
             if _has_cmap else "NULL canonical_entity_id, NULL entity_confidence, NULL entity_link")
    _has_pmap = os.path.exists(PMAP) or os.path.isdir(os.path.join(_PART, "parcel_map"))
    pm = (f"LEFT JOIN (SELECT * EXCLUDE (dataset, key_type) FROM {_src('parcel_map', PMAP)}) p USING (record_id)"
          if _has_pmap else "")
    pmsel = ("p.parcel_id, p.parcel_id_kind, p.parcel_state, p.parcel_county, "
             "p.match_method spine_match, p.match_confidence spine_confidence, p.parcel_candidates"
             if _has_pmap else
             "NULL parcel_id, NULL parcel_id_kind, NULL parcel_state, NULL parcel_county, "
             "NULL spine_match, NULL spine_confidence, NULL parcel_candidates")
    # SUPPRESSION FILTER (removal requests): applied inside the one view every
    # query path uses, so a suppressed item never returns via REST/MCP/demo.
    sup = _suppressions()
    conds = []
    if sup["datasets"]:
        conds.append(f"r.dataset NOT IN ({_sql_lit(sup['datasets'])})")
    if sup["records"]:
        conds.append(f"r.record_id NOT IN ({_sql_lit(sup['records'])})")
    if sup["parcels"]:
        conds.append(f"(p.parcel_id IS NULL OR p.parcel_id NOT IN ({_sql_lit(sup['parcels'])}))"
                     if _has_pmap else "1=1")
        conds.append(f"(r.parcel IS NULL OR r.parcel NOT IN ({_sql_lit(sup['parcels'])}))")
    if sup["addr_base"]:
        conds.append(f"(r.address_base IS NULL OR r.address_base NOT IN ({_sql_lit(sup['addr_base'])}))")
    where = ("WHERE " + " AND ".join(conds)) if conds else ""
    # NATURAL-PERSON WITHHOLDING: names without a business token are treated as
    # individuals (ambiguous -> withheld) and masked in every output field —
    # entity_name, entity_key (kills name search), title, and EVERY name-carrying
    # attribute key. Business entities pass in full.
    #
    # ATTR_NAME_KEYS is default-DENY: any attribute key that can name a natural
    # person is is_biz-gated. A fixed short allowlist previously let contributor/
    # candidate/first/last-name fields through the mask (2026-08-02 audit), so the
    # rule is now "mask every person-shaped key", and whole datasets that ARE
    # person records are gated in the register (PERSON_LEVEL) rather than masked.
    if WITHHOLD:
        # NOTE: `attributes` is masked at OUTPUT time (_mask_attributes below), not in
        # this view: it is never used in a WHERE clause, and json-patching ~60 keys
        # across 49M scanned rows tripled query latency (25s -> 79s measured).
        base = f"""(SELECT * REPLACE (
            CASE WHEN entity_name IS NULL OR is_biz_safe(entity_name) THEN entity_name
                 ELSE '{WITHHELD}' END AS entity_name,
            CASE WHEN entity_name IS NULL OR is_biz_safe(entity_name) THEN entity_key
                 ELSE NULL END AS entity_key,
            CASE WHEN entity_name IS NULL OR is_biz_safe(entity_name) THEN title
                 ELSE '{WITHHELD}' END AS title,  -- whole-title mask: some sources put the name FIRST (DE trade names)
          ) FROM {_records_src()})"""
    else:
        base = f"{_records_src()}"
    _has_geo = os.path.exists(GEO) or os.path.isdir(os.path.join(_PART, "geo_county"))
    _has_geop = os.path.exists(GEOP) or os.path.isdir(os.path.join(_PART, "geo_place"))
    con.execute(_view_sql("records", _records_src(), _src('canonical_map', CMAP),
                          _src('parcel_map', PMAP), _has_cmap, _has_pmap,
                          _src('geo_county', GEO), _has_geo,
                          _src('geo_place', GEOP), _has_geop))
    return con

_ATTR_KEYSET = frozenset(ATTR_NAME_KEYS)
# attribute keys that hold a CONTROLLED CODE VOCABULARY (never a natural person), exempt
# from the value-shape person mask. Fixes P16: EPA ECHO 'programs' like "ACTIVE,RCRA"
# tripped last_comma_first (read as "Lastname, Firstname") and was withheld as an
# individual. Person-safe: these keys never carry a name, so exempting the KEY (not the
# person heuristic) can't leak a person and does not weaken detection anywhere else.
_CODE_LIST_KEYS = frozenset({"programs"})


def _mask_attributes(blob):
    """Withhold natural-person names inside the attributes JSON (output-time).
    Business values pass. Two rules:
      (a) a KNOWN name-bearing key (ATTR_NAME_KEYS) with a non-business value is masked;
      (b) LEAK BACKSTOP (2026-08-13): ANY value that is person-shaped is masked
          regardless of key, recursively into nested dicts/lists. Fixes a served
          PII leak where a raw individual name in an UNLISTED nested key (a
          raw-passthrough 'source_name') survived the exact-keyset match while the
          entity/title was withheld. Person-exclusion is absolute -> err to masking
          (over-masking a person-shaped brand value is the accepted safe direction)."""
    if not WITHHOLD or not blob or not isinstance(blob, str) or "{" not in blob:
        return blob
    try:
        d = json.loads(blob)
    except Exception:
        return blob
    if not isinstance(d, dict):
        return blob
    touched = [False]

    def scrub(v):   # (b) person-shape backstop, recursive
        if isinstance(v, str):
            # SHAPE BACKSTOP (2026-08-18 leak): _looks_personal is dictionary-anchored, so
            # uppercase person names with an off-list first name ('SUSIE M. THOMAS',
            # 'MAURICE C. HOLLINGER', 'WENDY A PLACEK') survived inside attribute values —
            # e.g. chi_bizlic 'dba' = sole-proprietor names served in plain view. Add the
            # dictionary-FREE shape test (_person_shape: FIRST M[.] LAST / LAST FIRST M),
            # still exempting genuine businesses (_is_biz_py). This is ADDITIVE (is_biz_py is
            # always False when _looks_personal is True, so the old branch is unchanged) and
            # touches ATTRIBUTE values only — entity_name/title masking (is_biz_safe) is not
            # affected. Over-masking a person-shaped business pun ('HERB N KITHCEN') is the
            # accepted safe direction; person-exclusion is absolute.
            # CASE-NORMALIZE for the shape test: _NAME_SHAPE is uppercase-only, but some feeds
            # (e.g. nyc_bizlic 'dba') arrive original-case ('Joel D Mejia'), so shape-match on the
            # upcased copy. _is_biz_py upcases internally already. Contained to this call site.
            # AFFIRMATIVE-SURNAME BACKSTOP (2026-08-25, review): _looks_personal/_person_shape
            # share the title-field gap (full-middle-name / non-dictionary-first-name), verified
            # to leak here too before this line — see _affirmative_surname_v2's docstring.
            if v and (_looks_personal(v) or _person_shape(v) or _person_shape(v.upper())
                      or _is_comma_person(v) or _affirmative_surname_v2(v)) and not _is_biz_py(v):
                touched[0] = True
                return WITHHELD
            return v
        if isinstance(v, dict):
            return {kk: scrub(vv) for kk, vv in v.items()}
        if isinstance(v, list):
            return [scrub(x) for x in v]
        return v

    out = {}
    for k, v in d.items():
        if k.lower() in _CODE_LIST_KEYS:
            out[k] = v                 # controlled code vocabulary (e.g. EPA programs) — never a person
        elif isinstance(v, str) and v and k.lower() in _ATTR_KEYSET and not _is_biz_py(v):
            out[k] = WITHHELD          # (a) name-bearing key, non-business value
            touched[0] = True
        else:
            out[k] = scrub(v)          # (b) person-shape anywhere, incl nested
    return json.dumps(out) if touched[0] else blob


class QueryTimeout(Exception):
    """A query exceeded QUERY_TIMEOUT_S and was interrupted."""


# Broad ILIKE scans over 49M rows have no natural bound (25-113s measured), which
# is both a cost and a soft-DoS vector. DuckDB has no statement_timeout, so the
# query runs on a worker thread and is interrupted if it overruns.
# 45s: measured p50 for a narrow search is ~20s (full ILIKE scan over 49M rows),
# and the observed tail reached 113s. 45s leaves normal queries headroom while
# bounding the tail. The real fix is indexing, not a bigger timeout.
QUERY_TIMEOUT_S = float(os.environ.get("PQ_QUERY_TIMEOUT_S", "45"))


def _rows_raw(con, sql, params=None):
    cur = con.execute(sql, params or [])
    cols = [d[0] for d in cur.description]
    out = [dict(zip(cols, r)) for r in cur.fetchall()]
    if WITHHOLD and "attributes" in cols:
        for r in out:
            r["attributes"] = _mask_attributes(r.get("attributes"))
    return out


def _rows(con, sql, params=None, seconds=None):
    """EVERY store query runs under a hard wall-clock cap (default QUERY_TIMEOUT_S).
    THE CASCADE FIX (2026-08-12): the join-heavy paths (/entity, /parcel, /address,
    /entity/owns) were UNBOUNDED, so one slow query — a cold 3GB parcel_index read
    (~67-100s) or a broad ILIKE over 224M rows (>2min) — hung past Modal's request
    timeout, Modal killed the whole container ("failed to respond to cancellation"),
    in-flight requests died, retrying clients hit cold containers, and the whole API
    cascaded to timeouts. Bounding every query means a slow one now raises
    QueryTimeout -> a clean 500 (which endpoints already catch), and the container is
    never reaped. On overrun the running statement is interrupted; the _con() self-heal
    rebuilds a poisoned connection on the next request. Same proven pattern search()
    has used in prod. Pass a larger `seconds` for a legitimately heavy aggregate."""
    from concurrent.futures import ThreadPoolExecutor, TimeoutError as _FTimeout
    limit = seconds or QUERY_TIMEOUT_S
    with ThreadPoolExecutor(max_workers=1) as ex:
        fut = ex.submit(_rows_raw, con, sql, params)
        try:
            return fut.result(timeout=limit)
        except _FTimeout:
            try:
                con.interrupt()      # cancel the running statement (cross-thread ok)
            except Exception:
                pass
            raise QueryTimeout(f"query exceeded {limit:.0f}s") from None


def _rows_timed(con, sql, params=None, seconds=None):
    """Back-compat alias — _rows is now always time-bounded; existing callers that
    pass an explicit `seconds` (search) still work unchanged."""
    return _rows(con, sql, params, seconds)


def _run_timed(con, fn, seconds=None):
    """Run a callable (multi-step DDL/build work, not a single fetch) under the SAME wall-clock
    cap as _rows. review LEAK B (2026-08-17): _fetch_by_ids builds its temp tables with raw
    con.execute() — UNCAPPED — so a slow cold-partition build ran ~110s past every guard and the
    request still exited with a confident empty []. Rule: every non-authoritative fetch exit must
    RAISE (QueryTimeout) or return None, never []. This caps the build: on overrun, interrupt the
    connection and raise QueryTimeout -> the serve returns a retriable 503 (BUSY), not a false 0."""
    from concurrent.futures import ThreadPoolExecutor, TimeoutError as _FTimeout
    limit = seconds or QUERY_TIMEOUT_S
    with ThreadPoolExecutor(max_workers=1) as ex:
        fut = ex.submit(fn)
        try:
            return fut.result(timeout=limit)
        except _FTimeout:
            try:
                con.interrupt()
            except Exception:
                pass
            raise QueryTimeout(f"fetch build exceeded {limit:.0f}s") from None

SELECT = """record_id, dataset, dataset_type, jurisdiction, key_type, title,
  CAST(event_date AS VARCHAR) event_date, address, parcel, parcel_id, parcel_id_kind,
  spine_match, spine_confidence, lat, lon, entity_name,
  status, amount, attributes, source_dataset, source_url, source_license,
  provenance, confidence, canonical_entity_id, entity_link, entity_confidence,
  county_fips, county_state, place_geoid, place_name, place_state"""

def _fresh_rows():
    if not os.path.exists(FRESH):
        return []
    try:
        return _rows(_con(), f"SELECT * FROM read_parquet('{FRESH}')")
    except Exception:
        return []

def freshness():
    """Per-source refresh currency (from the pq-refresh scheduler). Honest: this
    is when WE last refreshed, never a claim about the publisher's own lag."""
    import json as _j
    rows = _fresh_rows()
    if not rows:
        return {"note": "no freshness snapshot yet", "sources": [], "alerts": []}
    gen = rows[0].get("generated_at")
    alerts = []
    if rows[0].get("alerts_json"):
        try:
            alerts = _j.loads(rows[0]["alerts_json"])
        except Exception:
            pass
    # DATA-QUALITY alerts (2026-08-16): the batch monitor only tracked refresh
    # recency/status, so it reported alerts:[] ("all clear") while sources carried absurd
    # FUTURE event_dates. The SERVED-RECORD side is now fixed at the ROOT: the read-time
    # _RECAST nulls any event_date > 40y out (P17), so no served record shows a sentinel
    # and there is nothing to flag there. What the recast can NOT reach is the refresh
    # SCHEDULER's tracked max_event_date (soc_de_biz 2092-07-11 lives in the staged
    # snapshot metadata), so we still surface THAT from the already-loaded rows below —
    # a truthful upstream-source signal. (_dq_alerts.parquet precompute retired here; the
    # recast supersedes it.)
    try:
        import datetime as _dt
        horizon = (_dt.date.today().replace(year=_dt.date.today().year + 40)).isoformat()  # ~2066
        today = _dt.date.today().isoformat()
        for r in rows:
            med = r.get("max_event_date")
            if med and str(med)[:10] > horizon:
                alerts.append({"key": r.get("key"), "kind": "future_date_anomaly", "at": today,
                               "detail": f"tracked source max_event_date {str(med)[:10]} is implausibly "
                                         f"far in the future (likely a source sentinel, not a real date)"})
    except Exception:
        pass
    # A4/Q3 (2026-08-17): if THIS instance serves a DEGRADED FTS index (a shard the sync
    # delivered failed to attach), the monitor must SAY SO (P19 honesty) — the container
    # serves PARTIAL search results and that must never be silent. (Total build failure
    # never reaches here: it leaves sync_done False -> the surface cold-503s instead.)
    try:
        if fts_state() == "degraded":
            import datetime as _dt2
            alerts.append({"key": "search_index", "kind": "index_degraded",
                           "at": _dt2.date.today().isoformat(),
                           "detail": f"this instance attached {_FTS_STATE['attached']}/"
                                     f"{_FTS_STATE['expected']} search shards; records from the "
                                     f"missing shard(s) are absent until it recovers "
                                     f"(failures: {_FTS_STATE['failures'][:4]})"})
        # records_ready CANARY EXHAUSTED (review criterion 3): a container that never earned
        # 'complete' 503s all empty results while still serving non-empties — half-healthy and
        # long-lived. Surface it platform-visibly (P19-style), not just in the boot log.
        if _FTS_STATE.get("canary_exhausted"):
            import datetime as _dt3
            alerts.append({"key": "search_index", "kind": "records_ready_failed",
                           "at": _dt3.date.today().isoformat(),
                           "detail": f"this instance never earned 'complete': the fetch-path "
                                     f"canary {_FTS_STATE.get('canary_note','')}; empty results "
                                     f"are 503'd (records_warming) until a real query warms the "
                                     f"path or the container is rotated"})
    except Exception:
        pass
    for r in rows:
        r.pop("alerts_json", None); r.pop("generated_at", None)
    return {"generated_at": gen,
            "note": "last_refreshed = when this platform last pulled the source; "
                    "source publishing lag is upstream of us and not claimed",
            "alerts": alerts, "sources": sorted(rows, key=lambda r: r.get("key") or "")}

_DATASETS_CACHE = {"at": 0.0, "rows": None}
_JGEO_CACHE = {"map": None}


def _jgeo():
    """Canonical geography L1: jurisdiction -> {state, state_fips, geo_scope}. A tiny
    (~143-row) crosswalk built by ingest/jurisdiction_geo.py that resolves even the
    bare-domain jurisdictions (honolulu.gov -> HI). Cached in-process; absent = inert."""
    if _JGEO_CACHE["map"] is None:
        m = {}
        if os.path.exists(JGEO):
            try:
                for r in _rows(_con(), f"SELECT jurisdiction, state_abbr, state_fips, scope FROM read_parquet('{JGEO}')"):
                    m[r["jurisdiction"]] = {"state": r["state_abbr"], "state_fips": r["state_fips"],
                                            "geo_scope": r["scope"]}
            except Exception:
                pass
        _JGEO_CACHE["map"] = m
    return _JGEO_CACHE["map"]


def datasets():
    """Aggregates over the whole partitioned store. At 200M records this costs ~34s,
    and it is often the FIRST call a new user makes, so the result is memoised per
    container. The served surface only changes on a data publish + deploy, which
    rotates containers anyway, so a long TTL is safe."""
    import time as _t
    if _DATASETS_CACHE["rows"] is not None and (_t.time() - _DATASETS_CACHE["at"]) < 3600:
        return _DATASETS_CACHE["rows"]
    con = _con()
    # PRECOMPUTED CATALOG (2026-08-16): the live GROUP BY over 325M records exceeds its
    # 180s timeout, so list_datasets timed out. ingest/modal_datasets_catalog.py
    # precomputes the SAME aggregate into a tiny _datasets_catalog.parquet; read it
    # (instant). Fall back to the live aggregate if the catalog is absent (older deploy /
    # not yet built) so behaviour never regresses.
    rows = None
    if os.path.exists(CATALOG):
        try:
            rows = _rows(con, f"SELECT * FROM read_parquet('{CATALOG}') ORDER BY records DESC", seconds=30)
        except Exception:
            rows = None
    if not rows:
        rows = _rows(con, """
          SELECT dataset, dataset_type, jurisdiction, key_type, count(*) records,
                 CAST(min(event_date) AS VARCHAR) earliest, CAST(max(event_date) AS VARCHAR) latest,
                 any_value(source_license) source_license, any_value(source_url) source_url
          FROM records GROUP BY 1,2,3,4 ORDER BY records DESC""", seconds=180)
    fmap = {}
    for f in _fresh_rows():
        for ds in (f.get("datasets") or "").split(","):
            if ds:
                fmap[ds] = {"last_refreshed_at": f.get("last_ok_at"),
                            "refresh_cadence_days": f.get("cadence_days"),
                            "refresh_status": f.get("status")}
    jg = _jgeo()
    for r in rows:
        r.update(fmap.get(r["dataset"], {}))
        g = jg.get(r["jurisdiction"])
        if g:
            r.update(g)   # canonical state/state_fips/geo_scope (additive)
    import time as _t2
    _DATASETS_CACHE["rows"] = rows
    _DATASETS_CACHE["at"] = _t2.time()
    return rows

def _fts_ids(term, k, _canary=False):
    """Candidate (record_id, mrank) pairs from the FTS index, best-match first, where
    mrank = how many DISTINCT query tokens the record matched (token-overlap). The index
    holds only ALREADY-MASKED text, so a withheld individual's name is not findable
    through it (no search oracle). Returns None when the index is unavailable.
    (R1 fix 2026-08-16: returns mrank alongside the id so the fetch can order by relevance
    primary / recency secondary instead of recency-only.)"""
    # A1 (2026-08-17): a cold container that hasn't finished the R2 sync must NOT answer
    # from an unloaded/partial index with an empty 200 — that is indistinguishable from
    # 'no results' to an agent. Raise IndexNotReady -> the serve renders a retriable 503.
    # NOTE: raised BEFORE _fts_con() so a premature query never lazy-builds a PARTIAL
    # connection and caches it (the FAC-shard race). warm_fts() from _bg_boot is the only
    # builder once the sync is done.
    # _canary is INTERNAL ONLY (warm_fts) — it bypasses the A1 readiness gate so the canary can
    # probe the fetch path BEFORE records_ready flips. It is a Python kwarg, unreachable from any
    # request parameter (search()/for_entity() never pass it), so no caller can skip the gate.
    if not _canary and not fts_ready():
        raise IndexNotReady("FTS index still loading on this container")
    if not os.path.exists(SEARCH_DB):
        return None
    try:
        fcon = _fts_con()
        # Query the inverted index DIRECTLY instead of match_bm25(): BM25 scores
        # every document in the corpus (2.6-6.5s measured), while a term lookup
        # against the dictionary is an index probe (0.26-0.36s measured). Ranking
        # is "how many of the query's tokens does this record contain", which for
        # name lookup is what users actually want.
        toks = [t for t in "".join(c if c.isalnum() else " " for c in term.lower()).split() if t]
        if not toks:
            return None
        # the index dictionary stores PORTER-STEMMED terms ("services" -> "servic",
        # "wells" -> "well"), so the query tokens must be stemmed identically or
        # they silently miss.
        vals = ",".join(["(?)"] * len(toks))
        shards = _FTS_CON.get("shards") or []
        if not shards:
            # ORIGINAL single-index path — unchanged when no shard is attached.
            rows = fcon.execute(f"""
                WITH qt AS (SELECT DISTINCT stem(t, 'porter') term FROM (VALUES {vals}) v(t))
                SELECT d.name, count(DISTINCT t.termid) mrank
                FROM fts_main_docs.terms t
                JOIN fts_main_docs.dict di ON di.termid = t.termid
                JOIN qt ON qt.term = di.term
                JOIN fts_main_docs.docs d ON d.docid = t.docid
                GROUP BY d.name
                ORDER BY mrank DESC, d.name ASC
                LIMIT {int(k)}""", toks).fetchall()   # A2: d.name tiebreak -> deterministic SET
            return [(r[0], r[1]) for r in rows]   # (record_id, mrank=token-overlap)
        # Multi-index: union the main index with each attached shard, then re-aggregate
        # the per-record token-match count across indexes. New records live ONLY in a
        # shard and existing records ONLY in main (disjoint), so the sum is exact.
        # Each index contributes its OWN top-k, so the main index's top-k is byte-for-
        # byte what the no-shard path returns (same query, same LIMIT on main alone) —
        # a shard can only ADD candidates, never displace a main hit. This makes the
        # candidate set a strict superset of the pre-shard set (no recall regression).
        def branch(prefix):
            return (f"(SELECT d.name AS name, count(DISTINCT t.termid) AS nmatch "
                    f"FROM {prefix}fts_main_docs.terms t "
                    f"JOIN {prefix}fts_main_docs.dict di ON di.termid = t.termid "
                    f"JOIN qt ON qt.term = di.term "
                    f"JOIN {prefix}fts_main_docs.docs d ON d.docid = t.docid "
                    f"GROUP BY d.name ORDER BY nmatch DESC, name ASC LIMIT {int(k)})")  # A2 tiebreak
        branches = " UNION ALL ".join(branch(p) for p in [""] + [f"{s}." for s in shards])
        rows = fcon.execute(f"""
            WITH qt AS (SELECT DISTINCT stem(t, 'porter') term FROM (VALUES {vals}) v(t)),
                 u AS ({branches})
            SELECT name, max(nmatch) mrank FROM u GROUP BY name
            ORDER BY mrank DESC, name ASC LIMIT {int(k) * (1 + len(shards))}""", toks).fetchall()
        return [(r[0], r[1]) for r in rows]   # (record_id, mrank=token-overlap); A2: name tiebreak
    except Exception as ex:
        print(f"FTS unavailable, falling back to scan: {str(ex)[:120]}", flush=True)
        return None


_FTS_CON = {}

# ---- A1/A4 reliability floor (2026-08-17) --------------------------------------
# A4 state model: the serve must KNOW whether it can answer an FTS query, so it can
# 503 (retriable) instead of a confident 200-empty from an unloaded index (P24's
# disease). _FTS_STATE is populated by warm_fts() (called from _bg_boot AFTER the R2
# sync) and read by fts_ready() (the A1 gate) + fts_state() (renders to D7 later).
class IndexNotReady(Exception):
    """FTS index not yet loaded on this container — the caller should 503 (retriable),
    NOT return an empty 200 (which an agent cannot distinguish from 'no results')."""

# Default ON. PQ_STRICT_READY=0 reverts to answer-anyway behavior WITHOUT a redeploy —
# the instant rollback floor for this read-path change.
_STRICT_READY = os.environ.get("PQ_STRICT_READY", "1") == "1"
# records_ready (2026-08-17, review): 'complete' must be EARNED by the full fetch path
# returning DATA, not merely by FTS shards attaching. A fresh container can have fts attached
# ('complete' by the old definition) while its records-fetch returns [] fast (lazy attach / view
# init / cold partitions — per-query indistinguishable from an authoritative empty). warm_fts runs
# a canary (real query end-to-end) and only sets records_ready when it returns rows; until then the
# state is 'records_warming' and _degraded_empty 503s empties. canary_exhausted surfaces to
# freshness() when the canary never passes (a half-healthy container 503ing empties indefinitely).
_FTS_STATE = {"sync_done": False, "expected": 0, "attached": 0, "failures": [],
              "records_ready": False, "canary_exhausted": False, "canary_note": ""}


def fts_ready():
    """A1 gate: True once the R2 sync completed and _fts_con was built (with whatever
    shards were present). When STRICT_READY is off, always True (revert)."""
    if not _STRICT_READY:
        return True
    return _FTS_STATE["sync_done"]


# ENTITY INDEX FRESHNESS (2026-09-08). entity_index.parquet is a DERIVED cache of
# served_p/canonical_map, and /entity resolves record membership through it. When it
# lags the map, membership is silently wrong: the 2026-08-16 index left /entity
# missing records for 58% of indexable entities and returning stale ones for a few.
# The sync path compares the index manifest's canonical_map fingerprint
# to the live map and sets this state; the /entity route 503s on a proven-stale index
# ONLY when PQ_STRICT_ENTITY_FRESH=1, so this is inert until an operator enables it.
#   fresh True  -> index matches the live canonical_map
#   fresh False -> proven stale (rebuild needed)
#   fresh None  -> unchecked (no manifest yet, or the check failed): never gates
_EIX_STATE = {"fresh": None, "detail": "unchecked", "checked_utc": None}


def entity_index_state():
    """The per-container entity_index freshness, set by the sync path. A copy, so a
    caller cannot mutate the module state."""
    return dict(_EIX_STATE)


def set_entity_index_state(fresh, detail=""):
    import time as _t
    _EIX_STATE["fresh"] = fresh
    _EIX_STATE["detail"] = detail
    _EIX_STATE["checked_utc"] = _t.strftime("%Y-%m-%dT%H:%M:%SZ", _t.gmtime())


def fts_state():
    """A4: the per-container FTS state for D7 (_meta) / diagnostics. State ladder:
      cold            - R2 sync/FTS build not finished (fts_ready() False -> A1 503).
      degraded        - a shard the sync delivered failed to ATTACH (served but incomplete).
      records_warming - FTS ready + shards attached, but the canary hasn't proven the full fetch
                        path returns data yet. Non-empty results serve; EMPTY results 503
                        (records-cold empties are untrustworthy until the path is earned).
      complete        - the canary returned real rows end-to-end: 'complete' is EARNED."""
    if not _FTS_STATE["sync_done"]:
        return "cold"
    if _FTS_STATE["attached"] < _FTS_STATE["expected"]:
        return "degraded"
    if not _FTS_STATE["records_ready"]:
        return "records_warming"
    return "complete"


def _degraded_empty(rows):
    """#1 never-silent extension (2026-08-17): A1 gates the UNLOADED index (fts_ready), but an
    empty result can also come from a cold/degraded container PAST that gate — the query ran,
    a shard hadn't attached or a partition wasn't warm yet, and it returned []. That empty is
    indistinguishable from genuine 'no data' to an agent (the greystar for_entity cold-empty,
    double-witnessed 2026-08-17). Rule: if the result is empty AND the index is not 'complete'
    (cold or degraded), raise IndexNotReady -> retriable 503. A WARM ('complete') container's
    empty is authoritative and passes through untouched (genuine no-match -> 200 + note).
    Env-revert: PQ_STRICT_READY=0. Returns rows unchanged when it does not raise."""
    if _STRICT_READY and not rows and fts_state() != "complete":
        raise IndexNotReady("result empty on a cold/degraded index; retry when warm")
    return rows


def warm_fts():
    """Called by _bg_boot AFTER _sync_from_r2. Force-builds the FTS connection so shards
    attach ONCE with the full synced set (avoids the lazy-attach race where a cold query
    built _fts_con with partial shards and cached it), records the attach counts, then
    marks sync_done so fts_ready() flips True. Idempotent."""
    built = False
    try:
        _fts_con()                       # builds + records expected/attached/failures
        built = _FTS_CON.get("c") is not None
    except Exception as ex:
        print(f"warm_fts build error: {str(ex)[:120]}", flush=True)
    # Q3 (review's review): flip sync_done ONLY if the connection actually BUILT. A
    # THROWN build must NOT set ready — that would serve the next query from a partial/
    # absent index behind a green flag (silent-partial, the exact P24 disease). Total
    # failure -> cold-503 persists (LOUD). A partial ATTACH (built, attached<expected)
    # DOES serve (one bad shard shouldn't 503 all of search) but is 'degraded' -> made
    # VISIBLE via fts_state(): the X-Index-State header + a freshness alert. Never silent.
    if built:
        _FTS_STATE["sync_done"] = True     # FTS/A1 ready — but 'complete' not yet EARNED
        if _STRICT_READY:
            _run_canary()                  # gate records_ready on a real end-to-end query
        else:
            _FTS_STATE["records_ready"] = True   # revert: don't gate when strict is off
    print(f"FTS warm: built={built} state={fts_state()} attached={_FTS_STATE['attached']}/"
          f"{_FTS_STATE['expected']} records_ready={_FTS_STATE['records_ready']} "
          f"failures={_FTS_STATE['failures'][:4]}", flush=True)
    return dict(_FTS_STATE)


def _run_canary():
    """review (2026-08-17): 'complete' must be EARNED — prove the FULL fetch path returns DATA
    end-to-end before flipping records_ready. Runs PLURAL, configurable terms (env PQ_CANARY_TERMS,
    default 'greystar,chicago' — deliberately different shards) through _fts_ids -> _fetch_by_ids
    with a bounded retry budget (PQ_CANARY_BUDGET_S, default 120s). records_ready flips True on the
    FIRST term that returns ROWS (OR, not AND — one healthy path proves the fetch machinery; each
    probe also WARMS the partitions it reads). On budget exhaustion records_ready stays False
    (state=records_warming: empties 503, non-empties still serve) and canary_exhausted is set so
    freshness() surfaces a platform-visible alert — a half-healthy, long-lived container is not
    allowed to hide behind a green header."""
    import time as _t
    terms = [t.strip() for t in os.environ.get("PQ_CANARY_TERMS", "greystar,chicago").split(",") if t.strip()]
    budget = float(os.environ.get("PQ_CANARY_BUDGET_S", "180"))
    # FLAGSHIP SHAPE (2026-08-17): earn 'complete' with the k the FAILING query uses,
    # not a light probe. for_entity runs k=300 (dozens of partitions); a k=10 canary certified only
    # a handful, then the heavy query walked into the unwarmed rest and returned []. Probe at k=300
    # (== for_entity's fetch shape) so a pass IMPLIES every lighter shape. Costs a few more seconds
    # of records_warming per cold start — the honest price of the guarantee. Budget bumped to 180s
    # since the heavy fetch is the slow cold read. PQ_CANARY_K overridable.
    ck = int(os.environ.get("PQ_CANARY_K", "300"))
    if not terms:
        _FTS_STATE["records_ready"] = True     # no canary configured -> do not gate
        return
    deadline = _t.time() + budget
    attempts = 0
    while _t.time() < deadline:
        attempts += 1
        for term in terms:
            try:
                cids = _fts_ids(term, ck, _canary=True)
                if cids:
                    con = _con()
                    cr = _fetch_by_ids(con, [r[0] for r in cids], ck,
                                       ranks={r[0]: r[1] for r in cids})
                    if cr:      # real rows end-to-end (not None, not []) -> the fetch path works
                        _FTS_STATE["records_ready"] = True
                        _FTS_STATE["canary_note"] = f"'{term}' passed (attempt {attempts})"
                        print(f"CANARY passed: {_FTS_STATE['canary_note']} -> records_ready=True", flush=True)
                        return
            except Exception as ex:
                # NOTE (non-blocking): this also catches QueryTimeout — a cold 45s
                # timeout per attempt could eat the 120s budget in ~2-3 tries and exhaust
                # spuriously. k=10 makes that unlikely and exhaustion is loud+alerted+recoverable;
                # if records_ready_failed alerts ever show timeout-shaped notes, tune
                # PQ_CANARY_BUDGET_S up or give the canary its own shorter query cap.
                print(f"canary '{term}' error: {str(ex)[:80]}", flush=True)
        _t.sleep(3)
    _FTS_STATE["canary_exhausted"] = True
    _FTS_STATE["canary_note"] = f"exhausted {budget:.0f}s / {attempts} attempts (terms={terms})"
    print(f"CANARY EXHAUSTED: {_FTS_STATE['canary_note']} — records_ready=False; empties 503 "
          f"(records_warming), non-empties still serve; freshness() alerts", flush=True)


def _fts_con():
    """One long-lived read-only connection per process; the index stays warm.

    Incremental shards: any *.duckdb under search/shards/ (built locally over new
    records, no full rebuild) is ATTACHed read-only and its fts_main_docs index is
    unioned into the term probe. With zero shards present the query below is byte-
    for-byte the original single-index path, so this is inert until a shard ships."""
    c = _FTS_CON.get("c")
    if c is None:
        c = duckdb.connect(SEARCH_DB, read_only=True)
        c.execute("PRAGMA threads=4")
        try:
            c.execute("INSTALL fts; LOAD fts;")
        except Exception:
            c.execute("LOAD fts;")
        shards = []
        sdir = os.path.join(os.path.dirname(SEARCH_DB), "shards")
        failures = []
        found = 0
        if os.path.isdir(sdir):
            import glob as _g
            files = sorted(_g.glob(os.path.join(sdir, "*.duckdb")))
            found = len(files)
            for i, f in enumerate(files):
                alias = f"shard{i}"
                try:
                    c.execute(f"ATTACH '{f}' AS {alias} (READ_ONLY)")
                    shards.append(alias)
                    print(f"FTS shard attached: {os.path.basename(f)} AS {alias}", flush=True)
                except Exception as ex:
                    failures.append(os.path.basename(f))
                    print(f"FTS shard attach failed {os.path.basename(f)}: {str(ex)[:80]}", flush=True)
        _FTS_CON["c"] = c
        _FTS_CON["shards"] = shards
        # A4: record attach outcome (expected = files present after sync; attached = ok)
        _FTS_STATE["expected"] = found
        _FTS_STATE["attached"] = len(shards)
        _FTS_STATE["failures"] = failures
    return c


def _partition_dirs(ids, kind, datasets=None):
    """Partition globs for the datasets these ids live in. If the caller KNOWS the
    datasets (entity_index / NUE carry them), use them directly — prefix inference
    from the record_id fails when the id prefix differs from the dataset name
    (e.g. nyc_building_permits ids are 'permit:NYC:...'), which silently dropped
    those rows (caught by the 2026-08-07 entity-path parity harness)."""
    import glob as _g
    dss = set(datasets or [])
    if not dss:
        for rid in ids:
            ds = rid.rsplit(":", 1)[0] if ":" in rid else rid
            while ds and not os.path.isdir(os.path.join(_PART, kind, "dataset=" + ds.replace(":", "%3A"))):
                if ":" not in ds:
                    ds = ""
                    break
                ds = ds.rsplit(":", 1)[0]
            if ds:
                dss.add(ds)
    dirs = [os.path.join(_PART, kind, "dataset=" + d.replace(":", "%3A"), "*.parquet")
            for d in sorted(dss)]
    return [d for d in dirs if _g.glob(d)]


def _fetch_by_ids(con, ids, limit, datasets=None, ranks=None, dtype=None):
    """Full rows for specific record_ids, read ONLY from the partitions those ids
    belong to, through the same masked+suppressed view definition as /search.
    datasets: explicit dataset list when the caller knows it (entity_index/NUE),
    avoiding record_id-prefix inference that fails on prefix!=dataset datasets.
    ranks: optional {record_id: mrank} from _fts_ids — when present, results are
    ordered by relevance (token-overlap) PRIMARY, recency SECONDARY (R1 fix).
    dtype: optional dataset_type — filtered in SQL so the LIMIT applies to MATCHING
    rows. Term+type regression fix (2026-08-17): the old Python POST-filter over a
    top-`limit` rank/recency window annihilated everything when the type's rows ranked
    below the window (195 sec_filing rows existed but sat past the top-300 for
    q=Greystar&dataset_type=sec_filing&limit=25). SQL-side filtering is immune to window
    depth AND keeps the rank order, so relevance survives within the type."""
    # No partition cap: capping cost recall (results vanished when good matches
    # lived in the 9th+ dataset). The candidate list is already small, so the
    # bounded cost is "one file read per distinct dataset among ~40 ids".
    rdirs = _partition_dirs(ids, "records", datasets)
    if not rdirs:
        return None
    cdirs = _partition_dirs(ids, "canonical_map", datasets)
    pdirs = _partition_dirs(ids, "parcel_map", datasets)
    gdirs = _partition_dirs(ids, "geo_county", datasets)
    gpdirs = _partition_dirs(ids, "geo_place", datasets)
    ph = ",".join("?" * len(ids))
    # materialise ONLY the hit rows before masking: the ids came from the masked
    # FTS index, so selection never saw an unmasked name, and the expensive
    # per-row masking then runs over ~100 rows instead of the whole partition.
    # FAST-then-ROBUST: try a plain hive glob first (no union_by_name footer scan,
    # keeps the hot path sub-second); only if a DRIFTED partition throws a schema
    # mismatch do we retry that read with union_by_name. * REPLACE always recasts
    # the drift-prone columns to CANON so types stay stable either way.
    def _build(ubn):
        u = ", union_by_name=1" if ubn else ""
        def gs(dirs):
            return "read_parquet([" + ",".join(f"'{d}'" for d in dirs) + f"], hive_partitioning=1{u})"
        con.execute(f"CREATE OR REPLACE TEMP TABLE _hits AS SELECT * REPLACE ({_RECAST}) "
                    f"FROM {gs(rdirs)} WHERE record_id IN ({ph})", list(ids))
        if cdirs:
            con.execute(f"CREATE OR REPLACE TEMP TABLE _hits_c AS SELECT * FROM {gs(cdirs)} "
                        f"WHERE record_id IN ({ph})", list(ids))
        if pdirs:
            con.execute(f"CREATE OR REPLACE TEMP TABLE _hits_p AS SELECT * FROM {gs(pdirs)} "
                        f"WHERE record_id IN ({ph})", list(ids))
        if gdirs:
            con.execute(f"CREATE OR REPLACE TEMP TABLE _hits_g AS "
                        f"SELECT record_id, county_fips, county_state FROM {gs(gdirs)} "
                        f"WHERE record_id IN ({ph})", list(ids))
        if gpdirs:
            con.execute(f"CREATE OR REPLACE TEMP TABLE _hits_gp AS "
                        f"SELECT record_id, place_geoid, place_name, place_state FROM {gs(gpdirs)} "
                        f"WHERE record_id IN ({ph})", list(ids))
    # LEAK B (2026-08-17): the build steps are wall-clock-capped now (_run_timed) so a
    # slow cold-partition build raises QueryTimeout -> BUSY 503, never a 110s wall that exits [].
    try:
        _run_timed(con, lambda: _build(False))
    except QueryTimeout:
        raise                       # a slow build is non-authoritative -> propagate, never []
    except Exception as ex:
        print(f"fetch schema-drift, retrying with union_by_name: {str(ex)[:80]}", flush=True)
        _run_timed(con, lambda: _build(True))   # if THIS overruns, QueryTimeout propagates too
    con.execute(_view_sql("records_fast", "_hits",
                          "_hits_c" if cdirs else "", "_hits_p" if pdirs else "",
                          bool(cdirs), bool(pdirs),
                          "_hits_g" if gdirs else "", bool(gdirs),
                          "_hits_gp" if gpdirs else "", bool(gpdirs)))
    if ranks:
        # R1 FIX (2026-08-16): ids arrive from _fts_ids in TOKEN-OVERLAP (mrank) relevance
        # order, but ordering the fetch purely by event_date DESC discarded that — so a
        # multi-word name query let recent common-token records outrank the exact match
        # ('greystar development services' surfaced recent subawards matching
        # 'development'/'services', NOT the Greystar record matching all three). Order by
        # relevance (mrank) PRIMARY, recency SECONDARY: the all-tokens match wins, and a
        # single-token search (uniform mrank) keeps its recency tiebreak unchanged.
        con.execute("CREATE OR REPLACE TEMP TABLE _rk(rid VARCHAR, rk INTEGER)")
        con.executemany("INSERT INTO _rk VALUES (?,?)", [(rid, int(rv)) for rid, rv in ranks.items()])
        _w = "WHERE dataset_type = ?" if dtype else ""
        _p = ([dtype, int(limit)] if dtype else [int(limit)])
        return _rows(con, f"""SELECT {SELECT} FROM records_fast
            LEFT JOIN _rk ON _rk.rid = record_id
            {_w}
            ORDER BY _rk.rk DESC NULLS LAST, event_date DESC NULLS LAST, record_id ASC LIMIT ?""", _p)
    _w = "WHERE dataset_type = ?" if dtype else ""
    _p = ([dtype, int(limit)] if dtype else [int(limit)])
    return _rows(con, f"""SELECT {SELECT} FROM records_fast
        {_w}
        ORDER BY event_date DESC NULLS LAST, record_id ASC LIMIT ?""", _p)


_SEARCH_CACHE = {}          # {key: (expires_at, rows)}
_SEARCH_CACHE_TTL = float(os.environ.get("PQ_SEARCH_CACHE_TTL", "900"))
_SEARCH_CACHE_MAX = 256


def _cache_get(k):
    import time as _t
    hit = _SEARCH_CACHE.get(k)
    if hit and hit[0] > _t.time():
        return hit[1]
    if hit:
        _SEARCH_CACHE.pop(k, None)
    return None


# EMPTY result sets get a MUCH shorter TTL (2026-08-17): a full 900s echo
# means a transient failure — or an empty from BEFORE a fix ships — keeps being served for
# 15 min after it's fixed, silently undermining the A1 never-silent work via its own cache.
# 20s still absorbs a burst re-scan on a genuinely-empty query, but a real result surfaces
# within seconds of the underlying fix.
_SEARCH_CACHE_EMPTY_TTL = float(os.environ.get("PQ_SEARCH_CACHE_EMPTY_TTL", "20"))


def _cache_put(k, rows):
    import time as _t
    if len(_SEARCH_CACHE) >= _SEARCH_CACHE_MAX:
        for old_k in sorted(_SEARCH_CACHE, key=lambda x: _SEARCH_CACHE[x][0])[:32]:
            _SEARCH_CACHE.pop(old_k, None)
    ttl = _SEARCH_CACHE_TTL if rows else _SEARCH_CACHE_EMPTY_TTL
    _SEARCH_CACHE[k] = (_t.time() + ttl, rows)


def search(q=None, dataset_type=None, jurisdiction=None, key_type=None, limit=25, offset=0,
           min_confidence=None):
    try:
        _mc = float(min_confidence) if min_confidence is not None else None
    except (TypeError, ValueError):
        _mc = None
    ck = (" ".join((q or "").lower().split()), (dataset_type or "").lower(),
          (jurisdiction or "").lower(), (key_type or "").lower(), int(limit), int(offset), _mc)
    cached = _cache_get(ck)
    if cached is not None:
        return cached
    # NO-HANG GUARD (2026-08-07). An empty query with no structured filter would
    # scan all 199M records to the 45s cap and return date-sorted noise (also an
    # enumeration vector). Require at least a term or a filter.
    if not (q and q.strip()) and not (dataset_type or jurisdiction or key_type):
        return []
    con = _con()
    where, p = ["1=1"], []
    if q:
        # ESCAPE LIKE metacharacters: a bare '%' or '_' from the caller would turn a
        # keyword search into a full-store wildcard scan (enumeration + cost vector).
        esc = q.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
        where.append("(title ILIKE ? ESCAPE '\\' OR entity_name ILIKE ? ESCAPE '\\' "
                     "OR address ILIKE ? ESCAPE '\\')")
        p += [f"%{esc}%", f"%{esc}%", f"%{esc}%"]
    if dataset_type: where.append("dataset_type = ?"); p.append(dataset_type)
    if jurisdiction: where.append("jurisdiction ILIKE ?"); p.append(f"%{jurisdiction}%")
    if key_type:     where.append("key_type = ?"); p.append(key_type)
    # FAST PATH: ANY keyword query is served from the FTS index (sub-second) — WITH or
    # WITHOUT structured filters. Previously a keyword + dataset_type/jurisdiction/key_type
    # combo skipped this and fell to a full-store ILIKE scan (325M rows) that 503'd or
    # returned 0 (P14, e.g. "ROOF REPAIR" + building_permit). Now: FTS the keyword,
    # over-fetch a BIGGER candidate set when filters will thin it, then apply the
    # structured filters on the fetched rows (FTS already matched q against the same
    # masked text, so filtering post-fetch is correct).
    has_q = bool(q and q.strip())
    has_filter = bool(dataset_type or jurisdiction or key_type)
    if has_q and offset == 0:
        k = min(max(int(limit) * (12 if has_filter else 2), 40), 600)
        ranked = _fts_ids(q, k)            # [(record_id, mrank)] in relevance order
        if ranked:
            ids = [r[0] for r in ranked]
            ranks = {r[0]: r[1] for r in ranked}
            # term+type fix (2026-08-17): dataset_type is filtered in SQL inside
            # _fetch_by_ids (dtype=) so the LIMIT applies to MATCHING rows in RANK order —
            # the Python post-filter over a top-`limit` window annihilated the type's rows
            # when they ranked past the window. key_type/jurisdiction/min_confidence stay
            # post-filter (secondary, cheap, no window-depth problem at their selectivity).
            _dtype = (dataset_type or "").strip() or None
            _raw = _fetch_by_ids(con, ids, k, ranks=ranks, dtype=_dtype)
            # #1 + LEAK A (2026-08-17): FTS found candidates (ids) but the fetch
            # returned None -> _partition_dirs found no globbable parquet = records cold/mid-sync
            # while fts_state()=='complete' (the cold-leg class). None (partitions absent) is NEVER
            # authoritative, EVEN on a filtered query -> retriable 503. Only [] (partitions present,
            # SELECT ran, dropped everything = suppressed OR legit type-absence) stays authoritative.
            # Airtight tri-state: None/raise = non-authoritative, [] = present-and-empty.
            if _STRICT_READY and _raw is None:
                raise IndexNotReady("candidates found but records partitions not present (cold/mid-sync); retry")
            rows = _raw or []
            # DEPTH DEEPEN (2026-08-17, review's option 2): a dataset_type filter can
            # under-fill when the type's rows rank in a candidate BAND deeper than the k
            # window (Greystar&sec_filing: 0 at k<=300, but 195 exist at k=600 — they sit
            # in the ~300-600 band). If a TYPE page came back short and we weren't already
            # at max candidate depth, refetch ONCE at k=600 (~9600 candidates). Only
            # under-filled type pages pay the extra probe; full pages and unfiltered
            # queries are untouched. Beyond-9600 ultra-rare-type is the FTS-type-column
            # fix (review's option 1), deferred to the #3 ranking work.
            if _dtype and len(rows) < int(limit) and k < 600:
                deeper = _fts_ids(q, 600)
                if deeper:
                    ids = [r[0] for r in deeper]
                    ranks = {r[0]: r[1] for r in deeper}
                    _raw2 = _fetch_by_ids(con, ids, 600, ranks=ranks, dtype=_dtype)
                    if _STRICT_READY and _raw2 is None:   # deepen refetch also cold -> non-authoritative
                        raise IndexNotReady("candidates found but records partitions not present (cold/mid-sync); retry")
                    rows = _raw2 or rows
            if has_filter or _mc is not None:
                kt = (key_type or "").strip()
                ju = (jurisdiction or "").strip().lower()

                def _keep(r):
                    # dataset_type already filtered in SQL (_fetch_by_ids dtype=) — not here
                    if kt and (r.get("key_type") or "") != kt:
                        return False
                    if ju and ju not in (r.get("jurisdiction") or "").lower():
                        return False
                    if _mc is not None and (r.get("confidence") or 0) < _mc:
                        return False
                    return True
                rows = [r for r in rows if _keep(r)]
            rows = rows[:int(limit)]
            _degraded_empty(rows)   # #1: a cold/degraded empty 503s (retriable); warm empty passes
            _cache_put(ck, rows)
            return rows
        # FTS is built from the SAME served text, so an empty FTS result is
        # authoritative for keyword presence. Do NOT fall through to a 45s ILIKE
        # scan that would also return ~nothing (NEELAM/unicode/wildcard hangs).
        _degraded_empty([])     # #1: only a WARM (complete) index makes 'no candidates' authoritative
        _cache_put(ck, [])
        return []
    # Only EXPLICITLY-FILTERED queries reach the bounded scan (a deliberate narrow
    # query the caller opted into); still hard-capped by _rows_timed.
    if _mc is not None:
        where.append("TRY_CAST(confidence AS DOUBLE) >= ?"); p.append(_mc)
    sql = f"SELECT {SELECT} FROM records WHERE {' AND '.join(where)} ORDER BY event_date DESC NULLS LAST, record_id ASC LIMIT ? OFFSET ?"
    rows = _rows_timed(con, sql, p + [int(limit), int(offset)])
    _cache_put(ck, rows)
    return rows

def _owner_at(con, parcel_id, state=None, county=None):
    """Owner + situs from the READ-ONLY parcel index (public assessor roll), keyed
    by parcel_id (real APN or synthesized location key). Live lookup; never
    persisted into the store. Returns None if the index is absent/empty."""
    if not (parcel_id and os.path.exists(PIDX)):
        return None
    sup = _suppressions()
    if parcel_id in sup["parcels"]:
        return None   # suppressed parcel: no owner/situs display anywhere
    where, p = ["parcel_id = ?"], [parcel_id]
    if state:  where.append("state = ?");  p.append(state)
    if county: where.append("county = ?"); p.append(county)
    r = _rows(con, f"""SELECT any_value("owner") AS "owner", any_value(situs_addr) situs_addr,
        any_value(situs_city) situs_city, any_value(situs_zip) situs_zip,
        any_value(state) state, any_value(county) county,
        any_value(parcel_id_kind) parcel_id_kind
        FROM read_parquet('{PIDX}') WHERE {' AND '.join(where)}""", p)
    # keep the row if the parcel resolved (situs present) even when owner is absent —
    # some state extracts carry situs but no owner name
    row = r[0] if r and r[0].get("situs_addr") else None
    if row:
        # name+address suppression: hide the owner display when the situs matches a
        # protected address or the owner matches a protected name
        base_r = _rows(con, "SELECT base(?) b", [row.get("situs_addr") or ""])
        b = base_r[0]["b"] if base_r else None
        if (b and b in sup["addr_base"]) or ((row.get("owner") or "").strip().upper() in sup["names"]):
            return None
        # natural-person withholding: individual owners keep the parcel/situs but
        # never their name (ambiguous -> withheld)
        masked, otype = _mask_name(row.get("owner"))
        row["owner"] = masked
        row["owner_type"] = otype if row.get("owner") else None
    return row

def _county_fips(con, county_name, state):
    """County NAME + state abbrev -> 5-digit FIPS via the ACS crosswalk. Returns
    None when the 'county' value isn't a real county (e.g. CT rows carry towns)."""
    if not (county_name and state and os.path.exists(CXW)):
        return None
    sn = _ST_NAME.get(state.upper())
    if not sn:
        return None
    r = _rows(con, f"""SELECT county_fips FROM read_parquet('{CXW}')
        WHERE county_name = upper(trim(?)) AND state_name = ? LIMIT 1""", [county_name, sn])
    return r[0]["county_fips"] if r else None

def records_in_area(county_fips=None, county_name=None, state=None, place_geoid=None,
                    dataset_type=None, limit=50, offset=0):
    """#9 EVERYTHING-IN-MY-AREA: the actual records located in a county or place, via the
    sorted geo index (row-group pruned on the geo key), then fetched through the same
    masked+suppressed _fetch_by_ids path as /search. Distinct from area_context, which is
    only the federal AGGREGATE stack. Pass county_fips (or county_name+state) OR place_geoid.
    total_records is the true count in the area; records is a bounded sample."""
    con = _con()
    if county_fips is None and county_name:
        county_fips = _county_fips(con, county_name, state)
    if place_geoid:
        idx, kcol, kval = GIXP, "place_geoid", str(place_geoid).strip()
    elif county_fips:
        idx, kcol, kval = GIXC, "county_fips", str(county_fips).strip()
    else:
        return {"error": "pass county_fips, county_name+state, or place_geoid"}
    if not os.path.exists(idx):
        return {"area": {kcol: kval}, "total_records": 0, "records": [],
                "note": "geo index not built yet"}
    limit = max(1, min(int(limit), 200))
    offset = max(0, int(offset))
    # dataset_type is stored IN the index, so filter + count at the pruned level (correct
    # total, and no post-filter window that could miss a type that sorts late in the county).
    tclause = " AND dataset_type = ?" if dataset_type else ""
    tparam = [dataset_type] if dataset_type else []
    total = _rows(con, f"SELECT count(*) n FROM read_parquet('{idx}') "
                       f"WHERE {kcol} = ?{tclause}", [kval] + tparam)[0]["n"]
    # OFFSET paginates through the area (index is sorted by the geo key). Fetch this page's
    # window of record ids from the index, then materialise the masked rows.
    ix = _rows(con, f"SELECT record_id, dataset FROM read_parquet('{idx}') "
                    f"WHERE {kcol} = ?{tclause} LIMIT ? OFFSET ?",
               [kval] + tparam + [limit, offset])
    if not ix:
        return {"area": {kcol: kval}, "total_records": total, "records": [],
                "returned": 0, "offset": offset, "has_more": False, "next_offset": None}
    rid = [r["record_id"] for r in ix]
    dss = sorted({r["dataset"] for r in ix if r.get("dataset")})
    rows = _fetch_by_ids(con, rid, limit, dss) or []
    rows = rows[:limit]
    has_more = (offset + len(ix)) < total
    return {"area": {kcol: kval, "county_fips": county_fips, "place_geoid": place_geoid,
                     "state": state},
            "total_records": total, "returned": len(rows),
            "offset": offset, "has_more": has_more,
            "next_offset": (offset + limit) if has_more else None,
            "dataset_type_filter": dataset_type,
            "records": rows,
            "note": (f"{total:,} records in this area; page of {limit} from offset {offset}. "
                     "Use dataset_type to filter, offset to page.")}


def area_context(zip_code=None, county_fips=None, state=None, county_name=None, limit_events=12):
    """The geographic CONTEXT stack for a location — official federal aggregates
    keyed by geography, dated/vintaged (spatiotemporal), never entities, never
    person-level. Layers: ACS demographics (ZCTA/county/state, vintages 2013/
    2018/2023), FEMA National Risk Index (county hazard risk), FEMA disaster
    declarations (county, dated), BLS QCEW employment/wages (county, 2019-2023),
    NOAA storm events (county, dated)."""
    con = _con()
    if not os.path.exists(CTX):
        return {"error": "context store not built"}
    if county_fips is None and county_name:
        county_fips = _county_fips(con, county_name, state)
    z5 = (str(zip_code).strip()[:5] if zip_code else None)
    out = {"zip": z5, "county_fips": county_fips, "state": state,
           "demographics": {}, "hazard_risk": None, "area_employment": [],
           "disaster_declarations": [], "storm_events": [], "energy": {}}
    if z5:
        out["demographics"]["zcta"] = _rows(con, f"""SELECT period vintage, geo_name, attributes
            FROM read_parquet('{CTX}') WHERE source='census_acs5' AND geo_level='zcta' AND geo_id=?
            ORDER BY period DESC""", [z5])
    if county_fips:
        out["demographics"]["county"] = _rows(con, f"""SELECT period vintage, geo_name, attributes
            FROM read_parquet('{CTX}') WHERE source='census_acs5' AND geo_level='county' AND geo_id=?
            ORDER BY period DESC""", [county_fips])
        r = _rows(con, f"""SELECT period vintage, geo_name, attributes FROM read_parquet('{CTX}')
            WHERE source='fema_nri' AND geo_id=? LIMIT 1""", [county_fips])
        out["hazard_risk"] = r[0] if r else None
        out["area_employment"] = _rows(con, f"""SELECT period AS "year", attributes
            FROM read_parquet('{CTX}') WHERE source='bls_qcew' AND geo_id=? ORDER BY period""", [county_fips])
        out["disaster_declarations"] = _rows(con, f"""SELECT period incident_date, geo_name, attributes
            FROM read_parquet('{CTX}') WHERE source='fema_disasters' AND geo_id=?
            ORDER BY period DESC LIMIT ?""", [county_fips, int(limit_events)])
        out["storm_events"] = _rows(con, f"""SELECT period event_date, attributes
            FROM read_parquet('{CTX}') WHERE source='noaa_storm_events' AND geo_id=?
            ORDER BY period DESC LIMIT ?""", [county_fips, int(limit_events)])
    if state:
        # EIA energy context (state-keyed annual time series: retail price by sector + generation mix)
        for ct, name in [("energy_price", "retail_price"), ("energy_generation", "generation_mix")]:
            out["energy"][name] = _rows(con, f"""SELECT period AS "year", attributes
                FROM read_parquet('{CTX}') WHERE source='eia' AND context_type=? AND geo_id=?
                ORDER BY period DESC LIMIT 15""", [ct, state.upper()])
    out["note"] = ("area context from official federal sources (Census ACS 5-yr, FEMA NRI + "
                   "declarations, BLS QCEW, NOAA storm events), keyed by geography and dated; "
                   "aggregates only, never person-level. county layers need a real county "
                   "(some lake rows carry towns, e.g. CT)")
    return out

def _owns_summary(con, entity_id):
    """The owner-entity portfolio summary for a canonical id, from the OWNS edge
    (persisted resolution of parcel owners into the canonical-entity graph)."""
    if not os.path.exists(OENT):
        return None
    r = _rows(con, f"""SELECT resolved_entity_id, rep_name, n_parcels, n_owner_names,
        n_states, states, link_type, tier, has_strong_id
        FROM read_parquet('{OENT}') WHERE resolved_entity_id = ?""", [entity_id])
    if r:
        masked, otype = _mask_name(r[0].get("rep_name"))
        r[0]["rep_name"] = masked
        r[0]["owner_type"] = otype
    return r[0] if r else None

def _bridged_strong_ids(con, canonical_entity_id, cap=10):
    """C1/B3 (2026-08-17): for an NA name+address entity, the strong-id canonical
    entities it deterministically BRIDGES to — shared normalized name+address in an
    exactly-one-strong-id group (so the per-chapter-EIN false-merge is excluded by
    construction). REPORTED, never merged: the NA id keeps its own identity; this only
    tells a caller 'this local business is very likely the SAM/UEI (or EIN) entity X, go
    see its dossier'. Person-safety: the subject name is re-masked defensively and any
    individual-shaped subject is dropped (absolute rule wins over the biz-by-build set).
    [] when the file is absent (deploy-order safe) or the id is not an NA entity."""
    if not os.path.exists(IDT) or not canonical_entity_id or not canonical_entity_id.startswith("NA:"):
        return []
    try:
        rows = _rows(con, f"""SELECT strong_canonical_id, id_type, id_value, n_shared_records,
            raw_subject_name, norm_name_tokens FROM read_parquet('{IDT}')
            WHERE canonical_entity_id = ?
            ORDER BY n_shared_records DESC, norm_name_tokens DESC LIMIT ?""",
            [canonical_entity_id, cap])
    except Exception:
        return []
    out = []
    for r in rows:
        # mask on the RAW name (suffixes intact): the build already gated on it, this is
        # belt-and-braces. Masking the suffix-stripped norm_name would false-drop businesses.
        _, otype = _mask_name(r.get("raw_subject_name"))
        if otype == "individual":     # never surface a person, even one that slipped the biz build
            continue
        out.append({"strong_canonical_id": r.get("strong_canonical_id"),
                    "id_type": r.get("id_type"), "id_value": r.get("id_value"),
                    "shared_records": r.get("n_shared_records"),
                    "link_method": "name_addr_cooccur", "link_tier": "deterministic_name_addr"})
    return out


def _owned_parcels(con, entity_id, limit=200):
    """The parcels a canonical entity OWNS (assessor-roll owner resolved to this
    entity), via the persisted owns edge. Distinct from the parcels it's merely
    located at."""
    if not os.path.exists(OWNS):
        return []
    sup = _suppressions()
    notin = f"AND parcel_id NOT IN ({_sql_lit(sup['parcels'])})" if sup["parcels"] else ""
    rows = _rows(con, f"""SELECT parcel_id, parcel_id_kind, parcel_state, parcel_county,
        owner_name, link_type, tier
        FROM read_parquet('{OWNS}') WHERE resolved_entity_id = ? {notin}
        ORDER BY parcel_state, parcel_county LIMIT ?""", [entity_id, int(limit)])
    for row in rows:   # belt-and-braces: owns edges are business-only by build, mask anyway
        row["owner_name"], _ = _mask_name(row.get("owner_name"))
    return rows

def entity_owns(entity_id, limit=200):
    """What a canonical entity OWNS: the portfolio summary + the owned parcels, keyed
    by the canonical_entity_id (e.g. 'UEI:...', 'EIN:...', an 'OWNCL:...' owner
    cluster, or 'NA:...'). This answers 'what does entity X own', joined by ownership
    (the persisted owns edge), not co-location. For a strong-ID entity the full
    dossier (SAM/PPP/litigation/...) is available via get_canonical_entity."""
    con = _con()
    summary = _owns_summary(con, entity_id)
    parcels = _owned_parcels(con, entity_id, limit)
    return {"entity_id": entity_id,
            "owner_entity": summary,
            "owns_parcel_count": summary["n_parcels"] if summary else len(parcels),
            "owned_parcels": parcels,
            "dossier_available": bool(summary and summary.get("has_strong_id")),
            "note": ("this entity's parcels come from the public assessor roll, resolved to the "
                     "canonical entity by strong-ID or coherent name+mailing-address; owner-cluster "
                     "(OWNCL) ids fold multiple shell/variant LLC names at one mailing address into one "
                     "entity. For a strong-ID entity, call get_canonical_entity for its full dossier")}

def _owner_entity_of(con, parcel_id):
    """The canonical entity that OWNS this parcel (assessor owner resolved), if any."""
    if not (parcel_id and os.path.exists(OWNS)):
        return None
    r = _rows(con, f"""SELECT resolved_entity_id, owner_name, link_type, tier
        FROM read_parquet('{OWNS}') WHERE parcel_id = ? LIMIT 1""", [parcel_id])
    if r:
        r[0]["owner_name"], _ = _mask_name(r[0].get("owner_name"))
    return r[0] if r else None

_PARCEL_CACHE = {}


def _parcel_geometry(con, parcel_id, state=None):
    """#6 parcel polygon shape (WKT) + centroid for a parcel_id, from the sorted
    parcel_geometry layer (pruned by parcel_id). Returns None if absent (pilot coverage
    is a few counties). Geometry is not personal — no masking needed."""
    src = _pg_src(state) if parcel_id else None
    if not src:
        return None
    try:
        r = _rows(con, f"SELECT * FROM {src} WHERE parcel_id = ? LIMIT 1", [str(parcel_id)])
    except Exception:
        return None
    if not r:
        return None
    g = r[0]
    return {"parcel_id": str(parcel_id), "state": g.get("state"), "county": g.get("county"),
            "centroid": {"lat": g.get("lat"), "lon": g.get("lon")},
            "geometry_wkt": g.get("geometry_wkt"), "geometry_format": "WKT (EPSG:4326)"}


def parcels_near(lat, lon, radius_m=250, limit=50):
    """#6 spatial: parcels whose centroid is within ~radius_m of a point, from the
    parcel_geometry layer (pilot counties). A bounding-box filter on centroid lat/lon
    (no spatial extension needed) — proves the spatial capability; true polygon-intersect
    is a later step. Returns each parcel's id + centroid + shape (WKT)."""
    try:
        la, lo = float(lat), float(lon)
    except Exception:
        return {"error": "lat and lon must be numbers"}
    # prune to the state partition containing the point (falls back to all states if the
    # point is outside the bbox table or the layer is the pilot monolith).
    src = _pg_src(_state_of_point(la, lo))
    if not src:
        return {"records": [], "note": "parcel_geometry layer not built yet"}
    # degrees per meter: lat ~1/111320; lon scaled by cos(lat)
    import math
    dlat = float(radius_m) / 111320.0
    dlon = float(radius_m) / (111320.0 * max(math.cos(math.radians(la)), 0.01))
    limit = max(1, min(int(limit), 200))
    con = _con()
    rows = _rows(con, f"""SELECT * EXCLUDE (geometry_wkt), geometry_wkt,
        (lat-?)*(lat-?) + (lon-?)*(lon-?) AS d2
        FROM {src}
        WHERE lat BETWEEN ? AND ? AND lon BETWEEN ? AND ?
        ORDER BY d2 LIMIT ?""",
        [la, la, lo, lo, la - dlat, la + dlat, lo - dlon, lo + dlon, limit])
    for r in rows:
        r.pop("d2", None)
        r["geometry_format"] = "WKT (EPSG:4326)"
    return {"query_point": {"lat": la, "lon": lo}, "radius_m": radius_m,
            "returned": len(rows), "parcels": rows,
            "note": "parcel shapes near a point (pilot counties: Cuyahoga OH, Polk MN). "
                    "Centroid proximity; coverage expands as more counties are harvested."}


def at_parcel(parcel_id, state=None, county=None, limit=200):
    """Everything at ONE parcel, unified via parcel_id (the universal spine key):
    the public assessor owner (READ-ONLY lake) + every store record — place AND
    entity — whose physical address resolves to this parcel."""
    if parcel_id in _suppressions()["parcels"]:
        return {"parcel_id": parcel_id, "suppressed": True,
                "note": "this parcel has been suppressed following a removal request"}
    import time as _t
    pck = (parcel_id, state or "", county or "", int(limit))
    _hit = _PARCEL_CACHE.get(pck)
    if _hit and _hit[0] > _t.time():
        return _hit[1]
    con = _con()
    rows = _rows(con, f"""SELECT {SELECT} FROM records
        WHERE parcel_id = ? ORDER BY key_type, dataset_type, event_date DESC LIMIT ?""",
        [parcel_id, int(limit)])
    if not state and rows:
        state = next((r.get("parcel_state") for r in rows if r.get("parcel_state")), None)
        county = next((r.get("parcel_county") for r in rows if r.get("parcel_county")), None)
    owner = _owner_at(con, parcel_id, state, county)
    owner_entity = _owner_entity_of(con, parcel_id)
    # COMPACT area-context stack from the parcel's geography (full stack via area_context)
    ctx = None
    if owner and os.path.exists(CTX):
        full = area_context(zip_code=owner.get("situs_zip"), state=owner.get("state"),
                            county_name=owner.get("county"), limit_events=5)
        zd = (full.get("demographics", {}).get("zcta") or [None])[0]
        cd = (full.get("demographics", {}).get("county") or [None])[0]
        en = full.get("energy") or {}
        ctx = {"zcta_demographics_latest": zd, "county_demographics_latest": cd,
               "hazard_risk": full.get("hazard_risk"),
               "area_employment_latest": (full.get("area_employment") or [None])[-1],
               "recent_disaster_declarations": full.get("disaster_declarations"),
               "recent_storm_events": full.get("storm_events"),
               "energy_price_latest": (en.get("retail_price") or [None])[0],
               "energy_generation_latest": (en.get("generation_mix") or [None])[0],
               "county_fips": full.get("county_fips")}
    _out = {"parcel_id": parcel_id,
            "owner": owner,
            "owner_entity": owner_entity,
            "geometry": _parcel_geometry(con, parcel_id, state),
            "area_context": ctx,
            "record_count": len(rows),
            "place_records": [r for r in rows if r.get("key_type") == "place"],
            "entity_records": [r for r in rows if r.get("key_type") == "entity"],
            "note": "owner is the public assessor-roll record of authority for the parcel; "
                    "owner_entity is that owner resolved to a canonical entity (call entity_owns "
                    "on its id for the full portfolio, or get_canonical_entity for its dossier); "
                    "entity records carry the entity's HQ/registered address, not necessarily "
                    "where it operates"}
    if len(_PARCEL_CACHE) > 128:
        _PARCEL_CACHE.clear()
    _PARCEL_CACHE[pck] = (_t.time() + _SEARCH_CACHE_TTL, _out)
    return _out

def at_address(address, state=None, limit=200):
    """Everything at a physical ADDRESS, unified via the parcel spine. Resolves the
    address to its parcel_id, then returns the assessor owner + every place AND
    entity record whose address resolves to that same parcel. Supply state (2-letter)
    to disambiguate the same street address across states."""
    con = _con()
    # records whose normalized base-address matches (fast path, and covers records
    # that share an address even where the spine has no parcel_id)
    where = ["address_base = base(?)", "address_base IS NOT NULL", "address_base <> ''"]
    p = [address]
    if state:
        where.append("(parcel_state = ? OR parcel_state IS NULL)"); p.append(state.upper())
    rows = _rows(con, f"""SELECT {SELECT} FROM records
        WHERE {' AND '.join(where)} ORDER BY key_type, dataset_type, event_date DESC LIMIT ?""",
        p + [int(limit)])
    parcels = sorted({r["parcel_id"] for r in rows if r.get("parcel_id")})
    st = next((r.get("parcel_state") for r in rows if r.get("parcel_state")), state)
    ct = next((r.get("parcel_county") for r in rows if r.get("parcel_county")), None)
    owner = _owner_at(con, parcels[0], st, ct) if parcels else None
    return {"query_address": address, "matched_parcel_id": parcels[0] if parcels else None,
            "all_matched_parcels": parcels, "owner": owner,
            "record_count": len(rows),
            "place_records": [r for r in rows if r.get("key_type") == "place"],
            "entity_records": [r for r in rows if r.get("key_type") == "entity"],
            "note": "unified via the parcel spine; owner is the public assessor roll. Entity "
                    "records reflect a registered/HQ address, not necessarily an operating site"}

def for_entity(name, limit=100, per_type=25):
    """Surface records for a business/recipient by NAME (a weak hint), and report
    the CANONICAL-ENTITY structure. distinct_canonical_entities > 1 means the name
    spans multiple distinct legal entities (strong-ID separated) — e.g. national
    bodies with per-chapter EINs are NOT collapsed. Records that share a
    canonical_entity_id are the same real org (strong-ID or name+address linked)."""
    # SPEED FIX (2026-08-12): the by-name dossier previously did TWO UNPRUNED scans of
    # all ~1161 `records` partitions (224M rows) per call — entity_key ILIKE '%..%' has
    # a leading wildcard so it cannot prune by `dataset`, so EVERY name (any size, warm
    # or cold) took >45s and the query guard 500'd this flagship 2-credit endpoint on
    # every call. Resolve instead via the FTS index (an index probe, sub-second — the
    # SAME masked index /search uses, so withheld individuals stay unfindable) to get
    # candidate record_ids, then _fetch_by_ids -> the PRUNED records_fast view (reads
    # only the partitions those ids live in). matched_records / distinct_canonical_
    # entities are computed over the best-match candidate set (a bounded sample); an
    # exhaustive lake-wide count cannot finish under the guard, and the surfaced records
    # are real and correctly canonical-linked (canonical_entity_id via the cmap join).
    con = _con()
    if not (name and name.strip()):
        return {"query_entity": name, "matched_records": 0, "distinct_canonical_entities": 0,
                "datasets": [], "note": "empty query", "records": []}
    ranked = _fts_ids(name, 300)           # [(record_id, mrank)] in relevance order
    ids = [r[0] for r in ranked] if ranked else []
    ranks = {r[0]: r[1] for r in ranked} if ranked else None
    _raw = (_fetch_by_ids(con, ids, 300, ranks=ranks) if ids else [])
    # #1 (2026-08-17): the greystar cold-empty class. fts_state()=='complete' (FTS shards
    # attached) does NOT imply the RECORDS partitions are present — greystar 200-emptied on a
    # 'complete' container while its partitions were mid-sync. Signal: _fetch_by_ids returns
    # None when _partition_dirs finds NO globbable parquet for the candidates' datasets (cold/
    # mid-sync) vs [] when the partitions ARE present and the SELECT ran but dropped everything
    # (suppression/genuine no-match — legit + PERMANENT). Guard on None ONLY: candidates found
    # (ids) + partitions absent -> retriable 503; candidates + present-but-empty passes through
    # as authoritative (this is what closes the all-suppressed -> 503-forever hole, review).
    if _STRICT_READY and ids and _raw is None:
        raise IndexNotReady("candidates found but records partitions not present (cold/mid-sync); retry")
    fetched = _raw or []
    # residual FTS-cold guard: no candidates while the index itself isn't 'complete' -> 503.
    _degraded_empty(fetched)
    # cap PER dataset_type (RELEVANCE-ordered from the fetch: token-overlap primary,
    # recency secondary — R1 fix so a multi-word name surfaces its own records first)
    seen, rows = {}, []
    for r in fetched:
        t = r.get("dataset_type")
        if seen.get(t, 0) >= int(per_type):
            continue
        seen[t] = seen.get(t, 0) + 1
        rows.append(r)
        if len(rows) >= int(limit):
            break
    canon = {r.get("canonical_entity_id") for r in rows if r.get("canonical_entity_id")}
    n_canon = len(canon)
    note = ("no records matched this name (index warm; authoritative no-match, not a cold/degraded empty)" if not rows
            else "one real entity" if n_canon <= 1
            else f"name spans {n_canon} distinct legal entities (strong-ID separated); "
                 "records surfaced by name hint")
    # E3 (2026-08-17): `datasets` used to be every dataset_type among raw name-HIT rows, so
    # an incidental name-text match in an unrelated dataset inflated the entity's apparent
    # footprint. Tighten it to CONFIRMED-linked records: a canonical id counts as confirmed
    # for this name if it RECURS in the match set (>=2 hits, not a one-off text coincidence),
    # carries a strong id, or is C1-bridged to one. The broad set is preserved as
    # `datasets_hint` (nothing lost). Env-revertible: PQ_E3_TIGHTEN=0 -> old behavior, no redeploy.
    _E3 = os.environ.get("PQ_E3_TIGHTEN", "1") == "1"
    from collections import Counter
    _cc = Counter(r.get("canonical_entity_id") for r in fetched if r.get("canonical_entity_id"))
    _strong_pfx = ("EIN", "NPI", "UEI", "FDIC", "CIK", "FEC")
    confirmed = {cid for cid, n in _cc.items()
                 if cid and (n >= 2 or cid.split(":", 1)[0] in _strong_pfx)}
    if os.path.exists(IDT):     # C1 bridge: a bridged NA id is confirmed
        _na = [cid for cid in _cc if cid and cid.startswith("NA:") and cid not in confirmed]
        if _na:
            try:
                _ph = ",".join("?" * len(_na))
                _br = _rows(con, f"SELECT DISTINCT canonical_entity_id FROM read_parquet('{IDT}') "
                                 f"WHERE canonical_entity_id IN ({_ph})", _na)
                confirmed |= {r["canonical_entity_id"] for r in _br}
            except Exception:
                pass
    datasets_hint = sorted({r["dataset_type"] for r in rows if r.get("dataset_type")})
    datasets_confirmed = sorted({r["dataset_type"] for r in rows
                                 if r.get("dataset_type") and r.get("canonical_entity_id") in confirmed})
    # EMPTY-WITH-EXPLANATION (the semantic twin of A1's never-silent rule): if the tightened
    # `datasets` is empty but name-hint matches DO exist, an agent must not read it as "no data".
    # Say so explicitly and point at datasets_hint. Never a bare empty.
    if _E3 and not datasets_confirmed and datasets_hint:
        note = (note + " | datasets is empty because no match is confirmed-linked to this name "
                "(recurring, strong-id, or bridged); name-hint matches exist, see datasets_hint")
    return {"query_entity": name, "matched_records": len(fetched),
            "distinct_canonical_entities": n_canon,
            "datasets": (datasets_confirmed if _E3 else datasets_hint),
            "datasets_hint": datasets_hint,
            "datasets_confirmed": datasets_confirmed,
            "note": note, "records": rows}

def _tier_of(entity_link):
    """Label the PRIMARY canonical_map edge. Strong-ID and the SAM-UEI bridge are the
    hard tier; name+address is medium; a singleton links to nothing."""
    if entity_link in ("strong-id", "UEI(SAM name+address)"):
        return "strong_id"
    if entity_link == "name+address":
        return "name_address"
    return "singleton"


def _entity_keys(con, ids, datasets):
    """The entity's raw entity_key(s), read from its OWN record partitions (pruned by
    ids/datasets — no full-view join). Shared by the #7/#8 labelled tiers, which are both
    keyed by entity_key. Returns [] on any error (tiers degrade to empty, never break)."""
    if not ids:
        return []
    rdirs = _partition_dirs(ids, "records", datasets)
    if not rdirs:
        return []
    ph = ",".join("?" * len(ids))
    gs = "read_parquet([" + ",".join(f"'{d}'" for d in rdirs) + "], hive_partitioning=1)"
    try:
        keys = _rows(con, f"SELECT DISTINCT entity_key FROM {gs} "
                          f"WHERE record_id IN ({ph}) AND entity_key IS NOT NULL AND entity_key<>''",
                     list(ids))
    except Exception:
        return []
    return [r["entity_key"] for r in keys if r.get("entity_key")]


def _splink_links(con, ks, cap=20):
    """#8 PROBABILISTIC linkage tier: businesses whose NAME+ADDRESS a calibrated
    Splink model links to this entity above a match-probability threshold — the fuzzy,
    cross-source links exact-match resolution can't make (e.g. an FL SOS LLC to its SAM
    registration). REPORTED, NEVER merged into canonical_map (same contract as
    shared_id_links / name_unique). Person-safe by construction: splink_edges is built
    only over is_biz_safe business entities; we re-apply the serve mask defensively and
    drop anything that reads as an individual. `ks` = the entity's raw entity_keys (from
    _entity_keys). Returns [] when the layer is absent (deploy-order safe)."""
    if not os.path.exists(SPL) or not ks:
        return []
    kph = ",".join("?" * len(ks))
    try:
        links = _rows(con, f"""
            SELECT linked_name, linked_sources, match_probability FROM (
              SELECT entity_key_b AS ek, name_b AS linked_name, sources_b AS linked_sources, match_probability
                FROM read_parquet('{SPL}') WHERE entity_key_a IN ({kph})
              UNION ALL
              SELECT entity_key_a AS ek, name_a AS linked_name, sources_a AS linked_sources, match_probability
                FROM read_parquet('{SPL}') WHERE entity_key_b IN ({kph}))
            WHERE ek NOT IN ({kph})
            ORDER BY match_probability DESC LIMIT ?""",
            ks + ks + ks + [cap * 3])
    except Exception:
        return []
    seen, out = set(), []
    for r in links:
        nm = r.get("linked_name")
        if not nm or nm in seen:
            continue
        masked, otype = _mask_name(nm)
        if otype == "individual":   # never surface an individual, even if one slipped in
            continue
        seen.add(nm)
        out.append({"linked_name": masked, "linked_sources": r.get("linked_sources"),
                    "match_probability": round(r.get("match_probability") or 0, 4)})
        if len(out) >= cap:
            break
    return out


def _external_ids(con, ks):
    """#7 EXTERNAL CROSSWALK + CORPORATE HIERARCHY tier: the entity's GLEIF LEI, SEC
    EDGAR CIK/tickers, and — the genuinely new capability — its corporate PARENT and
    SUBSIDIARIES (GLEIF consolidation tree). Bridged only via NAME-UNIQUE external
    entities (precision-first, same rule as name_unique), keyed by entity_key. REPORTED,
    NEVER merged. `ks` = the entity's raw entity_keys. Returns None when absent/no match
    (deploy-order safe). Business-only by construction (candidates were is_biz_safe)."""
    if not ks:
        return None
    kph = ",".join("?" * len(ks))
    # PERSON-SAFETY: GLEIF/EDGAR names bypass the SQL view mask, so re-gate every name
    # here. GLEIF holders are legal entities by definition, but the absolute rule wins:
    # any name that reads as a natural person is withheld (institutional trusts that
    # over-mask are the accepted safe direction).
    def _m(nm):
        if not nm:
            return None
        masked, otype = _mask_name(nm)
        return None if otype == "individual" else nm
    out = {}
    # (a) EXACT name-unique crosswalk (LEI + CIK + corporate hierarchy).
    if os.path.exists(EXT):
        try:
            rows = _rows(con, f"""SELECT lei, lei_name, jurisdiction, cik, tickers,
                parent_lei, parent_name, n_subsidiaries, subsidiary_names
                FROM read_parquet('{EXT}') WHERE entity_key IN ({kph})
                ORDER BY (lei IS NOT NULL) DESC, (parent_lei IS NOT NULL) DESC LIMIT 1""", list(ks))
        except Exception:
            rows = []
        if rows:
            r = rows[0]
            subs = r.get("subsidiary_names") or []
            out.update({"lei": r.get("lei"), "lei_legal_name": _m(r.get("lei_name")),
                        "jurisdiction": r.get("jurisdiction"), "cik": r.get("cik"),
                        "tickers": (r.get("tickers") or "").split(",") if r.get("tickers") else None})
            if r.get("parent_lei") and _m(r.get("parent_name")):
                out["corporate_parent"] = {"name": _m(r.get("parent_name")), "lei": r.get("parent_lei")}
            if r.get("n_subsidiaries"):
                out["subsidiaries"] = {"count": r.get("n_subsidiaries"),
                                       "sample": [s for s in list(subs) if _m(s)]}
    # (b) FUZZY (Splink) LEI match — only surfaced when there is NO exact LEI, and clearly
    # labelled PROBABLE with the calibrated match_probability (compounds #7 + #8).
    if not out.get("lei") and os.path.exists(GSPL):
        try:
            gr = _rows(con, f"""SELECT lei, lei_name, match_probability
                FROM read_parquet('{GSPL}') WHERE entity_key IN ({kph})
                ORDER BY match_probability DESC LIMIT 1""", list(ks))
        except Exception:
            gr = []
        if gr and _m(gr[0].get("lei_name")):
            out["probable_lei"] = {"lei": gr[0].get("lei"), "name": _m(gr[0].get("lei_name")),
                                   "match_probability": round(gr[0].get("match_probability") or 0, 4),
                                   "basis": "fuzzy name+address (Splink), not an exact match"}
    out = {k: v for k, v in out.items() if v is not None}
    return out or None


def for_canonical_entity(canonical_entity_id, limit=200, tiers="strong_id",
                         min_confidence=None, link_types=None):
    """All records for ONE canonical entity.

    Tier-3 filters (2026-08-15): min_confidence (float 0-1) drops records whose
    entity_confidence is below the threshold; link_types (comma list or list, e.g.
    'strong-id,name+address') keeps only records whose entity_link matches — both applied
    to the primary resolver records so a consumer can demand resolver-grade links only.

    Two clearly-separated edge tiers, never blended:
      strong_id / name_address  - the resolver's own canonical_map edges (unchanged)
      name_unique               - singleton records whose normalized name matches
                                  EXACTLY ONE resolved entity. Anchors are tiered:
                                  strong_anchor (UEI/CIK/FDIC) preferred,
                                  resolved_anchor only where the strong tier has no
                                  unique match; uniqueness enforced within each tier.
                                  ATTACHED and LABELLED, never merged: the record
                                  keeps its own REC: singleton identity, so
                                  'name alone never merges' still holds.

    tiers='strong_id' returns ZERO name_unique edges (hard filter for consumers that
    want only resolver-grade links). Default 'all' returns both, each labelled.
    """
    con = _con()
    tiers = (tiers or "all").lower()
    # ENTITY INDEX (2026-08-06): entity_index.parquet is SORTED by
    # canonical_entity_id (ZSTD, 200k row groups), so resolving an entity to its
    # (record_id, dataset) set is a pruned point read (~0.2s measured) instead of a
    # full scan of all record partitions (14-65s measured). REC: singletons are NOT
    # in the index — their record_id is the entity id minus the prefix, and an
    # equality predicate on record_id prunes via row-group stats because each
    # partition's record_ids share one constant prefix. Falls back to the old
    # full-scan when the index file is absent, so deploy order cannot break this.
    # FETCH via _fetch_by_ids -> the pruned records_fast view (masking + suppression
    # IDENTICAL to /search, joins materialised over ~N hit rows not 200M). The full
    # `records` view's unconditional cmap/pmap joins cost ~25s/query; this is the
    # bypass (2026-08-07). entity_index gives the (record_id, dataset) set fast.
    rows = None
    if canonical_entity_id.startswith("REC:"):
        # REC singleton: the dataset is NOT derivable from the record_id (prefixes
        # like 'chi_bizlic:' do not match dataset 'chi_business_licenses'), and REC
        # ids are not in the entity_index, so _fetch_by_ids cannot resolve the
        # partition (returned 0 — regression caught 2026-08-07). Use the record_id
        # equality on the full view: correct, and a single-row filter prunes via
        # row-group stats so it is not the full-join cost.
        rows = _rows(con, f"SELECT {SELECT} FROM records WHERE record_id = ? "
                          f"ORDER BY dataset_type, event_date DESC LIMIT ?",
                     [canonical_entity_id[4:], int(limit)]) or []
    elif os.path.exists(EIX):
        try:
            ix = _rows(con, f"SELECT record_id, dataset FROM read_parquet('{EIX}') "
                            f"WHERE canonical_entity_id = ? LIMIT ?",
                       [canonical_entity_id, max(int(limit) * 4, 400)])
        except Exception:
            ix = None
        if ix is not None:
            rid = [r["record_id"] for r in ix]
            dss = sorted({r["dataset"] for r in ix if r.get("dataset")})
            rows = (_fetch_by_ids(con, rid, int(limit), dss) or []) if rid else []
    if rows is None:      # index absent/unreadable -> original full-scan fallback
        rows = _rows(con, f"SELECT {SELECT} FROM records WHERE canonical_entity_id = ? "
                          f"ORDER BY dataset_type, event_date DESC LIMIT ?",
                     [canonical_entity_id, int(limit)])
    # ORDER BY dataset_type ASC, event_date DESC (stable: sort by 2nd key first)
    rows.sort(key=lambda r: (r.get("event_date") or ""), reverse=True)
    rows.sort(key=lambda r: (r.get("dataset_type") or ""))
    # Tier-3 filters on the primary resolver records (before the limit cut so the page
    # fills with rows that PASS the filter, not rows that get dropped after).
    if min_confidence is not None:
        try:
            _mc = float(min_confidence)
            rows = [r for r in rows if (r.get("entity_confidence") or 0) >= _mc]
        except (TypeError, ValueError):
            pass
    if link_types:
        _lt = set(x.strip() for x in (link_types.split(",") if isinstance(link_types, str) else link_types) if x and x.strip())
        if _lt:
            rows = [r for r in rows if (r.get("entity_link") or "") in _lt]
    rows = rows[:int(limit)]
    for r in rows:
        r["match_confidence"] = _tier_of(r.get("entity_link"))
    n_primary = len(rows)
    # primary entity's own records (BEFORE any name_unique attach) -> keys for #8 lookup
    _prim_ids = [r["record_id"] for r in rows if r.get("record_id")]
    _prim_dss = sorted({r.get("dataset") for r in rows if r.get("dataset")})
    n_unique = 0
    if tiers != "strong_id":
        has_nue = os.path.exists(NUE)
        if has_nue:
            # HARD CAP on attached edges. A handful of entities carry thousands of
            # name_unique edges; attaching them all made /entity/id unbounded. We
            # return at most EDGE_ATTACH_CAP of them and report the true total in
            # edge_counts.name_unique_edges so a consumer knows more exist.
            room = max(min(int(limit) - len(rows), EDGE_ATTACH_CAP), 0)
            if room:
                # edge record_ids from NUE, then fetch via the pruned records_fast
                # path (same masking/suppression, no full-view join cost).
                try:
                    ids = _rows(con, f"""SELECT record_id, dataset FROM read_parquet('{NUE}')
                        WHERE canonical_entity_id = ? LIMIT ?""",
                                [canonical_entity_id, room * 4])
                except Exception:
                    ids = None
                extra = []
                if ids:
                    ndss = sorted({r["dataset"] for r in ids if r.get("dataset")})
                    extra = _fetch_by_ids(con, [r["record_id"] for r in ids], room, ndss) or []
                for r in extra:
                    r["match_confidence"] = "name_unique"
                rows += extra
            n_unique = _rows(con, f"""SELECT count(*) n FROM read_parquet('{NUE}')
                WHERE canonical_entity_id = ?""", [canonical_entity_id])[0]["n"]
    # ID CROSS-WALK: other canonical entities that share a strong identifier
    # (registration number, SoS entity id, ...). Reported, never auto-merged.
    xwalk = []
    if os.path.exists(XWK):
        try:
            xwalk = _rows(con, f"""SELECT id_type, id_value, n_entities FROM read_parquet('{XWK}')
                WHERE canonical_entity_id = ? LIMIT 20""", [canonical_entity_id])
        except Exception:
            xwalk = []
    # entity_key(s) read ONCE from the primary records, shared by the #7 + #8 tiers.
    _ks = _entity_keys(con, _prim_ids, _prim_dss)
    # #8 probabilistic name+address links (calibrated Splink), labelled/reported only.
    # Surfaced in BOTH tiers (unlike name_unique): it's a cheap point-lookup on one small
    # edge file, lives in its OWN field (never mixed into `records`, so strong_id records
    # purity holds), and is the primary #8 value — hiding it behind tiers=all would make
    # it invisible to the MCP connector (which calls with the default strong_id).
    probable = _splink_links(con, _ks)
    # #7 external crosswalks + corporate hierarchy (GLEIF LEI/parent/subs + EDGAR CIK/ticker).
    external = _external_ids(con, _ks)
    owns = _owns_summary(con, canonical_entity_id)
    # B3 (2026-08-17): an NA name+address entity's deterministic bridge(s) to a strong-id
    # entity (shared normalized name+addr, exactly-1-strong group). Lets a local-business
    # NA id point at its SAM/UEI (or EIN) dossier. Additive field; [] for strong-id ids.
    bridged = _bridged_strong_ids(con, canonical_entity_id)
    return {"canonical_entity_id": canonical_entity_id, "record_count": len(rows),
            "shared_id_links": xwalk,
            "probable_same": probable,
            "external_ids": external,
            "bridged_strong_ids": bridged,
            "edge_tiers_returned": ("strong_id only" if tiers == "strong_id" else "all (labelled)"),
            "edge_counts": {"resolver_edges": n_primary, "name_unique_edges": n_unique,
                            "name_unique_attached": min(n_unique, EDGE_ATTACH_CAP),
                            "name_unique_truncated": n_unique > EDGE_ATTACH_CAP,
                            "probable_same": len(probable)},
            "total_edge_count": n_primary + n_unique,
            "sources": sorted({r["source_dataset"] for r in rows}),
            "datasets": sorted({r["dataset_type"] for r in rows}),
            "owns_parcel_count": owns["n_parcels"] if owns else 0,
            "owns_summary": owns,
            "records": rows,
            "tier_note": ("name_unique edges attach singleton records whose normalized name maps "
                          "to exactly ONE resolved entity. Anchors are tiered: strong_anchor "
                          "(UEI/CIK/FDIC) is preferred, resolved_anchor is used only where the "
                          "strong tier has no unique match; uniqueness is enforced within each "
                          "tier. They are labelled, not merged; pass tiers=strong_id to exclude "
                          "them entirely. probable_same lists OTHER businesses a calibrated "
                          "Splink model links to this one by fuzzy name+address above a match "
                          "probability (the cross-source links exact matching can't make); "
                          "labelled/reported only, never merged, and shown in BOTH tiers. "
                          "external_ids carries the entity's GLEIF LEI, SEC EDGAR CIK/tickers, "
                          "and its corporate PARENT + SUBSIDIARIES (GLEIF consolidation tree), "
                          "bridged only via name-unique external entities; reported, never merged."),
            "note": ("owns_parcel_count is the number of parcels this entity OWNS (assessor roll "
                     "resolved into the canonical graph); call entity_owns to list them" if owns
                     else "no owned parcels resolved to this entity")}

def get_record(record_id):
    con = _con()
    r = _rows(con, f"SELECT {SELECT} FROM records WHERE record_id = ?", [record_id])
    return r[0] if r else None

# The landing demo is the first thing a visitor sees; these are warmed at
# container start so the hero path is served from memory, not a cold index.
FEATURED_DEMO_QUERIES = ("BROOKLYN BREWERY", "REPUBLIC SERVICES OF FLORIDA",
                         "NEELAM CONSTRUCTION", "WELLS FARGO")
FEATURED_DEMO_PARCELS = ("4098390003",)


def warm_featured():
    """Populate the search cache for the featured demo queries. Best-effort:
    failures are logged and never block startup."""
    import time as _t
    done = {}
    for term in FEATURED_DEMO_QUERIES:
        for variant in {term, term.lower()}:      # widget sends lowercase
            try:
                t0 = _t.time()
                n = len(search(variant, limit=5))
                done[variant] = {"rows": n, "secs": round(_t.time() - t0, 2)}
            except Exception as ex:
                done[variant] = {"error": str(ex)[:80]}
    for pid in FEATURED_DEMO_PARCELS:
        try:
            t0 = _t.time()
            r = at_parcel(pid, limit=5)
            done[f"parcel:{pid}"] = {"records": r.get("record_count"), "secs": round(_t.time() - t0, 2)}
        except Exception as ex:
            done[f"parcel:{pid}"] = {"error": str(ex)[:80]}
    return done
