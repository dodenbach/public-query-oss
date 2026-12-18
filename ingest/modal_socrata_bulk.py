"""
Parameterized Socrata BULK full-depth loader, ON MODAL. Pulls a full Socrata dataset
(paginated SODA) and maps it to the unified 23-column CANON schema per a named spec,
writing a store-ready parquet to the Modal volume. The local driver copies it into
data/records/ (overwriting the partial-sample file for that dataset) and rebuilds.

This is the production full-depth mechanism for the mid-layer linking sources; adding
a state/city is a new SPEC entry, not new code. Reuses the same base()/entkey()
normalization + gates the connectors use. No new canonical types.

Run:  modal run ingest/modal_socrata_bulk.py::pull --spec co_sos
      modal run ingest/modal_socrata_bulk.py::pull --spec chi_license
Pull: modal volume get pq-federal-bulk soc_<spec>.parquet data/raw_federal_bulk/
"""
import modal

app = modal.App("socrata-bulk")
img = modal.Image.debian_slim().pip_install("duckdb==1.1.3")
vol = modal.Volume.from_name("pq-federal-bulk", create_if_missing=True)

MACROS = r"""
CREATE OR REPLACE MACRO collapse(x) AS regexp_replace(upper(trim(x)),'\s+',' ','g');
CREATE OR REPLACE MACRO stdsuf(x) AS regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(x,
  '\bAVENUE\b','AVE'),'\bSTREET\b','ST'),'\bBOULEVARD\b','BLVD'),'\bDRIVE\b','DR'),'\bROAD\b','RD'),'\bPLACE\b','PL'),'\bCOURT\b','CT'),'\bPARKWAY\b','PKWY'),'\bTERRACE\b','TER');
CREATE OR REPLACE MACRO base(x) AS coalesce(nullif(regexp_extract(stdsuf(collapse(x)),'^(.*\s(?:ST|AVE|AV|BLVD|DR|RD|PL|CT|LN|PKWY|TER|WAY|HWY|SQ|PLZ|CIR|XING|ROW|PATH|PT|TRL|WALK))(?:\s|$)',1),''),stdsuf(collapse(x)));
CREATE OR REPLACE MACRO entkey(x) AS regexp_replace(regexp_replace(collapse(x),'[.,]',''),'\b(LLC|L L C|INC|INCORPORATED|CORP|CORPORATION|CO|LP|LLP|LTD|COMPANY)\b$','');
-- Return a party name ONLY if it is clearly a BUSINESS (keeps persons out of the entity
-- index; recorder person names remain in attrs as property-record metadata, never indexed).
CREATE OR REPLACE MACRO bizname(x) AS CASE WHEN x IS NOT NULL AND regexp_matches(upper(x),
  '\b(LLC|L L C|INC|INCORPORATED|CORP|CORPORATION|CO|COMPANY|LP|LLP|LTD|TRUST|BANK|N A|ASSOCIATES?|PARTNERS|HOLDINGS|GROUP|ENTERPRISES|PROPERTIES|REALTY|CAPITAL|FUND|DEVELOPMENT|HOMES|BUILDERS)\b') THEN collapse(x) END;
"""

# each spec: domain, dataset id, fields to extract, and a SELECT producing the 23 CANON
# columns from a projected table `r` (fields extracted via json_extract_string -> robust,
# no schema inference at scale).
SPECS = {
 "co_sos": dict(domain="data.colorado.gov", dataset="4ykn-tg5h",
   fields=["entityid","entityname","entitytype","entityformdate","principaladdress1",
           "principalcity","principalstate","entitystatus","jurisdictonofformation"], select="""
   SELECT 'state_sos:CO:'||r.entityid record_id, 'state_sos:CO' dataset, 'business_entity' dataset_type,
     'Colorado (SoS)' jurisdiction, 'entity' key_type,
     collapse(coalesce(r.entitytype,'BUSINESS ENTITY'))||' — '||collapse(r.entityname) title,
     TRY_CAST(r.entityformdate AS DATE) event_date,
     collapse(trim(coalesce(r.principaladdress1,'')||' '||coalesce(r.principalcity,''))) address,
     base(trim(coalesce(r.principaladdress1,'')||' '||coalesce(r.principalcity,''))) address_base,
     NULL parcel, NULL::DOUBLE lat, NULL::DOUBLE lon,
     collapse(r.entityname) entity_name, entkey(r.entityname) entity_key,
     collapse(r.entitystatus) status, NULL::DOUBLE amount,
     json_object('reg_number',r.entityid,'entity_type',r.entitytype,'status',r.entitystatus,
                 'formation_jurisdiction',r.jurisdictonofformation,'state',r.principalstate) attributes,
     'CO_sos' source_dataset, 'https://data.colorado.gov/d/4ykn-tg5h' source_url,
     'Colorado Department of State (CDOS)' source_license,
     CASE WHEN r.principaladdress1 IS NOT NULL THEN 'entity+registered_address' ELSE 'entity_name' END provenance,
     CASE WHEN r.principaladdress1 IS NOT NULL THEN 0.9 ELSE 0.8 END confidence
   FROM raw r WHERE r.entityname IS NOT NULL AND trim(r.entityname)<>''""",
   outfile="sos_CO.parquet"),
 "chi_license": dict(domain="data.cityofchicago.org", dataset="r5kz-chrr",
   fields=["id","legal_name","doing_business_as_name","license_description","date_issued",
           "address","latitude","longitude","license_status","license_number","business_activity"], select="""
   SELECT 'chi_bizlic:'||r.id record_id, 'chi_business_licenses' dataset, 'business_license' dataset_type,
     'Chicago, IL' jurisdiction, 'entity' key_type,
     collapse(coalesce(r.doing_business_as_name,r.legal_name))||' — '||coalesce(collapse(r.license_description),'LICENSE') title,
     TRY_CAST(r.date_issued AS DATE) event_date,
     collapse(r.address) address, base(r.address) address_base,
     NULL parcel, TRY_CAST(r.latitude AS DOUBLE) lat, TRY_CAST(r.longitude AS DOUBLE) lon,
     collapse(r.legal_name) entity_name, entkey(r.legal_name) entity_key,
     collapse(r.license_status) status, NULL::DOUBLE amount,
     json_object('license_number',r.license_number,'license_description',r.license_description,
                 'dba',r.doing_business_as_name,'business_activity',r.business_activity) attributes,
     'r5kz-chrr' source_dataset, 'https://data.cityofchicago.org/d/r5kz-chrr' source_url,
     'City of Chicago (public open data)' source_license,
     'entity_name' provenance, 0.9 confidence
   FROM raw r WHERE r.legal_name IS NOT NULL AND trim(r.legal_name)<>''""",
   outfile="chi_bizlic.parquet"),
 "ny_sos": dict(domain="data.ny.gov", dataset="n9v6-gdp6",
   fields=["dos_id","current_entity_name","entity_type","initial_dos_filing_date","county",
           "jurisdiction","dos_process_address_1","dos_process_city"], select="""
   SELECT 'state_sos:NY:'||r.dos_id record_id, 'state_sos:NY' dataset, 'business_entity' dataset_type,
     'New York (SoS)' jurisdiction, 'entity' key_type,
     collapse(coalesce(r.entity_type,'BUSINESS ENTITY'))||' — '||collapse(r.current_entity_name) title,
     TRY_CAST(r.initial_dos_filing_date AS DATE) event_date,
     collapse(trim(coalesce(r.dos_process_address_1,'')||' '||coalesce(r.dos_process_city,''))) address,
     base(trim(coalesce(r.dos_process_address_1,'')||' '||coalesce(r.dos_process_city,''))) address_base,
     NULL parcel, NULL::DOUBLE lat, NULL::DOUBLE lon,
     collapse(r.current_entity_name) entity_name, entkey(r.current_entity_name) entity_key,
     'ACTIVE' status, NULL::DOUBLE amount,
     json_object('reg_number',r.dos_id,'entity_type',r.entity_type,'status','Active',
                 'formation_jurisdiction',r.jurisdiction,'county',r.county) attributes,
     'NY_sos' source_dataset, 'https://data.ny.gov/d/n9v6-gdp6' source_url,
     'New York State Department of State, Division of Corporations' source_license,
     CASE WHEN r.dos_process_address_1 IS NOT NULL THEN 'entity+registered_address' ELSE 'entity_name' END provenance,
     CASE WHEN r.dos_process_address_1 IS NOT NULL THEN 0.9 ELSE 0.8 END confidence
   FROM raw r WHERE r.current_entity_name IS NOT NULL AND trim(r.current_entity_name)<>''""",
   outfile="sos_NY.parquet"),
 "pa_sos": dict(domain="data.pa.gov", dataset="xvd7-5r2c",
   fields=["filing_number","business_name","address_line1","city","state","zip",
           "typeofbusinessregistration","creationdate","shortcountyname"], select="""
   SELECT 'state_sos:PA:'||r.filing_number record_id, 'state_sos:PA' dataset, 'business_entity' dataset_type,
     'Pennsylvania (SoS)' jurisdiction, 'entity' key_type,
     collapse(coalesce(r.typeofbusinessregistration,'BUSINESS ENTITY'))||' — '||collapse(r.business_name) title,
     TRY_CAST(r.creationdate AS DATE) event_date,
     collapse(trim(coalesce(r.address_line1,'')||' '||coalesce(r.city,''))) address,
     base(trim(coalesce(r.address_line1,'')||' '||coalesce(r.city,''))) address_base,
     NULL parcel, NULL::DOUBLE lat, NULL::DOUBLE lon,
     collapse(r.business_name) entity_name, entkey(r.business_name) entity_key,
     NULL status, NULL::DOUBLE amount,
     json_object('reg_number',r.filing_number,'entity_type',r.typeofbusinessregistration,
                 'county',r.shortcountyname,'state',r.state) attributes,
     'PA_sos' source_dataset, 'https://data.pa.gov/d/xvd7-5r2c' source_url,
     'Pennsylvania Department of State' source_license,
     CASE WHEN r.address_line1 IS NOT NULL THEN 'entity+registered_address' ELSE 'entity_name' END provenance,
     CASE WHEN r.address_line1 IS NOT NULL THEN 0.9 ELSE 0.8 END confidence
   FROM raw r WHERE r.business_name IS NOT NULL AND trim(r.business_name)<>''
   QUALIFY row_number() OVER (PARTITION BY r.filing_number ORDER BY 1)=1""",
   outfile="sos_PA.parquet"),
 "or_sos": dict(domain="data.oregon.gov", dataset="tckn-sxa6",
   fields=["registry_number","business_name","entity_type","registry_date","address",
           "city","state","zip","jurisdiction"], select="""
   SELECT 'state_sos:OR:'||r.registry_number record_id, 'state_sos:OR' dataset, 'business_entity' dataset_type,
     'Oregon (SoS)' jurisdiction, 'entity' key_type,
     collapse(coalesce(r.entity_type,'BUSINESS ENTITY'))||' — '||collapse(r.business_name) title,
     TRY_CAST(r.registry_date AS DATE) event_date,
     collapse(trim(coalesce(r.address,'')||' '||coalesce(r.city,''))) address,
     base(trim(coalesce(r.address,'')||' '||coalesce(r.city,''))) address_base,
     NULL parcel, NULL::DOUBLE lat, NULL::DOUBLE lon,
     collapse(r.business_name) entity_name, entkey(r.business_name) entity_key,
     'ACTIVE' status, NULL::DOUBLE amount,
     json_object('reg_number',r.registry_number,'entity_type',r.entity_type,'status','Active',
                 'formation_jurisdiction',r.jurisdiction,'state',r.state) attributes,
     'OR_sos' source_dataset, 'https://data.oregon.gov/d/tckn-sxa6' source_url,
     'Oregon Secretary of State, Corporation Division' source_license,
     CASE WHEN r.address IS NOT NULL THEN 'entity+registered_address' ELSE 'entity_name' END provenance,
     CASE WHEN r.address IS NOT NULL THEN 0.9 ELSE 0.8 END confidence
   FROM raw r WHERE r.business_name IS NOT NULL AND trim(r.business_name)<>''
   QUALIFY row_number() OVER (PARTITION BY r.registry_number ORDER BY 1)=1""",
   outfile="sos_OR.parquet"),
 # ---- ENRICH-THE-CORE Part 2: broaden the entity base (verified 2026-07-29) ----
 "hi_sos": dict(domain="data.honolulu.gov", dataset="9k54-ztb8",
   # PERSON-LEVEL EXCLUSION AT INGEST: agent_name / agent_address are the
   # registered agent — routinely a natural person ("AKIRA KAWABATA") — so those
   # columns are never read, rather than relying on serve-time masking.
   fields=["fileno","name","master_name","business_type","status","purpose",
           "place_incorporated","registration_date","mailing_address","rectype"], select="""
   SELECT 'state_sos:HI:'||r.fileno record_id, 'state_sos:HI' dataset, 'business_entity' dataset_type,
     'Hawaii (DCCA)' jurisdiction, 'entity' key_type,
     collapse(coalesce(r.business_type,'BUSINESS ENTITY'))||' — '||collapse(r.name) title,
     CAST(try_strptime(r.registration_date, '%d-%b-%y') AS DATE) event_date,
     collapse(regexp_replace(coalesce(r.mailing_address,''), '[\\t\\n\\r]+', ' ', 'g')) address,
     base(regexp_replace(coalesce(r.mailing_address,''), '[\\t\\n\\r]+', ' ', 'g')) address_base,
     NULL parcel, NULL::DOUBLE lat, NULL::DOUBLE lon,
     collapse(r.name) entity_name, entkey(r.name) entity_key,
     collapse(r.status) status, NULL::DOUBLE amount,
     json_object('reg_number',r.fileno,'entity_type',r.business_type,'status',r.status,
                 'place_incorporated',r.place_incorporated,'purpose',r.purpose,
                 'master_name',r.master_name,'state','HI') attributes,
     'HI_DCCA' source_dataset, 'https://data.honolulu.gov/d/9k54-ztb8' source_url,
     'State of Hawaii DCCA business registrations (public record)' source_license,
     CASE WHEN r.mailing_address IS NOT NULL THEN 'entity+registered_address' ELSE 'entity_name' END provenance,
     CASE WHEN r.mailing_address IS NOT NULL THEN 0.9 ELSE 0.8 END confidence
   FROM raw r WHERE r.name IS NOT NULL AND trim(r.name)<>'' AND coalesce(r.rectype,'Entity')='Entity'
   QUALIFY row_number() OVER (PARTITION BY r.fileno ORDER BY 1)=1""",
   outfile="sos_HI.parquet"),
 "tx_biz": dict(domain="data.texas.gov", dataset="9cir-efmm",
   fields=["taxpayer_number","taxpayer_name","taxpayer_organizational_type","taxpayer_address",
           "taxpayer_city","taxpayer_state","taxpayer_zip","right_to_transact_business_code",
           "responsibility_beginning_date"], select="""
   SELECT 'state_sos:TX:'||r.taxpayer_number record_id, 'state_sos:TX' dataset, 'business_entity' dataset_type,
     'Texas (Comptroller)' jurisdiction, 'entity' key_type,
     collapse(coalesce(r.taxpayer_organizational_type,'BUSINESS ENTITY'))||' — '||collapse(r.taxpayer_name) title,
     TRY_CAST(r.responsibility_beginning_date AS DATE) event_date,
     collapse(trim(coalesce(r.taxpayer_address,'')||' '||coalesce(r.taxpayer_city,''))) address,
     base(trim(coalesce(r.taxpayer_address,'')||' '||coalesce(r.taxpayer_city,''))) address_base,
     NULL parcel, NULL::DOUBLE lat, NULL::DOUBLE lon,
     collapse(r.taxpayer_name) entity_name, entkey(r.taxpayer_name) entity_key,
     CASE WHEN r.right_to_transact_business_code='A' THEN 'ACTIVE' ELSE collapse(r.right_to_transact_business_code) END status, NULL::DOUBLE amount,
     json_object('reg_number',r.taxpayer_number,'entity_type',r.taxpayer_organizational_type,
                 'right_to_transact',r.right_to_transact_business_code,'state',r.taxpayer_state,'zip',r.taxpayer_zip) attributes,
     'TX_franchise' source_dataset, 'https://data.texas.gov/d/9cir-efmm' source_url,
     'Texas Comptroller of Public Accounts (Active Franchise Taxpayers)' source_license,
     CASE WHEN r.taxpayer_address IS NOT NULL THEN 'entity+registered_address' ELSE 'entity_name' END provenance,
     CASE WHEN r.taxpayer_address IS NOT NULL THEN 0.9 ELSE 0.8 END confidence
   FROM raw r WHERE r.taxpayer_name IS NOT NULL AND trim(r.taxpayer_name)<>''
   QUALIFY row_number() OVER (PARTITION BY r.taxpayer_number ORDER BY 1)=1""",
   outfile="sos_TX.parquet"),
 # City business registrations include SOLE PROPRIETORS (person names) -> business-token
 # gate keeps only clearly-business names in the entity index (person-level exclusion).
 "la_biz": dict(domain="data.lacity.org", dataset="6rrh-rzua",
   fields=["location_account","business_name","street_address","city","zip_code","naics",
           "primary_naics_description","location_start_date"], select="""
   SELECT 'city_biz:LA:'||r.location_account record_id, 'la_business_registrations' dataset, 'business_license' dataset_type,
     'Los Angeles, CA' jurisdiction, 'entity' key_type,
     collapse(r.business_name)||' — BUSINESS REGISTRATION' title,
     TRY_CAST(r.location_start_date AS DATE) event_date,
     collapse(trim(coalesce(r.street_address,'')||' '||coalesce(r.city,''))) address,
     base(trim(coalesce(r.street_address,'')||' '||coalesce(r.city,''))) address_base,
     NULL parcel, NULL::DOUBLE lat, NULL::DOUBLE lon,
     collapse(r.business_name) entity_name, entkey(r.business_name) entity_key,
     'ACTIVE' status, NULL::DOUBLE amount,
     json_object('account',r.location_account,'naics',r.naics,'naics_description',r.primary_naics_description,'zip',r.zip_code) attributes,
     '6rrh-rzua' source_dataset, 'https://data.lacity.org/d/6rrh-rzua' source_url,
     'City of Los Angeles Office of Finance (active business registrations)' source_license,
     CASE WHEN r.street_address IS NOT NULL THEN 'entity+address' ELSE 'entity_name' END provenance,
     CASE WHEN r.street_address IS NOT NULL THEN 0.9 ELSE 0.8 END confidence
   FROM raw r WHERE r.business_name IS NOT NULL AND trim(r.business_name)<>''
     AND regexp_matches(upper(r.business_name),'\\b(LLC|L L C|INC|INCORPORATED|CORP|CORPORATION|CO|COMPANY|LP|LLP|LTD|TRUST|BANK|N A|ASSOCIATES?|PARTNERS|HOLDINGS|GROUP|ENTERPRISES|PROPERTIES|REALTY|CAPITAL|FUND|SERVICES|SYSTEMS|SOLUTIONS|MANAGEMENT|CONSULTING|INTERNATIONAL)\\b')
   QUALIFY row_number() OVER (PARTITION BY r.location_account ORDER BY 1)=1""",
   outfile="la_bizreg.parquet"),
 "sf_biz": dict(domain="data.sfgov.org", dataset="g8m3-pdis",
   fields=["uniqueid","ownership_name","dba_name","full_business_address","city","state",
           "business_zip","dba_start_date","location_start_date"], select="""
   SELECT 'city_biz:SF:'||r.uniqueid record_id, 'sf_business_registrations' dataset, 'business_license' dataset_type,
     'San Francisco, CA' jurisdiction, 'entity' key_type,
     collapse(coalesce(r.dba_name,r.ownership_name))||' — BUSINESS REGISTRATION' title,
     TRY_CAST(coalesce(r.dba_start_date,r.location_start_date) AS DATE) event_date,
     collapse(r.full_business_address) address, base(r.full_business_address) address_base,
     NULL parcel, NULL::DOUBLE lat, NULL::DOUBLE lon,
     collapse(r.ownership_name) entity_name, entkey(r.ownership_name) entity_key,
     'ACTIVE' status, NULL::DOUBLE amount,
     json_object('uniqueid',r.uniqueid,'dba',r.dba_name,'zip',r.business_zip,'state',r.state) attributes,
     'g8m3-pdis' source_dataset, 'https://data.sfgov.org/d/g8m3-pdis' source_url,
     'City and County of San Francisco Treasurer & Tax Collector (registered businesses)' source_license,
     CASE WHEN r.full_business_address IS NOT NULL THEN 'entity+address' ELSE 'entity_name' END provenance,
     CASE WHEN r.full_business_address IS NOT NULL THEN 0.9 ELSE 0.8 END confidence
   FROM raw r WHERE r.ownership_name IS NOT NULL AND trim(r.ownership_name)<>''
     AND regexp_matches(upper(r.ownership_name),'\\b(LLC|L L C|INC|INCORPORATED|CORP|CORPORATION|CO|COMPANY|LP|LLP|LTD|TRUST|BANK|N A|ASSOCIATES?|PARTNERS|HOLDINGS|GROUP|ENTERPRISES|PROPERTIES|REALTY|CAPITAL|FUND|SERVICES|SYSTEMS|SOLUTIONS|MANAGEMENT|CONSULTING|INTERNATIONAL)\\b')
   QUALIFY row_number() OVER (PARTITION BY r.uniqueid ORDER BY 1)=1""",
   outfile="sf_bizreg.parquet"),
 # ---- ENRICH-THE-CORE Part 3: broaden the PROPERTY base (recorder, full-depth) ----
 # Real property transactions + liens, official source-of-record, dated. Business
 # parties -> entity (bizname gate); person names stay in attrs (property-record
 # metadata), never a person index. Sales attach by parcel-key (Cook pin) or geometry
 # (lat/lon) / address; UCC liens are business-debtor entity records.
 "cook_sales": dict(domain="datacatalog.cookcountyil.gov", dataset="wvhk-k5uv",
   fields=["row_id","pin","sale_date","sale_price","deed_type","buyer_name","seller_name","doc_no"], select="""
   SELECT 'recorder:cook_sales:'||r.row_id record_id, 'recorder:cook_sales' dataset, 'property_transaction' dataset_type,
     'Cook County, IL' jurisdiction,
     CASE WHEN coalesce(bizname(r.buyer_name),bizname(r.seller_name)) IS NOT NULL THEN 'entity' ELSE 'place' END key_type,
     'RECORDED PROPERTY SALE'||coalesce(' — '||coalesce(bizname(r.buyer_name),bizname(r.seller_name)),'') title,
     TRY_CAST(r.sale_date AS DATE) event_date, NULL address, NULL address_base,
     r.pin parcel, NULL::DOUBLE lat, NULL::DOUBLE lon,
     coalesce(bizname(r.buyer_name),bizname(r.seller_name)) entity_name,
     entkey(coalesce(bizname(r.buyer_name),bizname(r.seller_name))) entity_key,
     collapse(r.deed_type) status, TRY_CAST(r.sale_price AS DOUBLE) amount,
     json_object('pin',r.pin,'doc_no',r.doc_no,'deed_type',r.deed_type,'buyer',r.buyer_name,'seller',r.seller_name,'sale_price',r.sale_price) attributes,
     'wvhk-k5uv' source_dataset, 'https://datacatalog.cookcountyil.gov/d/wvhk-k5uv' source_url,
     'Cook County Assessor (public property sales, PIN-keyed)' source_license,
     CASE WHEN r.pin IS NOT NULL THEN 'property_record(parcel-key)' ELSE 'property_record' END provenance,
     0.9 confidence
   FROM raw r WHERE r.pin IS NOT NULL AND TRY_CAST(r.sale_price AS DOUBLE) > 10000
   QUALIFY row_number() OVER (PARTITION BY r.row_id ORDER BY 1)=1""",
   outfile="rec_cook_sales.parquet"),
 "ct_sales": dict(domain="data.ct.gov", dataset="5mzw-sjtu",
   fields=["serialnumber","listyear","daterecorded","address","town","saleamount","propertytype","assessedvalue","residentialtype"], select="""
   SELECT 'recorder:ct_sales:'||r.serialnumber||'-'||r.listyear||'-'||CAST(row_number() OVER (PARTITION BY r.serialnumber, r.listyear ORDER BY r.town, r.address, r.saleamount) AS VARCHAR) record_id,
     'recorder:ct_sales' dataset, 'property_transaction' dataset_type,
     'Connecticut (statewide)' jurisdiction, 'place' key_type,
     'RECORDED REAL ESTATE SALE — '||collapse(coalesce(r.address,r.town)) title,
     TRY_CAST(r.daterecorded AS DATE) event_date,
     collapse(trim(coalesce(r.address,'')||' '||coalesce(r.town,''))) address,
     base(trim(coalesce(r.address,'')||' '||coalesce(r.town,''))) address_base,
     NULL parcel, NULL::DOUBLE lat, NULL::DOUBLE lon,
     NULL entity_name, NULL entity_key,
     collapse(r.propertytype) status, TRY_CAST(r.saleamount AS DOUBLE) amount,
     json_object('town',r.town,'sale_amount',r.saleamount,'assessed_value',r.assessedvalue,'property_type',r.propertytype,'residential_type',r.residentialtype,'list_year',r.listyear) attributes,
     '5mzw-sjtu' source_dataset, 'https://data.ct.gov/d/5mzw-sjtu' source_url,
     'Connecticut Office of Policy and Management (public real estate sales)' source_license,
     'property_record' provenance, 0.9 confidence
   FROM raw r WHERE r.address IS NOT NULL AND TRY_CAST(r.saleamount AS DOUBLE) > 1000""",
   outfile="rec_ct_sales.parquet"),
 "nyc_sales": dict(domain="data.cityofnewyork.us", dataset="w2pb-icbu",
   fields=["bbl","address","sale_date","sale_price","borough","building_class_category","zip_code","latitude","longitude","neighborhood"], select="""
   SELECT 'recorder:nyc_sales:'||r.bbl||'-'||replace(substr(r.sale_date,1,10),'-','')||'-'||CAST(row_number() OVER (PARTITION BY r.bbl, substr(r.sale_date,1,10) ORDER BY r.sale_price DESC) AS VARCHAR) record_id,
     'recorder:nyc_sales' dataset, 'property_transaction' dataset_type,
     'New York City, NY' jurisdiction, 'place' key_type,
     'RECORDED PROPERTY SALE — '||collapse(r.address) title,
     TRY_CAST(substr(r.sale_date,1,10) AS DATE) event_date,
     collapse(r.address) address, base(r.address) address_base,
     NULL parcel, TRY_CAST(r.latitude AS DOUBLE) lat, TRY_CAST(r.longitude AS DOUBLE) lon,
     NULL entity_name, NULL entity_key,
     collapse(r.building_class_category) status, TRY_CAST(r.sale_price AS DOUBLE) amount,
     json_object('bbl',r.bbl,'borough',r.borough,'building_class',r.building_class_category,'zip',r.zip_code,'neighborhood',r.neighborhood) attributes,
     'w2pb-icbu' source_dataset, 'https://data.cityofnewyork.us/d/w2pb-icbu' source_url,
     'NYC Department of Finance (Annualized Calendar Sales)' source_license,
     CASE WHEN r.latitude IS NOT NULL THEN 'property_record(geo)' ELSE 'property_record' END provenance, 0.9 confidence
   FROM raw r WHERE r.address IS NOT NULL AND TRY_CAST(r.sale_price AS DOUBLE) >= 1000""",
   outfile="rec_nyc_sales.parquet"),
 "co_ucc": dict(domain="data.colorado.gov", dataset="8upq-58vz",
   fields=["fileid","debtorid","organizationname","address1","city","state","zipcode","actiontype","recordstatus","recordstatuscode"], select="""
   SELECT 'recorder:co_ucc:'||r.fileid||'-'||r.debtorid record_id, 'recorder:co_ucc' dataset, 'lien' dataset_type,
     'Colorado (statewide)' jurisdiction, 'entity' key_type,
     'UCC LIEN — DEBTOR '||collapse(r.organizationname) title,
     NULL event_date,
     collapse(trim(coalesce(r.address1,'')||' '||coalesce(r.city,''))) address,
     base(trim(coalesce(r.address1,'')||' '||coalesce(r.city,''))) address_base,
     NULL parcel, NULL::DOUBLE lat, NULL::DOUBLE lon,
     collapse(r.organizationname) entity_name, entkey(r.organizationname) entity_key,
     collapse(r.recordstatus) status, NULL::DOUBLE amount,
     json_object('debtor',r.organizationname,'action',r.actiontype,'record_status',r.recordstatus,'file_id',r.fileid,'state',r.state) attributes,
     '8upq-58vz' source_dataset, 'https://data.colorado.gov/d/8upq-58vz' source_url,
     'Colorado Department of State (public UCC filings)' source_license,
     CASE WHEN r.address1 IS NOT NULL THEN 'business_party+address' ELSE 'business_party' END provenance, 0.85 confidence
   FROM raw r WHERE r.organizationname IS NOT NULL AND trim(r.organizationname)<>'' AND r.recordstatuscode='A'
   QUALIFY row_number() OVER (PARTITION BY r.fileid, r.debtorid ORDER BY 1)=1""",
   outfile="rec_co_ucc.parquet"),
 "ct_ucc": dict(domain="data.ct.gov", dataset="xfev-8smz",
   fields=["id_ucc_flng_nbr","id_lien_flng_nbr","debtor_nm_bus","debtor_ad_str1","debtor_ad_city","dt_accept","lien_status","cd_flng_type","sec_party_nm_bus"], select="""
   SELECT 'recorder:ct_ucc:'||coalesce(r.id_lien_flng_nbr,r.id_ucc_flng_nbr)||'-'||CAST(row_number() OVER (PARTITION BY coalesce(r.id_lien_flng_nbr,r.id_ucc_flng_nbr) ORDER BY r.debtor_nm_bus) AS VARCHAR) record_id,
     'recorder:ct_ucc' dataset, 'lien' dataset_type, 'Connecticut (statewide)' jurisdiction, 'entity' key_type,
     'UCC LIEN — DEBTOR '||collapse(r.debtor_nm_bus) title,
     TRY_CAST(r.dt_accept AS DATE) event_date,
     collapse(trim(coalesce(r.debtor_ad_str1,'')||' '||coalesce(r.debtor_ad_city,''))) address,
     base(trim(coalesce(r.debtor_ad_str1,'')||' '||coalesce(r.debtor_ad_city,''))) address_base,
     NULL parcel, NULL::DOUBLE lat, NULL::DOUBLE lon,
     collapse(r.debtor_nm_bus) entity_name, entkey(r.debtor_nm_bus) entity_key,
     collapse(r.lien_status) status, NULL::DOUBLE amount,
     json_object('debtor',r.debtor_nm_bus,'secured_party',r.sec_party_nm_bus,'filing_type',r.cd_flng_type,'filing_number',r.id_ucc_flng_nbr,'lien_status',r.lien_status) attributes,
     'xfev-8smz' source_dataset, 'https://data.ct.gov/d/xfev-8smz' source_url,
     'Connecticut Secretary of the State (public UCC lien filings)' source_license,
     CASE WHEN r.debtor_ad_str1 IS NOT NULL THEN 'business_party+address' ELSE 'business_party' END provenance, 0.85 confidence
   FROM raw r WHERE r.debtor_nm_bus IS NOT NULL AND trim(r.debtor_nm_bus)<>''""",
   outfile="rec_ct_ucc.parquet"),
 # ---- BUILDING PERMITS (verified 2026-07-31): dated parcel events + contractor entities ----
 "nyc_permits": dict(domain="data.cityofnewyork.us", dataset="ipu4-2q9a",
   fields=["job__","job_doc___","borough","block","lot","house__","street_name","zip_code",
           "issuance_date","permit_type","permit_status","work_type","permittee_s_business_name",
           "permittee_s_license_type","owner_s_business_name"], select="""
   SELECT 'permit:NYC:'||r.job__||'-'||coalesce(r.job_doc___,'1')||'-'||CAST(row_number() OVER (PARTITION BY r.job__, r.job_doc___ ORDER BY r.issuance_date) AS VARCHAR) record_id,
     'nyc_building_permits' dataset, 'building_permit' dataset_type,
     'New York City, NY' jurisdiction,
     CASE WHEN bizname(r.permittee_s_business_name) IS NOT NULL THEN 'entity' ELSE 'place' END key_type,
     'BUILDING PERMIT ('||coalesce(r.permit_type,'')||') — '||collapse(trim(coalesce(r.house__,'')||' '||coalesce(r.street_name,''))) title,
     CAST(try_strptime(substr(r.issuance_date,1,10),'%m/%d/%Y') AS DATE) event_date,  -- NYC DOB dates are MM/DD/YYYY; try_strptime NULLs malformed values
     collapse(trim(coalesce(r.house__,'')||' '||coalesce(r.street_name,''))) address,
     base(trim(coalesce(r.house__,'')||' '||coalesce(r.street_name,''))) address_base,
     CASE WHEN r.block IS NOT NULL AND r.lot IS NOT NULL THEN
       (CASE upper(r.borough) WHEN 'MANHATTAN' THEN '1' WHEN 'BRONX' THEN '2' WHEN 'BROOKLYN' THEN '3'
             WHEN 'QUEENS' THEN '4' WHEN 'STATEN ISLAND' THEN '5' END)||lpad(r.block,5,'0')||lpad(r.lot,4,'0') END parcel,
     NULL::DOUBLE lat, NULL::DOUBLE lon,
     bizname(r.permittee_s_business_name) entity_name, entkey(bizname(r.permittee_s_business_name)) entity_key,
     collapse(r.permit_status) status, NULL::DOUBLE amount,
     json_object('permit_type',r.permit_type,'work_type',r.work_type,'contractor',r.permittee_s_business_name,
                 'license_type',r.permittee_s_license_type,'owner_business',r.owner_s_business_name,
                 'job',r.job__,'zip',r.zip_code) attributes,
     'ipu4-2q9a' source_dataset, 'https://data.cityofnewyork.us/d/ipu4-2q9a' source_url,
     'NYC Dept of Buildings (permit issuance)' source_license,
     CASE WHEN r.block IS NOT NULL THEN 'permit(parcel-key)' ELSE 'permit' END provenance, 0.9 confidence
   FROM raw r WHERE r.issuance_date IS NOT NULL""",
   outfile="rec_nyc_permits.parquet"),
 "chi_permits_full": dict(domain="data.cityofchicago.org", dataset="ydr8-5enu",
   fields=["id","permit_","permit_type","issue_date","street_number","street_direction","street_name",
           "work_description","reported_cost","latitude","longitude","contact_1_type","contact_1_name"], select="""
   SELECT 'permit:CHI:'||r.id record_id, 'chi_building_permits' dataset, 'building_permit' dataset_type,
     'Chicago, IL' jurisdiction,
     CASE WHEN r.contact_1_type LIKE '%CONTRACTOR%' AND bizname(r.contact_1_name) IS NOT NULL THEN 'entity' ELSE 'place' END key_type,
     'BUILDING PERMIT ('||coalesce(r.permit_type,'')||') — '||collapse(trim(coalesce(r.street_number,'')||' '||coalesce(r.street_direction,'')||' '||coalesce(r.street_name,''))) title,
     TRY_CAST(substr(r.issue_date,1,10) AS DATE) event_date,
     collapse(trim(coalesce(r.street_number,'')||' '||coalesce(r.street_direction,'')||' '||coalesce(r.street_name,'')||' CHICAGO')) address,
     base(trim(coalesce(r.street_number,'')||' '||coalesce(r.street_direction,'')||' '||coalesce(r.street_name,'')||' CHICAGO')) address_base,
     NULL parcel, TRY_CAST(r.latitude AS DOUBLE) lat, TRY_CAST(r.longitude AS DOUBLE) lon,
     CASE WHEN r.contact_1_type LIKE '%CONTRACTOR%' THEN bizname(r.contact_1_name) END entity_name,
     entkey(CASE WHEN r.contact_1_type LIKE '%CONTRACTOR%' THEN bizname(r.contact_1_name) END) entity_key,
     NULL status, TRY_CAST(r.reported_cost AS DOUBLE) amount,
     json_object('permit_type',r.permit_type,'permit_no',r.permit_,'work',substr(r.work_description,1,140),
                 'contractor',CASE WHEN r.contact_1_type LIKE '%CONTRACTOR%' THEN r.contact_1_name END,
                 'reported_cost',r.reported_cost) attributes,
     'ydr8-5enu' source_dataset, 'https://data.cityofchicago.org/d/ydr8-5enu' source_url,
     'City of Chicago (building permits; commercial use w/ attribution)' source_license,
     CASE WHEN r.latitude IS NOT NULL THEN 'permit(geo)' ELSE 'permit' END provenance, 0.9 confidence
   FROM raw r WHERE r.issue_date IS NOT NULL
   QUALIFY row_number() OVER (PARTITION BY r.id ORDER BY 1)=1""",
   outfile="rec_chi_permits.parquet"),
 "sf_permits": dict(domain="data.sfgov.org", dataset="i98e-djp9",
   fields=["permit_number","permit_type_definition","description","status","block","lot",
           "street_number","street_name","street_suffix","zipcode","issued_date","filed_date","estimated_cost"], select="""
   SELECT 'permit:SF:'||r.permit_number||'-'||CAST(row_number() OVER (PARTITION BY r.permit_number ORDER BY r.issued_date) AS VARCHAR) record_id,
     'sf_building_permits' dataset, 'building_permit' dataset_type,
     'San Francisco, CA' jurisdiction, 'place' key_type,
     'BUILDING PERMIT ('||coalesce(r.permit_type_definition,'')||') — '||collapse(trim(coalesce(r.street_number,'')||' '||coalesce(r.street_name,'')||' '||coalesce(r.street_suffix,''))) title,
     TRY_CAST(substr(coalesce(r.issued_date,r.filed_date),1,10) AS DATE) event_date,
     collapse(trim(coalesce(r.street_number,'')||' '||coalesce(r.street_name,'')||' '||coalesce(r.street_suffix,'')||' SAN FRANCISCO')) address,
     base(trim(coalesce(r.street_number,'')||' '||coalesce(r.street_name,'')||' '||coalesce(r.street_suffix,'')||' SAN FRANCISCO')) address_base,
     CASE WHEN r.block IS NOT NULL AND r.lot IS NOT NULL THEN r.block||r.lot END parcel,
     NULL::DOUBLE lat, NULL::DOUBLE lon,
     NULL entity_name, NULL entity_key,
     collapse(r.status) status, TRY_CAST(r.estimated_cost AS DOUBLE) amount,
     json_object('permit_type',r.permit_type_definition,'work',substr(r.description,1,140),
                 'block_lot',r.block||'/'||r.lot,'zip',r.zipcode,'filed',r.filed_date) attributes,
     'i98e-djp9' source_dataset, 'https://data.sfgov.org/d/i98e-djp9' source_url,
     'City and County of San Francisco DBI (building permits, PDDL)' source_license,
     CASE WHEN r.block IS NOT NULL THEN 'permit(parcel-key)' ELSE 'permit' END provenance, 0.9 confidence
   FROM raw r WHERE coalesce(r.issued_date, r.filed_date) IS NOT NULL""",
   outfile="rec_sf_permits.parquet"),
 # ---- COVERAGE pass 2 (verified 2026-07-31) ----
 "ct_sos": dict(domain="data.ct.gov", dataset="n7gp-d28j",
   fields=["id","accountnumber","name","status","date_registration","mailing_address"], select="""
   SELECT 'state_sos:CT:'||coalesce(r.accountnumber,r.id) record_id, 'state_sos:CT' dataset, 'business_entity' dataset_type,
     'Connecticut (SoS)' jurisdiction, 'entity' key_type,
     'BUSINESS ENTITY — '||collapse(r.name) title,
     TRY_CAST(substr(r.date_registration,1,10) AS DATE) event_date,
     collapse(r.mailing_address) address, base(r.mailing_address) address_base,
     NULL parcel, NULL::DOUBLE lat, NULL::DOUBLE lon,
     collapse(r.name) entity_name, entkey(r.name) entity_key,
     collapse(r.status) status, NULL::DOUBLE amount,
     json_object('account',r.accountnumber,'status',r.status,'registered',r.date_registration) attributes,
     'n7gp-d28j' source_dataset, 'https://data.ct.gov/d/n7gp-d28j' source_url,
     'Connecticut Business Registry - Business Master (SOTS via data.ct.gov)' source_license,
     CASE WHEN r.mailing_address IS NOT NULL THEN 'entity+registered_address' ELSE 'entity_name' END provenance,
     CASE WHEN r.mailing_address IS NOT NULL THEN 0.9 ELSE 0.8 END confidence
   FROM raw r WHERE r.name IS NOT NULL AND trim(r.name)<>''
   QUALIFY row_number() OVER (PARTITION BY coalesce(r.accountnumber,r.id) ORDER BY 1)=1""",
   outfile="sos_CT.parquet"),
 # ---- COVERAGE COMPLETION pass 1 (verified 2026-07-30) ----
 "nyc_biz": dict(domain="data.cityofnewyork.us", dataset="w7w3-xahh",
   fields=["business_unique_id","license_nbr","business_name","dba_trade_name","business_category",
           "address_building","address_street_name","address_city","address_zip","bbl","license_creation_date"], select="""
   SELECT 'city_biz:NYC:'||coalesce(r.business_unique_id,r.license_nbr)||'-'||CAST(row_number() OVER (PARTITION BY coalesce(r.business_unique_id,r.license_nbr) ORDER BY r.license_creation_date) AS VARCHAR) record_id,
     'nyc_business_licenses' dataset, 'business_license' dataset_type,
     'New York City, NY' jurisdiction, 'entity' key_type,
     collapse(coalesce(r.dba_trade_name,r.business_name))||' — '||coalesce(collapse(r.business_category),'LICENSE') title,
     TRY_CAST(substr(r.license_creation_date,1,10) AS DATE) event_date,
     collapse(trim(coalesce(r.address_building,'')||' '||coalesce(r.address_street_name,'')||' '||coalesce(r.address_city,''))) address,
     base(trim(coalesce(r.address_building,'')||' '||coalesce(r.address_street_name,'')||' '||coalesce(r.address_city,''))) address_base,
     nullif(regexp_replace(coalesce(r.bbl,''),'\\..*$',''),'') parcel, NULL::DOUBLE lat, NULL::DOUBLE lon,
     collapse(r.business_name) entity_name, entkey(r.business_name) entity_key,
     'ACTIVE' status, NULL::DOUBLE amount,
     json_object('license_nbr',r.license_nbr,'category',r.business_category,'dba',r.dba_trade_name,'bbl',r.bbl,'zip',r.address_zip) attributes,
     'w7w3-xahh' source_dataset, 'https://data.cityofnewyork.us/d/w7w3-xahh' source_url,
     'NYC Dept of Consumer and Worker Protection (issued licenses)' source_license,
     'entity+address' provenance, 0.9 confidence
   FROM raw r WHERE r.business_name IS NOT NULL AND trim(r.business_name)<>''""",
   outfile="nyc_bizlic.parquet"),
 "de_biz": dict(domain="data.delaware.gov", dataset="5zy2-grhr",
   fields=["license_number","business_name","trade_name","category","address_1","city","state","zip",
           "current_license_valid_from","current_license_valid_to"], select="""
   SELECT 'city_biz:DE:'||r.license_number||'-'||CAST(row_number() OVER (PARTITION BY r.license_number ORDER BY r.current_license_valid_from) AS VARCHAR) record_id,
     'de_business_licenses' dataset, 'business_license' dataset_type,
     'Delaware (statewide)' jurisdiction, 'entity' key_type,
     collapse(coalesce(r.trade_name,r.business_name))||' — '||coalesce(collapse(r.category),'BUSINESS LICENSE') title,
     TRY_CAST(substr(r.current_license_valid_from,1,10) AS DATE) event_date,
     collapse(trim(coalesce(r.address_1,'')||' '||coalesce(r.city,''))) address,
     base(trim(coalesce(r.address_1,'')||' '||coalesce(r.city,''))) address_base,
     NULL parcel, NULL::DOUBLE lat, NULL::DOUBLE lon,
     collapse(r.business_name) entity_name, entkey(r.business_name) entity_key,
     'ACTIVE' status, NULL::DOUBLE amount,
     json_object('license_number',r.license_number,'category',r.category,'trade_name',r.trade_name,'state',r.state,'zip',r.zip,'valid_to',r.current_license_valid_to) attributes,
     '5zy2-grhr' source_dataset, 'https://data.delaware.gov/d/5zy2-grhr' source_url,
     'Delaware Division of Revenue (business licenses, public records)' source_license,
     'entity+address' provenance, 0.9 confidence
   FROM raw r WHERE r.business_name IS NOT NULL AND trim(r.business_name)<>''""",
   outfile="de_bizlic.parquet"),
 "pa_tax": dict(domain="data.pa.gov", dataset="ugeq-ckxd",
   fields=["account","legal_name","trade_name","license_type","street_address","city","state","postal_code","county","expiration_date"], select="""
   SELECT 'city_biz:PA:'||r.account||'-'||CAST(row_number() OVER (PARTITION BY r.account ORDER BY r.legal_name) AS VARCHAR) record_id,
     'pa_tax_licenses' dataset, 'business_license' dataset_type,
     'Pennsylvania (statewide)' jurisdiction, 'entity' key_type,
     collapse(coalesce(r.trade_name,r.legal_name))||' — '||coalesce(collapse(r.license_type),'TAX LICENSE') title,
     NULL::DATE event_date,
     collapse(trim(coalesce(r.street_address,'')||' '||coalesce(r.city,''))) address,
     base(trim(coalesce(r.street_address,'')||' '||coalesce(r.city,''))) address_base,
     NULL parcel, NULL::DOUBLE lat, NULL::DOUBLE lon,
     collapse(r.legal_name) entity_name, entkey(r.legal_name) entity_key,
     'ACTIVE' status, NULL::DOUBLE amount,
     json_object('account',r.account,'license_type',r.license_type,'trade_name',r.trade_name,'county',r.county,'state',r.state,'zip',r.postal_code,'expiration',r.expiration_date) attributes,
     'ugeq-ckxd' source_dataset, 'https://data.pa.gov/d/ugeq-ckxd' source_url,
     'Pennsylvania Dept of Revenue (sales/use tax licenses; data.pa.gov verified free/unrestricted)' source_license,
     'entity+address' provenance, 0.9 confidence
   FROM raw r WHERE r.legal_name IS NOT NULL AND trim(r.legal_name)<>''""",
   outfile="pa_taxlic.parquet"),
 "il_ptax": dict(domain="illinois-edp.data.socrata.com", dataset="it54-y4c6",
   fields=["declaration_id","date_recorded","full_address","line_1_street","line_1_city","line_1_zip_code",
           "line_1_county","line_1_primary_pin","line_5_instrument_type","line_11_full_consideration",
           "line_13_net_consideration","step_4_buyer_name","step_4_seller_name","document_number"], select="""
   SELECT 'recorder:il_ptax:'||r.declaration_id record_id, 'recorder:il_ptax' dataset, 'property_transaction' dataset_type,
     'Illinois (statewide)' jurisdiction,
     CASE WHEN coalesce(bizname(r.step_4_buyer_name),bizname(r.step_4_seller_name)) IS NOT NULL THEN 'entity' ELSE 'place' END key_type,
     'RECORDED TRANSFER DECLARATION — '||collapse(coalesce(r.line_1_street,r.full_address)) title,
     TRY_CAST(substr(r.date_recorded,1,10) AS DATE) event_date,
     collapse(trim(coalesce(r.line_1_street,'')||' '||coalesce(r.line_1_city,''))) address,
     base(trim(coalesce(r.line_1_street,'')||' '||coalesce(r.line_1_city,''))) address_base,
     nullif(regexp_replace(coalesce(r.line_1_primary_pin,''),'[^0-9]','',$$g$$),'') parcel,
     NULL::DOUBLE lat, NULL::DOUBLE lon,
     coalesce(bizname(r.step_4_buyer_name),bizname(r.step_4_seller_name)) entity_name,
     entkey(coalesce(bizname(r.step_4_buyer_name),bizname(r.step_4_seller_name))) entity_key,
     collapse(r.line_5_instrument_type) status,
     coalesce(TRY_CAST(r.line_13_net_consideration AS DOUBLE), TRY_CAST(r.line_11_full_consideration AS DOUBLE)) amount,
     json_object('pin',r.line_1_primary_pin,'county',r.line_1_county,'buyer',r.step_4_buyer_name,'seller',r.step_4_seller_name,
                 'instrument',r.line_5_instrument_type,'full_consideration',r.line_11_full_consideration,'doc',r.document_number,'zip',r.line_1_zip_code) attributes,
     'it54-y4c6' source_dataset, 'https://illinois-edp.data.socrata.com/d/it54-y4c6' source_url,
     'Illinois Dept of Revenue PTAX-203 transfer declarations (IL Open Operating Standards Act; credit the source)' source_license,
     CASE WHEN r.line_1_primary_pin IS NOT NULL THEN 'property_record(parcel-key)' ELSE 'property_record' END provenance, 0.9 confidence
   FROM raw r WHERE (r.line_1_street IS NOT NULL OR r.line_1_primary_pin IS NOT NULL)
     AND coalesce(TRY_CAST(r.line_13_net_consideration AS DOUBLE), TRY_CAST(r.line_11_full_consideration AS DOUBLE), 0) > 1000
   QUALIFY row_number() OVER (PARTITION BY r.declaration_id ORDER BY 1)=1""",
   outfile="rec_il_ptax.parquet"),
 "nyc_liens": dict(domain="data.cityofnewyork.us", dataset="9rz4-mjek",
   fields=["month","cycle","borough","block","lot","tax_class_code","building_class","house_number","street_name","zip_code","water_debt_only"], select="""
   SELECT 'recorder:nyc_liens:'||r.borough||lpad(coalesce(r.block,'0'),5,'0')||lpad(coalesce(r.lot,'0'),4,'0')||'-'||substr(coalesce(r."month",''),1,10)||'-'||CAST(row_number() OVER (PARTITION BY r.borough,r.block,r.lot,r."month" ORDER BY r.cycle) AS VARCHAR) record_id,
     'recorder:nyc_liens' dataset, 'lien' dataset_type,
     'New York City, NY' jurisdiction, 'place' key_type,
     'TAX LIEN SALE LIST — '||collapse(trim(coalesce(r.house_number,'')||' '||coalesce(r.street_name,''))) title,
     TRY_CAST(substr(r."month",1,10) AS DATE) event_date,
     collapse(trim(coalesce(r.house_number,'')||' '||coalesce(r.street_name,''))) address,
     base(trim(coalesce(r.house_number,'')||' '||coalesce(r.street_name,''))) address_base,
     r.borough||lpad(coalesce(r.block,'0'),5,'0')||lpad(coalesce(r.lot,'0'),4,'0') parcel,
     NULL::DOUBLE lat, NULL::DOUBLE lon,
     NULL entity_name, NULL entity_key,
     collapse(r.cycle) status, NULL::DOUBLE amount,
     json_object('borough',r.borough,'bbl',r.borough||lpad(coalesce(r.block,'0'),5,'0')||lpad(coalesce(r.lot,'0'),4,'0'),
                 'cycle',r.cycle,'tax_class',r.tax_class_code,'building_class',r.building_class,'water_debt_only',r.water_debt_only,'zip',r.zip_code) attributes,
     '9rz4-mjek' source_dataset, 'https://data.cityofnewyork.us/d/9rz4-mjek' source_url,
     'NYC Dept of Finance (tax lien sale lists)' source_license,
     'property_record(parcel-key)' provenance, 0.9 confidence
   FROM raw r WHERE r.borough IS NOT NULL AND r.block IS NOT NULL AND r.lot IS NOT NULL""",
   outfile="rec_nyc_liens.parquet"),
}

@app.function(image=img, volumes={"/out": vol}, timeout=5400, cpu=4.0, memory=16384)
def pull(spec: str, cap: int = 0):
    import os, json, time, datetime, urllib.request, urllib.parse, duckdb
    s = SPECS[spec]; dom, ds = s["domain"], s["dataset"]
    NOW = datetime.datetime.utcnow().isoformat() + "Z"
    # count
    cu = f"https://{dom}/resource/{ds}.json?$select=count(1)"
    with urllib.request.urlopen(urllib.request.Request(cu, headers={"User-Agent": "public-query research"}), timeout=60) as r:
        total = int(list(json.load(r)[0].values())[0])
    if cap: total = min(total, cap)
    print(f"{spec}: {total:,} rows to pull", flush=True)
    page = 50000; off = 0; jl = "/tmp/rows.jsonl"; got = 0
    with open(jl, "w") as fh:
        while off < total:
            p = {"$limit": min(page, total - off), "$offset": off, "$order": ":id"}
            u = f"https://{dom}/resource/{ds}.json?" + urllib.parse.urlencode(p)
            d = None
            for _ in range(6):
                try:
                    with urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "public-query research"}), timeout=180) as r:
                        d = json.load(r); break
                except Exception as e:
                    time.sleep(3)
            if not d: break
            for row in d: fh.write(json.dumps(row) + "\n")
            got += len(d)
            if len(d) < p["$limit"]: break
            off += len(d)
            if got % 250000 == 0: print(f"  ...{got:,}", flush=True)
    print(f"  fetched {got:,}", flush=True)
    con = duckdb.connect(); con.execute("PRAGMA threads=4"); con.execute(MACROS)
    # read each JSON line as text, project needed fields via json_extract_string (no inference)
    con.execute(f"""CREATE OR REPLACE TABLE lines AS SELECT line FROM
      read_csv('{jl}', delim=chr(31), header=false, quote='', columns={{'line':'VARCHAR'}}, ignore_errors=true)""")
    proj = ", ".join(f'json_extract_string(line,\'$.{f}\') "{f}"' for f in s["fields"])
    con.execute(f"CREATE OR REPLACE TABLE raw AS SELECT {proj} FROM lines")
    con.execute(f"CREATE OR REPLACE TABLE t AS SELECT *, '{NOW}' pulled_at FROM ({s['select']})")
    con.execute(f"COPY t TO '/out/soc_{spec}.parquet' (FORMAT PARQUET)")
    vol.commit()
    n = con.execute("SELECT count(*) FROM t").fetchone()[0]
    print(f"wrote /out/soc_{spec}.parquet: {n:,} records -> {s['outfile']}", flush=True)
    return {"spec": spec, "rows": n, "outfile": s["outfile"]}

@app.local_entrypoint()
def main(spec: str, cap: int = 0):
    print(pull.remote(spec=spec, cap=cap))
