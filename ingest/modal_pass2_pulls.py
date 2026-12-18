"""
Coverage pass 2 — the non-Socrata pulls, ON MODAL:
  allegheny - Allegheny County property sale transactions (WPRDC CKAN, CC-Zero,
              498k dated sales, place-keyed only — no party names in the file).
  md_lake   - Maryland SDAT Real Property Assessments (2.44M) as LAKE-SCHEMA
              parcels: state MD becomes lake state #40. Owner names are ALREADY
              withheld at source (the dataset ships without them) -> owner NULL,
              is_entity false. Feeds parcel_index/situs/context, not the bridge.

Run: modal run --detach ingest/modal_pass2_pulls.py::main --step allegheny
     modal run --detach ingest/modal_pass2_pulls.py::main --step md_lake
"""
import modal

app = modal.App("pq-pass2")
img = modal.Image.debian_slim().pip_install("duckdb==1.1.3")
fed = modal.Volume.from_name("pq-federal-bulk")
lake = modal.Volume.from_name("YOUR-R2-BUCKET")
UA = {"User-Agent": "Mozilla/5.0 public-query research"}

MACROS = r"""
CREATE OR REPLACE MACRO collapse(x) AS regexp_replace(upper(trim(x)),'\s+',' ','g');
CREATE OR REPLACE MACRO stdsuf(x) AS regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(x,'\bAVENUE\b','AVE'),'\bSTREET\b','ST'),'\bBOULEVARD\b','BLVD'),'\bDRIVE\b','DR'),'\bROAD\b','RD'),'\bPLACE\b','PL'),'\bCOURT\b','CT'),'\bPARKWAY\b','PKWY'),'\bTERRACE\b','TER');
CREATE OR REPLACE MACRO base(x) AS coalesce(nullif(regexp_extract(stdsuf(collapse(x)),'^(.*\s(?:ST|AVE|AV|BLVD|DR|RD|PL|CT|LN|PKWY|TER|WAY|HWY|SQ|PLZ|CIR|XING|ROW|PATH|PT|TRL|WALK))(?:\s|$)',1),''),stdsuf(collapse(x)));
"""


def _dl(url, dst, t=3600):
    import urllib.request, shutil
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=t) as r, open(dst, "wb") as f:
        shutil.copyfileobj(r, f, 16 * 1024 * 1024)


@app.function(image=img, volumes={"/out": fed}, timeout=3600, cpu=8.0, memory=32768)
def allegheny():
    """WPRDC CKAN datastore dump (CSV) -> CANON property_transaction parquet."""
    import duckdb
    con = duckdb.connect(); con.execute("SET threads=8"); con.execute(MACROS)
    _dl("https://data.wprdc.org/datastore/dump/5bbe6c55-bce6-4edb-9d04-68edeb6bf7b1", "/tmp/alle.csv")
    con.execute("CREATE OR REPLACE TABLE raw AS SELECT * FROM read_csv('/tmp/alle.csv', all_varchar=true, sample_size=100000)")
    con.execute("""COPY (
      SELECT 'recorder:allegheny_sales:'||PARID||'-'||coalesce(SALEDATE,'')||'-'||CAST(row_number() OVER (PARTITION BY PARID, SALEDATE ORDER BY RECORDDATE) AS VARCHAR) record_id,
        'recorder:allegheny_sales' dataset, 'property_transaction' dataset_type,
        'Allegheny County, PA' jurisdiction, 'place' key_type,
        'RECORDED PROPERTY SALE — '||collapse(coalesce(FULL_ADDRESS, PROPERTYADDRESSSTREET)) title,
        TRY_CAST(SALEDATE AS DATE) event_date,
        collapse(trim(coalesce(PROPERTYHOUSENUM,'')||' '||coalesce(PROPERTYADDRESSSTREET,'')||' '||coalesce(PROPERTYADDRESSSUF,'')||' '||coalesce(PROPERTYCITY,''))) address,
        base(trim(coalesce(PROPERTYHOUSENUM,'')||' '||coalesce(PROPERTYADDRESSSTREET,'')||' '||coalesce(PROPERTYADDRESSSUF,'')||' '||coalesce(PROPERTYCITY,''))) address_base,
        nullif(PARID,'') parcel, NULL::DOUBLE lat, NULL::DOUBLE lon,
        NULL entity_name, NULL entity_key,
        collapse(SALEDESC) status, TRY_CAST(PRICE AS DOUBLE) amount,
        json_object('parid',PARID,'sale_desc',SALEDESC,'instrument',INSTRTYPDESC,'deed_book',DEEDBOOK,
                    'muni',MUNIDESC,'zip',PROPERTYZIP,'record_date',RECORDDATE) attributes,
        '5bbe6c55' source_dataset, 'https://data.wprdc.org/dataset/real-estate-sales' source_url,
        'Allegheny County via WPRDC (CC-Zero public domain dedication)' source_license,
        'property_record(parcel-key)' provenance, 0.9 confidence
      FROM raw WHERE PARID IS NOT NULL AND TRY_CAST(PRICE AS DOUBLE) > 1000
    ) TO '/out/soc_allegheny_sales.parquet' (FORMAT PARQUET)""")
    fed.commit()
    n = con.execute("SELECT count(*) FROM read_parquet('/out/soc_allegheny_sales.parquet')").fetchone()[0]
    print(f"allegheny_sales: {n:,} dated sales (CC-Zero)", flush=True)
    return n


@app.function(image=img, volumes={"/out": fed, "/lake": lake}, timeout=7200, cpu=8.0, memory=32768)
def md_lake():
    """MD SDAT assessments -> lake-schema parcels (owner withheld AT SOURCE)."""
    import duckdb, json as _json, time, urllib.request, urllib.parse
    import os as _os; _os.makedirs("/lake/parcels/MD", exist_ok=True)
    con = duckdb.connect(); con.execute("SET threads=8"); con.execute(MACROS)
    dom, ds = "opendata.maryland.gov", "ed4q-f8tm"
    sel = ["account_id_mdp_field_acctid", "county_name_mdp_field_cntyname",
           "premise_address_number_mdp_field_premsnum_sdat_field_20",
           "premise_address_name_mdp_field_premsnam_sdat_field_23",
           "premise_address_type_mdp_field_premstyp_sdat_field_24",
           "premise_address_city_mdp_field_premcity_sdat_field_25",
           "premise_address_zip_code_mdp_field_premzip_sdat_field_26"]
    jl = "/tmp/md.jsonl"; off = 0; got = 0
    with open(jl, "w") as fh:
        while True:
            p = {"$limit": 50000, "$offset": off, "$order": ":id", "$select": ",".join(sel)}
            u = f"https://{dom}/resource/{ds}.json?" + urllib.parse.urlencode(p)
            d = None
            for _ in range(6):
                try:
                    with urllib.request.urlopen(urllib.request.Request(u, headers=UA), timeout=180) as r:
                        d = _json.load(r); break
                except Exception:
                    time.sleep(3)
            if not d:
                break
            for row in d:
                fh.write(_json.dumps(row) + "\n")
            got += len(d)
            if len(d) < 50000:
                break
            off += len(d)
            if got % 500000 == 0:
                print(f"  ...{got:,}", flush=True)
    print(f"fetched {got:,}", flush=True)
    con.execute(f"""CREATE OR REPLACE TABLE lines AS SELECT line FROM
      read_csv('{jl}', delim=chr(31), header=false, quote='', columns={{'line':'VARCHAR'}}, ignore_errors=true)""")
    proj = ", ".join(f"json_extract_string(line,'$.{f}') \"{f}\"" for f in sel)
    con.execute(f"CREATE OR REPLACE TABLE raw AS SELECT {proj} FROM lines")
    con.execute("""COPY (
      SELECT 'MD' state,
        replace("county_name_mdp_field_cntyname",' County','') county,
        "account_id_mdp_field_acctid" parcel,
        upper(trim(coalesce("premise_address_number_mdp_field_premsnum_sdat_field_20",'')||' '||
             coalesce("premise_address_name_mdp_field_premsnam_sdat_field_23",'')||' '||
             coalesce("premise_address_type_mdp_field_premstyp_sdat_field_24",''))) situs_addr,
        upper(trim("premise_address_city_mdp_field_premcity_sdat_field_25")) situs_city,
        "premise_address_zip_code_mdp_field_premzip_sdat_field_26" situs_zip,
        NULL "owner", NULL mail_addr, NULL mail_city, NULL mail_state, NULL mail_zip,
        false is_entity, false excluded_owner
      FROM raw WHERE "account_id_mdp_field_acctid" IS NOT NULL
    ) TO '/lake/parcels/MD/MD_sdat.parquet' (FORMAT PARQUET)""")
    lake.commit()
    n = con.execute("SELECT count(*) FROM read_parquet('/lake/parcels/MD/MD_sdat.parquet')").fetchone()[0]
    print(f"MD lake layer: {n:,} parcels (owner withheld at source)", flush=True)
    return n


@app.local_entrypoint()
def main(step: str = "allegheny"):
    if step == "allegheny":
        print(allegheny.remote())
    elif step == "md_lake":
        print(md_lake.remote())
