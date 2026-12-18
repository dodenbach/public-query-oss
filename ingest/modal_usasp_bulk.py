"""
USASpending SUB-$1M TAIL via the bulk-download pipeline (coverage pass 2).
The search API caps any filter at 10k rows, so the >$1M tail came from bucketed
API pulls (Part 1). This closes the gap below $1M: a small LOCAL request
generates the full-FY transaction file server-side; MODAL downloads it from
files.usaspending.gov (fetchable with requests+certifi — verified) and
aggregates transactions -> award-level CANON records.

Record ids reuse the API pull's format ('gov:usaspending_contracts:<award id>')
so the merge DEDUPES across API + bulk (>=%1M awards appear in both; one wins).
COMPLIANCE unchanged: recipients kept only with a UEI + real org name.

Run: modal run --detach ingest/modal_usasp_bulk.py::main --url <file_url> --kind contracts
"""
import modal

app = modal.App("pq-usasp-bulk")
img = modal.Image.debian_slim().pip_install("duckdb==1.1.3", "requests", "certifi")
fed = modal.Volume.from_name("pq-federal-bulk")

BAD = "('MULTIPLE RECIPIENTS','REDACTED DUE TO PII','MISCELLANEOUS FOREIGN AWARDEES','INDIVIDUAL RECIPIENT','N/A','NONE','UNKNOWN')"


@app.function(image=img, volumes={"/out": fed}, timeout=10800, cpu=16.0, memory=65536)
def process(url: str, kind: str):
    import duckdb, os, zipfile, requests
    dst = "/tmp/usasp.zip"
    print(f"downloading {url[:90]} ...", flush=True)
    with requests.get(url, headers={"User-Agent": "Mozilla/5.0 public-query research"}, stream=True, timeout=120) as r:
        r.raise_for_status()
        with open(dst, "wb") as f:
            for chunk in r.iter_content(64 * 1024 * 1024):
                f.write(chunk)
    print(f"downloaded {os.path.getsize(dst)/1e9:.2f} GB", flush=True)
    os.makedirs("/tmp/usasp", exist_ok=True)
    with zipfile.ZipFile(dst) as z:
        z.extractall("/tmp/usasp")
    csvs = [f"/tmp/usasp/{f}" for f in os.listdir("/tmp/usasp") if f.endswith(".csv")]
    print("csvs:", [os.path.basename(c) for c in csvs], flush=True)
    con = duckdb.connect(); con.execute("SET threads=16"); con.execute("SET preserve_insertion_order=false")
    con.execute("PRAGMA temp_directory='/out/served/tmp'"); con.execute("SET max_temp_directory_size='150GiB'")
    con.execute(r"""
CREATE OR REPLACE MACRO collapse(x) AS regexp_replace(upper(trim(x)),'\s+',' ','g');
CREATE OR REPLACE MACRO entkey(x) AS regexp_replace(regexp_replace(collapse(x),'[.,]',''),'\b(LLC|L L C|INC|INCORPORATED|CORP|CORPORATION|CO|LP|LLP|LTD|COMPANY)\b$','');""")
    if kind == "contracts":
        idc, dsname, dtype = "award_id_piid", "gov:usaspending_contracts", "federal_contract"
        amt, agency, extra_k, extra_v = "federal_action_obligation", "awarding_agency_name", "naics", "naics_code"
    else:
        idc, dsname, dtype = "award_id_fain", "gov:usaspending_assistance", "federal_assistance"
        amt, agency, extra_k, extra_v = "federal_action_obligation", "awarding_agency_name", "assistance_listing", "cfda_number"
    files = ", ".join(f"'{c}'" for c in csvs)
    con.execute(f"""CREATE OR REPLACE TABLE agg AS
      SELECT {idc} award_id, any_value(recipient_uei) uei,
             any_value(recipient_name) nm, min(action_date) start_date,
             sum(TRY_CAST({amt} AS DOUBLE)) total_obligation,
             any_value({agency}) agency, any_value(CAST({extra_v} AS VARCHAR)) extra
      FROM read_csv([{files}], all_varchar=true, sample_size=200000, union_by_name=true)
      WHERE recipient_uei IS NOT NULL AND recipient_uei <> ''
        AND recipient_name IS NOT NULL AND upper(recipient_name) NOT IN {BAD}
        AND {idc} IS NOT NULL AND {idc} <> ''
      GROUP BY 1""")
    src = dsname.split(":")[1]
    con.execute(f"""COPY (
      SELECT '{dsname}:'||award_id record_id, '{dsname}' dataset, '{dtype}' dataset_type,
        'US Federal' jurisdiction, 'entity' key_type,
        '{dtype}' || ' — ' || collapse(nm) title,
        TRY_CAST(start_date AS DATE) event_date, NULL address, NULL address_base,
        NULL parcel, NULL::DOUBLE lat, NULL::DOUBLE lon,
        collapse(nm) entity_name, entkey(nm) entity_key,
        NULL status, total_obligation amount,
        json_object('uei', uei, 'award_id', award_id, 'agency', agency,
                    '{extra_k}', extra, 'award_amount', total_obligation,
                    'start_date', start_date, 'source', 'bulk_fy25') attributes,
        '{src}' source_dataset, 'https://public-query/gov/{src}' source_url,
        'USASpending.gov bulk download (public)' source_license, 'uei' provenance, 0.99 confidence,
        now()::VARCHAR pulled_at
      FROM agg
    ) TO '/out/gov_{src}_fy25bulk.parquet' (FORMAT PARQUET)""")
    fed.commit()
    r = con.execute(f"""SELECT count(*), count(DISTINCT json_extract_string(attributes,'$.uei')),
        sum((amount < 1000000)::INT) FROM read_parquet('/out/gov_{src}_fy25bulk.parquet')""").fetchone()
    print(f"gov_{src}_fy25bulk: {r[0]:,} awards | {r[1]:,} UEIs | sub-$1M {r[2]:,}", flush=True)
    return list(r)


@app.local_entrypoint()
def main(url: str, kind: str = "contracts"):
    print(process.remote(url=url, kind=kind))
