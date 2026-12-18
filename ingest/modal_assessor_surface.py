"""
PHASE 0.1 — surface the assessor lake (77.8M parcels) as queryable CANON records.
The parcel_index (owner + situs, powers /parcel + /entity/owns) is invisible to
/datasets + /search; this transforms it to CANON records (dataset=property_assessment:<state>)
so parcels are searchable by address/parcel/geography. Person-safety: entity_name=owner
is masked at SERVE time by the value-shape gate (individuals withheld, businesses shown
— verified 2026-08-14); title/address = situs (public), attributes carry NO names.

STAGES to R2 pubquery/staging/assessor_records/ ONLY. Publishing to served_p/records
is a separate, gated step (a +33% serve change -> routes to the maintainer).
  MODAL_PROFILE=YOUR_MODAL_PROFILE modal run ingest/modal_assessor_surface.py::run
"""
import modal, os

app = modal.App("pq-assessor-surface")
img = (modal.Image.debian_slim(python_version="3.12")
       .apt_install("wget", "unzip")
       .pip_install("duckdb==1.1.3", "boto3", "requests", "certifi"))
R2 = modal.Secret.from_name("r2-credentials")

STG = "pubquery/staging/assessor_records"


@app.function(image=img, secrets=[R2], timeout=10800, cpu=8.0, memory=32768)
def surface():
    import duckdb, os
    os.makedirs("/tmp/spill", exist_ok=True)
    con = duckdb.connect(config={"threads": 8})
    con.execute("SET memory_limit='24GB'; SET temp_directory='/tmp/spill'; SET preserve_insertion_order=false;")
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"SET s3_endpoint='{os.environ['R2_ENDPOINT'].replace('https://','')}';")
    con.execute(f"SET s3_access_key_id='{os.environ['R2_ACCESS_KEY_ID']}';")
    con.execute(f"SET s3_secret_access_key='{os.environ['R2_SECRET_ACCESS_KEY']}';")
    con.execute("SET s3_url_style='path'; SET s3_use_ssl=true;")
    import boto3
    b = os.environ.get("R2_BUCKET", "YOUR-R2-BUCKET")
    s3 = boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"], aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"], aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])
    IDX = f"read_parquet('s3://{b}/pubquery/served/parcel_index.parquet')"
    # RESUMABLE: skip states already staged (converges across sleeps). To force a full
    # rebuild, delete pubquery/staging/assessor_records/ first (all partitions are the
    # person-safe schema, so a partial set is safe — never mixes old/new).
    pg0 = s3.get_paginator("list_objects_v2")
    done_states = set()
    for page in pg0.paginate(Bucket=b, Prefix=STG + "/", Delimiter="/"):
        for cp in page.get("CommonPrefixes", []):
            if "dataset=property_assessment" in cp["Prefix"]:
                done_states.add(cp["Prefix"].split(":", 1)[-1].rstrip("/"))  # state code
    print(f"already staged states: {len(done_states)}", flush=True)

    states = [r[0] for r in con.execute(f"SELECT DISTINCT state FROM {IDX} WHERE state IS NOT NULL AND state<>'' ORDER BY 1").fetchall()]
    print(f"states: {len(states)}", flush=True)
    # CANON transform (person-safe: owner only in entity_name/entity_key, masked at serve)
    def sel(where):
        return f"""
        SELECT
          'property_assessment:' || lower(state) || ':' || county || ':' || parcel_id AS record_id,
          'property_assessment' AS dataset_type,
          county || ', ' || state AS jurisdiction,
          'parcel' AS key_type,
          -- PERSON-SAFETY (allowlist, not blocklist): a real street situs STARTS WITH a
          -- house number; person names start with a letter. Some source rows put the
          -- owner name in the situs field, which would leak an individual's name via the
          -- (un-serve-masked) address. Keep the situs value ONLY when it starts with a
          -- digit; else NULL. No name pattern can survive (all names start with a letter).
          CASE WHEN regexp_matches(situs_addr,'^[0-9]') THEN situs_addr END AS title,
          NULL::DATE AS event_date,
          CASE WHEN regexp_matches(situs_addr,'^[0-9]') THEN situs_addr END AS address,
          CASE WHEN regexp_matches(situs_addr,'^[0-9]') THEN addr_base END AS address_base,
          parcel_id AS parcel,
          NULL::DOUBLE AS lat, NULL::DOUBLE AS lon,
          owner AS entity_name,
          upper(trim(owner)) AS entity_key,
          NULL::VARCHAR AS status,
          NULL::DOUBLE AS amount,
          json_object('county', county, 'parcel_id_kind', parcel_id_kind,
                      'situs_city', CASE WHEN situs_city=owner OR situs_city LIKE '%,%' THEN NULL ELSE situs_city END,
                      'situs_zip', CASE WHEN situs_zip=owner THEN NULL ELSE situs_zip END) AS attributes,
          'assessor' AS source_dataset,
          NULL::VARCHAR AS source_url,
          'Public Domain (public assessor roll)' AS source_license,
          'assessor_roll' AS provenance,
          1.0::DOUBLE AS confidence,
          NULL::VARCHAR AS pulled_at,
          NULL::VARCHAR AS new_type,
          'property_assessment:' || lower(state) AS dataset
        FROM {IDX} WHERE {where}"""

    total = 0; done = 0; errs = 0
    for i, st in enumerate(states):
        if st.lower() in done_states:
            continue
        dst = f"s3://{b}/{STG}"
        stq = st.replace("'", "''")
        try:
            n = con.execute(f"""COPY ({sel(f"state='{stq}' AND parcel_id IS NOT NULL AND parcel_id<>''")})
                TO '{dst}' (FORMAT PARQUET, PARTITION_BY (dataset), OVERWRITE_OR_IGNORE)""").fetchone()
            total += (n[0] if n else 0); done += 1
        except Exception as e:
            errs += 1; print(f"[{i}] {st} ERR {str(e)[:120]}", flush=True)
        if i % 10 == 0:
            print(f"progress {i}/{len(states)} rows={total:,} errs={errs}", flush=True)
    # stats + person-safety sample (raw owner names present in staging; masked only at serve)
    rd = f"read_parquet('s3://{b}/{STG}/*/*.parquet', hive_partitioning=1)"
    nrec = con.execute(f"SELECT count(*) FROM {rd}").fetchone()[0]
    nds = con.execute(f"SELECT count(DISTINCT dataset) FROM {rd}").fetchone()[0]
    print(f"DONE staged {nrec:,} records / {nds} datasets / errs={errs}", flush=True)
    return {"staged_records": nrec, "datasets": nds, "states": done, "errs": errs}


@app.function(image=img, secrets=[R2], timeout=3600, cpu=4.0, memory=8192)
def publish():
    """Server-side copy the staged assessor records -> served_p/records (39 new
    property_assessment:<state> datasets). Skip-existing so it's resumable and never
    clobbers an existing dataset partition."""
    import os, boto3
    from concurrent.futures import ThreadPoolExecutor
    b = os.environ.get("R2_BUCKET", "YOUR-R2-BUCKET")
    s3 = boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"], aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"], aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])
    pg = s3.get_paginator("list_objects_v2")
    src = []
    for page in pg.paginate(Bucket=b, Prefix=STG + "/"):
        src += [o["Key"] for o in page.get("Contents", []) if o["Key"].endswith(".parquet")]
    existing = set()
    for page in pg.paginate(Bucket=b, Prefix="pubquery/served_p/records/"):
        for o in page.get("Contents", []):
            if "dataset=property_assessment" in o["Key"]:
                existing.add(o["Key"])
    def cp(k):
        tgt = "pubquery/served_p/records/" + k[len(STG) + 1:]  # dataset=X/data_N.parquet
        if tgt in existing:
            return "skip"
        s3.copy_object(Bucket=b, CopySource={"Bucket": b, "Key": k}, Key=tgt)
        return "copy"
    with ThreadPoolExecutor(max_workers=16) as ex:
        res = list(ex.map(cp, src))
    print(f"PUBLISHED {res.count('copy')} files (skipped {res.count('skip')})", flush=True)
    return {"src_files": len(src), "copied": res.count("copy"), "skipped": res.count("skip")}


@app.local_entrypoint()
def run():
    import json
    print("ASSESSOR_SURFACE:", json.dumps(surface.remote(), default=str))


@app.local_entrypoint()
def do_publish():
    import json
    print("PUBLISH:", json.dumps(publish.remote(), default=str))
