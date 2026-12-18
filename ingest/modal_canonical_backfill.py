"""
COVERAGE REBUILD step A: backfill canonical_map (entity resolution) for the record
datasets that lack it — the 584 Socrata datasets restored 2026-08-14 that never got
entity-resolved (canonical_map covered only the ArcGIS-era 394). Uses the EXACT
resolver.py CANON_ID/CANON_LINK so IDs are consistent across the store (strong ID
UEI/EIN/CIK/NPI, else SAM-confirmed UEI, else NA:md5(entity_key|address_base), else
REC: fallback). Deterministic SQL, per-dataset + resumable (skip datasets already
partitioned). Writes served_p/canonical_map/dataset=X.

  MODAL_PROFILE=YOUR_MODAL_PROFILE modal run ingest/modal_canonical_backfill.py::run
"""
import os
import modal, os

app = modal.App("pq-canonical-backfill")
# match the pq-geo-pip image exactly so Modal reuses the cached layers (no fresh build)
img = (modal.Image.debian_slim(python_version="3.12")
       .apt_install("wget", "unzip")
       .pip_install("duckdb==1.1.3", "boto3", "requests", "certifi"))
R2 = modal.Secret.from_name("r2-credentials")

# resolver.py CANON_ID / CANON_LINK (r.* = store record; x.uei = SAM crosswalk hit)
CANON_ID = r"""
CASE
  WHEN json_extract_string(r.attributes,'$.uei') IS NOT NULL AND json_extract_string(r.attributes,'$.uei')<>'' THEN 'UEI:'||json_extract_string(r.attributes,'$.uei')
  WHEN json_extract_string(r.attributes,'$.ein') IS NOT NULL AND json_extract_string(r.attributes,'$.ein')<>'' THEN 'EIN:'||json_extract_string(r.attributes,'$.ein')
  WHEN json_extract_string(r.attributes,'$.cik') IS NOT NULL AND json_extract_string(r.attributes,'$.cik')<>'' THEN 'CIK:'||json_extract_string(r.attributes,'$.cik')
  WHEN json_extract_string(r.attributes,'$.npi') IS NOT NULL AND json_extract_string(r.attributes,'$.npi')<>'' THEN 'NPI:'||json_extract_string(r.attributes,'$.npi')
  WHEN r.dataset='federal:fdic' THEN 'FDIC:'||replace(r.record_id,'federal:fdic:','')
  WHEN r.dataset='federal:fec'  THEN 'FEC:'||replace(r.record_id,'federal:fec:','')
  WHEN x.uei IS NOT NULL THEN 'UEI:'||x.uei
  WHEN r.entity_key IS NOT NULL AND r.entity_key<>'' AND r.address_base IS NOT NULL AND r.address_base<>''
       THEN 'NA:'||md5(r.entity_key||'|'||r.address_base)
  ELSE 'REC:'||r.record_id
END"""
CANON_LINK = r"""
CASE
  WHEN json_extract_string(r.attributes,'$.uei') IS NOT NULL AND json_extract_string(r.attributes,'$.uei')<>'' THEN 'UEI'
  WHEN json_extract_string(r.attributes,'$.ein') IS NOT NULL AND json_extract_string(r.attributes,'$.ein')<>'' THEN 'EIN'
  WHEN json_extract_string(r.attributes,'$.cik') IS NOT NULL AND json_extract_string(r.attributes,'$.cik')<>'' THEN 'CIK'
  WHEN json_extract_string(r.attributes,'$.npi') IS NOT NULL AND json_extract_string(r.attributes,'$.npi')<>'' THEN 'NPI'
  WHEN r.dataset='federal:fdic' THEN 'FDIC'
  WHEN r.dataset='federal:fec'  THEN 'FEC'
  WHEN x.uei IS NOT NULL THEN 'UEI(SAM name+address)'
  WHEN r.entity_key IS NOT NULL AND r.entity_key<>'' AND r.address_base IS NOT NULL AND r.address_base<>'' THEN 'name+address'
  ELSE 'record'
END"""


@app.function(image=img, secrets=[R2], timeout=7200, cpu=8.0, memory=32768)
def backfill():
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
    pg = s3.get_paginator("list_objects_v2")

    def part_dirs(store):
        s = {}
        for p in pg.paginate(Bucket=b, Prefix=f"pubquery/served_p/{store}/", Delimiter="/"):
            for cp in p.get("CommonPrefixes", []):
                if "dataset=" in cp["Prefix"]:
                    s[cp["Prefix"].split("dataset=", 1)[1].rstrip("/")] = cp["Prefix"]
        return s

    rec = part_dirs("records"); cmap = part_dirs("canonical_map")
    todo = [d for d in rec if d not in cmap]
    print(f"records {len(rec)} datasets, canonical_map {len(cmap)}, to backfill {len(todo)}", flush=True)

    # SAM UEI crosswalk (unambiguous name+address -> single UEI), built once
    try:
        con.execute(f"""CREATE TABLE sam_xwalk AS
          SELECT entity_key ek, address_base ab, any_value(json_extract_string(attributes,'$.uei')) uei
          FROM read_parquet('s3://{b}/pubquery/served_p/records/dataset=federal%3Asam_entity/*.parquet', union_by_name=1)
          WHERE entity_key IS NOT NULL AND entity_key<>'' AND address_base IS NOT NULL AND address_base<>''
          GROUP BY 1,2 HAVING count(DISTINCT json_extract_string(attributes,'$.uei'))=1""")
        nx = con.execute("SELECT count(*) FROM sam_xwalk").fetchone()[0]
    except Exception as e:
        con.execute("CREATE TABLE sam_xwalk (ek VARCHAR, ab VARCHAR, uei VARCHAR)")
        nx = 0; print(f"sam_xwalk empty ({str(e)[:80]})", flush=True)
    print(f"sam_xwalk rows: {nx}", flush=True)

    total = 0; done = 0; errs = 0
    for i, d in enumerate(todo):
        enc = rec[d].split("served_p/", 1)[1].rstrip("/").split("/", 1)[1]  # dataset=<encoded>
        src = f"read_parquet('s3://{b}/pubquery/served_p/records/{enc}/*.parquet', union_by_name=1)"
        out = f"s3://{b}/pubquery/served_p/canonical_map/{enc}/data.parquet"
        try:
            n = con.execute(f"""COPY (
                SELECT r.record_id, {CANON_ID} AS canonical_entity_id, {CANON_LINK} AS entity_link,
                  CASE WHEN {CANON_LINK}='name+address' THEN 0.6
                       WHEN {CANON_LINK}='UEI(SAM name+address)' THEN 0.9
                       WHEN {CANON_LINK}='record' THEN 0.3 ELSE 0.99 END AS entity_confidence
                FROM {src} r LEFT JOIN sam_xwalk x ON x.ek=r.entity_key AND x.ab=r.address_base
              ) TO '{out}' (FORMAT PARQUET)""").fetchone()
            total += (n[0] if n else 0); done += 1
        except Exception as e:
            errs += 1; print(f"[{i}] {d[:40]} ERR {str(e)[:120]}", flush=True)
        if i % 50 == 0:
            print(f"progress {i}/{len(todo)} done={done} rows={total:,} errs={errs}", flush=True)
    print(f"DONE backfilled {done} datasets / {total:,} rows / errs={errs}", flush=True)
    return {"backfilled_datasets": done, "rows": total, "errs": errs, "sam_xwalk": nx}


@app.function(image=img, secrets=[R2], timeout=5400, cpu=8.0, memory=98304)
def entity_index_r2(publish: bool = False):
    """COVERAGE step B — rebuild the sorted entity_index monolith from the FULL R2
    canonical_map (978 datasets), so /entity search surfaces the newly-resolved
    Socrata entities. R2-native (reads R2, not /fed). Same shape/filter/sort as
    modal_entity_index: (canonical_entity_id, record_id, dataset), REC:% excluded,
    sorted by canonical_entity_id, ZSTD, 200k row groups. Backs up the old first."""
    import duckdb, os
    KEY = "pubquery/served/entity_index.parquet"
    con = duckdb.connect(config={"threads": 8})
    con.execute("SET memory_limit='82GB'; SET preserve_insertion_order=false; SET temp_directory='/tmp';")
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"SET s3_endpoint='{os.environ['R2_ENDPOINT'].replace('https://','')}';")
    con.execute(f"SET s3_access_key_id='{os.environ['R2_ACCESS_KEY_ID']}';")
    con.execute(f"SET s3_secret_access_key='{os.environ['R2_SECRET_ACCESS_KEY']}';")
    con.execute("SET s3_url_style='path'; SET s3_use_ssl=true;")
    import boto3
    b = os.environ.get("R2_BUCKET", "YOUR-R2-BUCKET")
    s3 = boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"], aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"], aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])
    C = f"read_parquet('s3://{b}/pubquery/served_p/canonical_map/*/*.parquet', hive_partitioning=1, union_by_name=1)"
    path = "/tmp/entity_index.parquet"
    con.execute(f"""COPY (
        SELECT canonical_entity_id, record_id, dataset
        FROM {C}
        WHERE canonical_entity_id IS NOT NULL AND canonical_entity_id <> ''
          AND canonical_entity_id NOT LIKE 'REC:%'
        ORDER BY canonical_entity_id)
      TO '{path}' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 200000)""")
    rows = con.execute(f"SELECT count(*) FROM read_parquet('{path}')").fetchone()[0]
    ents = con.execute(f"SELECT count(DISTINCT canonical_entity_id) FROM read_parquet('{path}')").fetchone()[0]
    mb = round(os.path.getsize(path) / 1e6, 1)
    out = {"rows": rows, "entities": ents, "file_mb": mb, "published": False}
    if publish:
        try:
            s3.copy_object(Bucket=b, Key=KEY + ".bak-2026-08-14", CopySource={"Bucket": b, "Key": KEY})
        except Exception:
            pass
        s3.upload_file(path, b, KEY)
        out["published"] = True
    print(f"ENTITY_INDEX rows={rows:,} entities={ents:,} {mb}MB published={out['published']}", flush=True)
    return out


@app.local_entrypoint()
def run():
    import json
    print("CANONICAL_BACKFILL:", json.dumps(backfill.remote(), default=str))


@app.local_entrypoint()
def eindex(publish: str = "no"):
    import json
    print("ENTITY_INDEX:", json.dumps(entity_index_r2.remote(publish == "yes"), default=str))
