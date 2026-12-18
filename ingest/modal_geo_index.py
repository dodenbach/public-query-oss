"""
#9 GEO INDEX — the geographic analog of entity_index. records are partitioned by
`dataset`, and geography is a separate record_id join, so "everything in county/place X"
has no fast path (it would scan every geo partition). This builds two SORTED monoliths so
an area query prunes via row-group min/max on the geo key, then fetches the hit records
through the existing pruned _fetch_by_ids path (same pattern entity_index uses).

  geo_index_county.parquet  (county_fips, record_id, dataset)  sorted by county_fips
  geo_index_place.parquet   (place_geoid, record_id, dataset)  sorted by place_geoid

Additive + read-only w.r.t. the core store (no re-partitioning). R2-native.
  MODAL_PROFILE=YOUR_MODAL_PROFILE modal run ingest/modal_geo_index.py::run
"""
import os
import modal, os

app = modal.App("pq-geo-index")
img = modal.Image.debian_slim(python_version="3.12").pip_install("duckdb==1.1.3", "boto3")
R2 = modal.Secret.from_name("r2-credentials")


@app.function(image=img, secrets=[R2], timeout=5400, cpu=8.0, memory=65536)
def build(publish: bool = True):
    import duckdb, os, boto3
    con = duckdb.connect(config={"threads": 8})
    con.execute("SET memory_limit='52GB'; SET preserve_insertion_order=false; SET temp_directory='/tmp';")
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"SET s3_endpoint='{os.environ['R2_ENDPOINT'].replace('https://','')}';")
    con.execute(f"SET s3_access_key_id='{os.environ['R2_ACCESS_KEY_ID']}';")
    con.execute(f"SET s3_secret_access_key='{os.environ['R2_SECRET_ACCESS_KEY']}';")
    con.execute("SET s3_url_style='path'; SET s3_use_ssl=true;")
    b = os.environ.get("R2_BUCKET", "YOUR-R2-BUCKET")
    s3 = boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"], aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"], aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])
    GC = f"read_parquet('s3://{b}/pubquery/served_p/geo_county/*/*.parquet', hive_partitioning=1, union_by_name=1)"
    GP = f"read_parquet('s3://{b}/pubquery/served_p/geo_place/*/*.parquet', hive_partitioning=1, union_by_name=1)"
    REC = f"read_parquet('s3://{b}/pubquery/served_p/records/*/*.parquet', hive_partitioning=1, union_by_name=1)"
    # dataset -> dataset_type map (one dataset has exactly one type). Built from the records
    # themselves (coverage_map.json is stale, missing the assessor-lake datasets). Storing
    # dataset_type IN the index lets the serve filter + count by type at the pruned level.
    con.execute(f"""CREATE TABLE dt AS
        SELECT dataset, any_value(dataset_type) dataset_type FROM {REC} GROUP BY dataset""")
    ndt = con.execute("SELECT count(*) FROM dt").fetchone()[0]
    print(f"dataset->type map: {ndt}", flush=True)
    out = {"dataset_type_map": ndt}
    for key, src, gcol, path in [
        ("county", GC, "county_fips", "/tmp/geo_index_county.parquet"),
        ("place",  GP, "place_geoid", "/tmp/geo_index_place.parquet"),
    ]:
        # dataset comes from the hive partition; strip the %3A encoding back to ':' so it
        # matches the dataset value the serve's _partition_dirs expects. Attach dataset_type.
        con.execute(f"""COPY (
            SELECT g.{gcol}, g.record_id, replace(g.dataset,'%3A',':') AS dataset,
                   dt.dataset_type
            FROM (SELECT {gcol}, record_id, replace(dataset,'%3A',':') AS dataset FROM {src}
                  WHERE {gcol} IS NOT NULL AND {gcol} <> '' AND record_id IS NOT NULL) g
            LEFT JOIN dt USING (dataset)
            ORDER BY g.{gcol})
          TO '{path}' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 200000)""")
        rows = con.execute(f"SELECT count(*) FROM read_parquet('{path}')").fetchone()[0]
        keys = con.execute(f"SELECT count(DISTINCT {gcol}) FROM read_parquet('{path}')").fetchone()[0]
        mb = round(os.path.getsize(path) / 1e6, 1)
        out[key] = {"rows": rows, "distinct_keys": keys, "file_mb": mb}
        if publish:
            dst = f"pubquery/served/geo_index_{key}.parquet"
            try:
                s3.copy_object(Bucket=b, Key=dst + ".bak", CopySource={"Bucket": b, "Key": dst})
            except Exception:
                pass
            s3.upload_file(path, b, dst)
            out[key]["published"] = True
        print(f"geo_index_{key}: {out[key]}", flush=True)
    print(f"GEO_INDEX {out}", flush=True)
    return out


@app.local_entrypoint()
def run():
    import json
    print("GEO_INDEX:", json.dumps(build.remote(), default=str))
