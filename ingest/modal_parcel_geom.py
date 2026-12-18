"""
#6 pilot publish — combine the LOCALLY-harvested parcel-polygon parquets and write the
served parcel_geometry layer to R2. The harvest itself is local (free, ArcGIS is public
HTTP); this only ships the small result. Additive, read-only w.r.t. the core store.

  MODAL_PROFILE=YOUR_MODAL_PROFILE modal run ingest/modal_parcel_geom.py::run
"""
import os
import modal, os

app = modal.App("pq-parcel-geom")
HERE = os.path.dirname(os.path.abspath(__file__))
GEOM_DIR = os.environ.get("PQ_WORK_DIR", "./work/x7/parcel_geom")
img = (modal.Image.debian_slim(python_version="3.12")
       .pip_install("duckdb==1.1.3", "boto3")
       .add_local_dir(GEOM_DIR, remote_path="/data/parcel_geom", copy=True))
R2 = modal.Secret.from_name("r2-credentials")


@app.function(image=img, secrets=[R2], timeout=1800, cpu=4.0, memory=16384)
def publish():
    import duckdb, os
    con = duckdb.connect(); con.execute("SET memory_limit='12GB'; SET temp_directory='/tmp';")
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"SET s3_endpoint='{os.environ['R2_ENDPOINT'].replace('https://','')}';")
    con.execute(f"SET s3_access_key_id='{os.environ['R2_ACCESS_KEY_ID']}';")
    con.execute(f"SET s3_secret_access_key='{os.environ['R2_SECRET_ACCESS_KEY']}';")
    con.execute("SET s3_url_style='path'; SET s3_use_ssl=true;")
    b = os.environ.get("R2_BUCKET", "YOUR-R2-BUCKET")
    # combine every harvested county; dedupe per (state, parcel_id). Sorted by parcel_id
    # so a parcel lookup prunes via row-group stats.
    con.execute("""CREATE TABLE pg AS
        SELECT state, county, parcel_id, geometry_wkt, lat, lon
        FROM read_parquet('/data/parcel_geom/*.parquet')
        WHERE parcel_id IS NOT NULL AND geometry_wkt IS NOT NULL
        QUALIFY row_number() OVER (PARTITION BY state, parcel_id ORDER BY county) = 1""")
    n = con.execute("SELECT count(*) FROM pg").fetchone()[0]
    counties = con.execute("SELECT DISTINCT state, county FROM pg ORDER BY 1,2").fetchall()
    con.execute(f"""COPY (SELECT * FROM pg ORDER BY parcel_id)
        TO 's3://{b}/pubquery/served/parcel_geometry.parquet' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 50000)""")
    out = {"parcels": n, "counties": [f"{s}/{c}" for s, c in counties]}
    print(f"PARCEL_GEOMETRY {out}", flush=True)
    return out


@app.local_entrypoint()
def run():
    import json
    print("PARCEL_GEOM:", json.dumps(publish.remote(), default=str))
