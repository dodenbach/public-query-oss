"""
INCIDENT RESTORE 2026-08-15: the daily prune_served_p (old unguarded version — the
guard was committed but pq-r2-backup wasn't redeployed) deleted 623 records datasets
+ geo_county/geo_place/canonical_map from R2 (everything published directly to R2, not
on /fed). The pq-serve-cache volume is the complete copy (prune never touches it; the
live serve reads it, so users were unaffected). This copies cache served_p -> R2 for
any dataset missing from R2. Skip-existing (safe, resumable, never overwrites).

  MODAL_PROFILE=publicquery modal run ingest/restore_r2_from_cache.py::run
"""
import modal, os

app = modal.App("pq-restore-cache")
img = modal.Image.debian_slim(python_version="3.12").pip_install("boto3")
R2 = modal.Secret.from_name("r2-credentials")
cache = modal.Volume.from_name("pq-serve-cache")
STORES = ["records", "canonical_map", "geo_county", "geo_place"]


@app.function(image=img, secrets=[R2], volumes={"/cache": cache}, timeout=7200, cpu=8.0, memory=16384)
def restore():
    import boto3, os
    from concurrent.futures import ThreadPoolExecutor
    try:
        cache.reload()
    except Exception:
        pass
    b = os.environ.get("R2_BUCKET", "YOUR-R2-BUCKET")
    s3 = boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"], aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"], aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])
    pg = s3.get_paginator("list_objects_v2")
    summary = {}
    for store in STORES:
        base = f"/cache/served_p/{store}"
        if not os.path.isdir(base):
            summary[store] = {"skipped": "no cache dir"}; continue
        # R2 keys already present (skip)
        r2keys = set()
        for p in pg.paginate(Bucket=b, Prefix=f"pubquery/served_p/{store}/"):
            r2keys |= {o["Key"] for o in p.get("Contents", [])}
        tasks = []
        for d in os.listdir(base):
            if not d.startswith("dataset="):
                continue
            dd = os.path.join(base, d)
            if not os.path.isdir(dd):
                continue
            for f in os.listdir(dd):
                if not f.endswith(".parquet"):
                    continue
                key = f"pubquery/served_p/{store}/{d}/{f}"
                if key in r2keys:
                    continue
                tasks.append((os.path.join(dd, f), key))
        def up(t):
            local, key = t
            s3.upload_file(local, b, key)
            return 1
        n = 0
        with ThreadPoolExecutor(max_workers=16) as ex:
            n = sum(ex.map(up, tasks))
        summary[store] = {"restored_files": n}
        print(f"{store}: restored {n} files", flush=True)
    return summary


@app.local_entrypoint()
def run():
    import json
    print("RESTORE:", json.dumps(restore.remote(), default=str))
