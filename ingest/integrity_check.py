"""
DATA-INTEGRITY CHECK (reliability block #1). Compares the three views of the served
set that must always agree, and FAILS loudly on divergence:

  1. R2 pubquery/served_p/ (SOURCE OF TRUTH)
  2. the live serve cache volume pq-serve-cache (what users actually query)
  3. geo coverage (geo_county/geo_place should track the records set)

This exact check would have caught the 2026-08-14 prune incident on day one
(prune_served_p deleted 584 Socrata datasets from R2 while the cache kept serving
them). See memory: pq-served-p-prune-incident.

Runs daily on Modal (no dependence on a local machine); writes a report to
R2 pubquery/integrity/ and prints ALERT lines on any FAIL. Also runnable on demand:
  MODAL_PROFILE=publicquery modal run ingest/integrity_check.py::run
"""
import modal, os

app = modal.App("pq-integrity")
img = modal.Image.debian_slim(python_version="3.12").pip_install("duckdb==1.1.3", "boto3")
R2 = modal.Secret.from_name("r2-credentials")
cache = modal.Volume.from_name("pq-serve-cache")

# stores whose R2 partitioned set must match the cache (records is the critical one)
STORES = ["records", "canonical_map", "parcel_map", "geo_county", "geo_place"]
# records/datasets divergence tolerance before FAIL (0 = must be exact for datasets)
REC_TOL = 0.0   # records must match exactly (same snapshot)


def _con():
    import duckdb, os
    con = duckdb.connect(); con.execute("SET memory_limit='12GB'; INSTALL httpfs; LOAD httpfs;")
    con.execute(f"SET s3_endpoint='{os.environ['R2_ENDPOINT'].replace('https://','')}';")
    con.execute(f"SET s3_access_key_id='{os.environ['R2_ACCESS_KEY_ID']}';")
    con.execute(f"SET s3_secret_access_key='{os.environ['R2_SECRET_ACCESS_KEY']}';")
    con.execute("SET s3_url_style='path'; SET s3_use_ssl=true;")
    return con


def _s3():
    import boto3, os
    return boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"],
                        aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
                        aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"]), os.environ.get("R2_BUCKET", "YOUR-R2-BUCKET")


@app.function(image=img, secrets=[R2], volumes={"/cache": cache}, timeout=900, cpu=4.0, memory=16384)
def check():
    import os
    try:
        cache.reload()
    except Exception:
        pass
    con = _con(); s3, b = _s3(); pg = s3.get_paginator("list_objects_v2")

    def r2_ds(store):
        s = set()
        for p in pg.paginate(Bucket=b, Prefix=f"pubquery/served_p/{store}/", Delimiter="/"):
            for cp in p.get("CommonPrefixes", []):
                if "dataset=" in cp["Prefix"]:
                    s.add(cp["Prefix"].split("dataset=", 1)[1].rstrip("/"))  # encoded dataset name
        return s

    def cache_ds(store):
        p = f"/cache/served_p/{store}"
        if not os.path.isdir(p):
            return set()
        return {d.split("dataset=", 1)[1] for d in os.listdir(p) if d.startswith("dataset=")}

    def recs(path):
        try:
            return con.execute(f"SELECT count(*) FROM read_parquet('{path}', hive_partitioning=1, union_by_name=1)").fetchone()[0]
        except Exception:
            return None

    checks = []
    def add(name, ok, detail):
        checks.append({"check": name, "status": "PASS" if ok else "FAIL", "detail": detail})

    # 1) records: R2 datasets == cache datasets, R2 records == cache records
    r2r, car = r2_ds("records"), cache_ds("records")
    add("records.datasets_match", r2r == car,
        {"r2": len(r2r), "cache": len(car), "in_cache_not_r2": sorted(car - r2r)[:10],
         "in_r2_not_cache": sorted(r2r - car)[:10]})
    r2n = recs(f"s3://{b}/pubquery/served_p/records/*/*.parquet")
    can = recs("/cache/served_p/records/*/*.parquet")
    add("records.count_match", r2n is not None and r2n == can, {"r2_records": r2n, "cache_records": can})

    # 2) other stores: R2 datasets == cache datasets
    for st in ("canonical_map", "parcel_map", "geo_county", "geo_place"):
        a, c = r2_ds(st), cache_ds(st)
        add(f"{st}.datasets_match", a == c, {"r2": len(a), "cache": len(c),
            "in_cache_not_r2": sorted(c - a)[:6], "in_r2_not_cache": sorted(a - c)[:6]})

    # 3) geo coverage sanity: geo_county datasets should be a SUBSET of records datasets
    #    (every geo dataset must correspond to a real records dataset) and non-trivial.
    gc = r2_ds("geo_county")
    add("geo_county.subset_of_records", gc.issubset(r2r) and len(gc) > 0,
        {"geo_county_datasets": len(gc), "orphan_geo_datasets": sorted(gc - r2r)[:6]})

    # 4) GEO FRESHNESS (records-vs-geo drift): a records partition refreshed AFTER geo
    #    last processed it means county/place FIPS is stale for that dataset. Detects the
    #    exact "records moved, geo didn't follow" case that folding-into-the-pipeline
    #    prevents. tag matches pip_batched: md5("pubquery/served_p/records/dataset=X/").
    import hashlib
    rec_mtime = {}   # dataset-prefix -> max object LastModified
    for p in pg.paginate(Bucket=b, Prefix="pubquery/served_p/records/"):
        for o in p.get("Contents", []):
            if not o["Key"].endswith(".parquet"):
                continue
            seg = [s for s in o["Key"].split("/") if s.startswith("dataset=")]
            if not seg:
                continue
            pref = f"pubquery/served_p/records/{seg[0]}/"
            t = o["LastModified"]
            if pref not in rec_mtime or t > rec_mtime[pref]:
                rec_mtime[pref] = t
    done_mtime = {}  # tag -> _done marker LastModified
    for p in pg.paginate(Bucket=b, Prefix="pubquery/staging/geo/_done/"):
        for o in p.get("Contents", []):
            done_mtime[o["Key"].rsplit("/", 1)[-1]] = o["LastModified"]
    stale = []
    for pref, rmt in rec_mtime.items():
        tag = hashlib.md5(pref.encode()).hexdigest()[:12]
        dmt = done_mtime.get(tag)
        if dmt is None or rmt > dmt:
            stale.append(pref.split("dataset=", 1)[1].rstrip("/"))
    add("geo.freshness", len(stale) == 0,
        {"stale_datasets": len(stale), "sample": sorted(stale)[:8],
         "fix": "re-run modal_geo_pip::batched + batched_place (resumable) then do_publish"})

    # 5) ENTITY INDEX PARITY (2026-09-08). entity_index is a derived cache of
    #    served_p/canonical_map that /entity resolves membership through; when it lags
    #    the map, /entity silently returns wrong records. The 2026-08-16 index left
    #    58% of indexable entities missing records because its rebuild was in no publish
    #    chain and nothing checked it. This compares the index manifest's recorded
    #    canonical_map fingerprint to the LIVE map. Construction matches
    #    modal_entity_index.py::_cmap_fingerprint and hosted.py exactly, so all three agree.
    import json as _json, hashlib as _hl

    def _cmap_fp():
        objs = []
        for p in pg.paginate(Bucket=b, Prefix="pubquery/served_p/canonical_map/"):
            for o in p.get("Contents", []):
                if o["Key"].endswith(".parquet"):
                    objs.append((o["Key"], o.get("ETag", "").strip('"'), int(o.get("Size") or 0)))
        objs.sort()
        mat = _json.dumps([[k, e, s] for k, e, s in objs], separators=(",", ":")).encode()
        return _hl.sha256(mat).hexdigest()

    try:
        man = _json.loads(s3.get_object(
            Bucket=b, Key="pubquery/served/entity_index.manifest.json")["Body"].read())
    except Exception as ex:
        man = None
        add("entity_index.freshness", False, {
            "error": f"no manifest: {str(ex)[:80]}",
            "note": "entity_index is unmanaged (its builder was never in the publish chain); "
                    "this FAIL is expected until the hardened builder runs once with --publish",
            "fix": "modal run ingest/modal_entity_index.py::build --publish"})
    if man is not None:
        # (a) manifest -> live canonical_map: is the index CURRENT?
        try:
            idx_sha = (man.get("canonical_map_fingerprint") or {}).get("sha256")
            live_sha = _cmap_fp()
            add("entity_index.freshness", idx_sha is not None and idx_sha == live_sha, {
                "index_built": man.get("built_utc"),
                "index_cmap_newest": (man.get("canonical_map_fingerprint") or {}).get("newest_object"),
                "match": idx_sha == live_sha,
                "fix": "rebuild via modal_entity_index::build --publish"})
        except Exception as ex:
            add("entity_index.freshness", False, {"error": f"freshness check failed: {str(ex)[:80]}"})
        # (b) manifest -> served entity_index object: does the DEPLOYED index match the
        #     manifest that describes it? Catches a partial/mismatched or rolled-back
        #     index that the (a) check alone would pass (the external reviewer 2026-09-08).
        try:
            ih = s3.head_object(Bucket=b, Key="pubquery/served/entity_index.parquet")
            r2_size = int(ih["ContentLength"])
            r2_etag = ih.get("ETag", "").strip('"')
            size_ok = man.get("index_r2_size") == r2_size
            # tolerate manifests written before etag capture (index_r2_etag absent)
            etag_ok = man.get("index_r2_etag") in (None, r2_etag)
            add("entity_index.artifact_match", size_ok and etag_ok, {
                "manifest_size": man.get("index_r2_size"), "r2_size": r2_size,
                "manifest_etag": man.get("index_r2_etag"), "r2_etag": r2_etag,
                "fix": "republish so index and manifest are a matched pair"})
        except Exception as ex:
            add("entity_index.artifact_match", False, {"error": f"artifact check failed: {str(ex)[:80]}"})

    status = "PASS" if all(c["status"] == "PASS" for c in checks) else "FAIL"
    report = {"status": status, "checks": checks}
    # persist + alert
    import json
    body = json.dumps(report, default=str, indent=1).encode()
    try:
        s3.put_object(Bucket=b, Key="pubquery/integrity/last_report.json", Body=body)
    except Exception as e:
        print(f"report write failed: {str(e)[:80]}", flush=True)
    if status == "FAIL":
        print("=== INTEGRITY ALERT: FAIL ===", flush=True)
        for c in checks:
            if c["status"] == "FAIL":
                print(f"  FAIL {c['check']}: {c['detail']}", flush=True)
    else:
        print(f"integrity PASS: {len(checks)} checks", flush=True)
    return report


# daily autonomous run on Modal (writes report to R2, prints ALERT on FAIL)
@app.function(image=img, secrets=[R2], volumes={"/cache": cache}, timeout=900,
              cpu=4.0, memory=16384, schedule=modal.Cron("0 13 * * *"))
def scheduled():
    return check.local()


@app.local_entrypoint()
def run():
    import json
    print("INTEGRITY:", json.dumps(check.remote(), default=str))
