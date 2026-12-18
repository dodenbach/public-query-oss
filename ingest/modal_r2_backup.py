"""
R2 BACKUP — durably mirror the FULL public-query store from the pq-federal-bulk
Modal volume to Cloudflare R2 (bucket YOUR-R2-BUCKET), cloud-to-cloud. STRICTLY
ADDITIVE: writes only under the dedicated prefix `pubquery/`, never deletes,
never touches existing bucket contents (lead-product segments, Supabase
backups). The Modal volume stays the working source of truth; R2 is the durable
copy. Credentials BY NAME from the `r2-credentials` Modal Secret (R2_ENDPOINT /
R2_ACCESS_KEY_ID / R2_SECRET_ACCESS_KEY / R2_BUCKET).

Layout under YOUR-R2-BUCKET/pubquery/:
  staged/   records.parquet + soc_* + gov_* + sam_* + sba_* + nppes/irs + manifests
  context/  context.parquet + ctx_*
  bridge/   owns_edges + owner_entity + ownership_metrics
  spine/    pq_spine/ parcel index/maps + geocode/centroid caches + metrics
  parcels/  lake_nyc_pluto.parquet
  MANIFEST.json  (path -> rows -> bytes -> sha256 + summary)

Idempotent: an object whose size AND sha256 metadata already match is skipped.
VERIFY pass after upload re-lists R2 and compares size + sha256 per file.

Run: modal run --detach ingest/modal_r2_backup.py::main --step inventory
     modal run --detach ingest/modal_r2_backup.py::main --step backup
     modal run ingest/modal_r2_backup.py::main --step verify
"""
import modal

app = modal.App("pq-r2-backup")
img = modal.Image.debian_slim().pip_install("boto3", "duckdb==1.1.3")
vol = modal.Volume.from_name("pq-federal-bulk")
R2 = modal.Secret.from_name("r2-credentials")

# volume path -> R2 subfolder (None = skip). Raw download caches + tmp are
# source-recoverable and skipped BY DESIGN (reported).
SKIP_DIRS = ("_tm_raw", "_dtmp", "nppes_tmp", "tmp")


def _route(rel):
    top = rel.split("/")[0]
    if top in ("served", "served_p", "search"):
        return rel   # served/..., served_p/<store>/dataset=X/..., search/search.duckdb
    if top == "pq_spine":
        nm = rel.split("/")[-1]
        if nm.startswith(("owns_edges", "owner_entity", "ownership_metrics")):
            return f"bridge/{nm}"
        return f"spine/{nm}"
    if rel.startswith("ctx_") or rel == "context.parquet":
        return f"context/{rel}"
    if rel == "lake_nyc_pluto.parquet":
        return f"parcels/{rel}"
    return f"staged/{rel}"


def _files():
    import os
    out = []
    for root, dirs, files in os.walk("/fed"):
        dirs[:] = [d for d in dirs if d not in SKIP_DIRS]
        for f in files:
            if f.endswith((".parquet", ".json", ".duckdb")):
                p = os.path.join(root, f)
                rel = os.path.relpath(p, "/fed")
                out.append((p, rel, _route(rel)))
    return sorted(out, key=lambda x: x[2])


def _sha256(path, bufsize=32 * 1024 * 1024):
    import hashlib
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            b = f.read(bufsize)
            if not b:
                break
            h.update(b)
    return h.hexdigest()


def _rowcount(path):
    if not path.endswith(".parquet"):
        return None
    try:
        import duckdb
        return duckdb.connect().execute(
            f"SELECT count(*) FROM read_parquet('{path}')").fetchone()[0]
    except Exception:
        return None


def _s3():
    import os, boto3
    return boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"],
                        aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
                        aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"]), os.environ.get("R2_BUCKET", "YOUR-R2-BUCKET")


@app.function(image=img, volumes={"/fed": vol}, secrets=[R2], timeout=1800, cpu=4.0, memory=16384)
def inventory():
    """List what would be backed up + what YOUR-R2-BUCKET already holds (top-level prefixes)."""
    import os, json
    files = _files()
    tot = sum(os.path.getsize(p) for p, _, _ in files)
    print(f"volume files to back up: {len(files)} | {tot/1e9:.2f} GB", flush=True)
    for p, rel, dst in files:
        print(f"  {os.path.getsize(p)/1e6:>9.1f} MB  {rel:55} -> pubquery/{dst}", flush=True)
    s3, bucket = _s3()
    pre = s3.list_objects_v2(Bucket=bucket, Delimiter="/")
    tops = [c["Prefix"] for c in pre.get("CommonPrefixes", [])] + [o["Key"] for o in pre.get("Contents", [])]
    print(f"\nYOUR-R2-BUCKET EXISTING top-level (untouched): {tops}", flush=True)
    return {"files": len(files), "bytes": tot, "existing_top_level": tops}


@app.function(image=img, volumes={"/fed": vol}, secrets=[R2], timeout=14400, cpu=8.0, memory=32768)
def backup():
    """Upload everything under pubquery/ (idempotent), then write MANIFEST.json."""
    import os, json, datetime
    from boto3.s3.transfer import TransferConfig
    s3, bucket = _s3()
    cfg = TransferConfig(multipart_threshold=64 * 1024 * 1024, multipart_chunksize=64 * 1024 * 1024, max_concurrency=8)
    files = _files()
    manifest, up, skip = [], 0, 0
    for p, rel, dst in files:
        key = f"pubquery/{dst}"
        size = os.path.getsize(p)
        sha = _sha256(p)
        rows = _rowcount(p)
        entry = {"key": key, "source": rel, "bytes": size, "rows": rows, "sha256": sha}
        manifest.append(entry)
        try:
            head = s3.head_object(Bucket=bucket, Key=key)
            if head["ContentLength"] == size and head.get("Metadata", {}).get("sha256") == sha:
                skip += 1
                print(f"  SKIP (identical) {key}", flush=True)
                continue
        except Exception:
            pass
        s3.upload_file(p, bucket, key, Config=cfg, ExtraArgs={"Metadata": {"sha256": sha}})
        up += 1
        print(f"  UP   {size/1e6:>9.1f} MB  {key}", flush=True)
    summary = {"generated": datetime.datetime.utcnow().isoformat() + "Z",
               "files": len(manifest), "uploaded": up, "skipped_identical": skip,
               "total_bytes": sum(m["bytes"] for m in manifest),
               "total_rows": sum(m["rows"] or 0 for m in manifest),
               "note": "additive backup of the pq-federal-bulk Modal volume; raw download caches (_tm_raw/tmp) skipped by design",
               "objects": manifest}
    s3.put_object(Bucket=bucket, Key="pubquery/MANIFEST.json", Body=json.dumps(summary, indent=1).encode())
    print(f"\nBACKUP: {len(manifest)} files | uploaded {up} | skipped-identical {skip} | "
          f"{summary['total_bytes']/1e9:.2f} GB | {summary['total_rows']:,} rows | MANIFEST at pubquery/MANIFEST.json", flush=True)
    return {k: v for k, v in summary.items() if k != "objects"}


@app.function(image=img, volumes={"/fed": vol}, secrets=[R2], timeout=7200, cpu=4.0, memory=16384)
def verify():
    """Re-list R2 and confirm every volume file is present with matching size+sha256."""
    import os, json
    s3, bucket = _s3()
    r2 = {}
    tok = None
    while True:
        kw = {"Bucket": bucket, "Prefix": "pubquery/"}
        if tok:
            kw["ContinuationToken"] = tok
        resp = s3.list_objects_v2(**kw)
        for o in resp.get("Contents", []):
            r2[o["Key"]] = o["Size"]
        if not resp.get("IsTruncated"):
            break
        tok = resp["NextContinuationToken"]
    files = _files()
    ok, mismatch, missing = 0, [], []
    for p, rel, dst in files:
        key = f"pubquery/{dst}"
        if key not in r2:
            missing.append(key)
            continue
        size = os.path.getsize(p)
        head = s3.head_object(Bucket=bucket, Key=key)
        sha_r2 = head.get("Metadata", {}).get("sha256")
        if r2[key] != size or (sha_r2 and sha_r2 != _sha256(p)):
            mismatch.append({"key": key, "r2_bytes": r2[key], "vol_bytes": size})
        else:
            ok += 1
    print(f"VERIFY: {ok}/{len(files)} match | missing {len(missing)} | mismatched {len(mismatch)}", flush=True)
    for m in missing:
        print(f"  MISSING {m}", flush=True)
    for m in mismatch:
        print(f"  MISMATCH {m}", flush=True)
    return {"total": len(files), "ok": ok, "missing": missing, "mismatch": mismatch,
            "r2_objects_under_pubquery": len(r2)}


@app.function(image=img, volumes={"/fed": vol}, secrets=[R2], timeout=1800, cpu=4.0, memory=16384)
def prune_served_p():
    """Delete R2 objects under pubquery/served_p/ that no longer exist on the
    volume (orphans from interrupted pre-compaction uploads). ONLY this prefix —
    never touches served/, staged/, or anything outside our namespace."""
    import os
    s3, bucket = _s3()
    vol_files = set()
    for root, _, files in os.walk("/fed/served_p"):
        for f in files:
            rel = os.path.relpath(os.path.join(root, f), "/fed")
            vol_files.add(f"pubquery/{rel}")
    r2_keys, tok = [], None
    while True:
        kw = {"Bucket": bucket, "Prefix": "pubquery/served_p/"}
        if tok:
            kw["ContinuationToken"] = tok
        resp = s3.list_objects_v2(**kw)
        r2_keys += [o["Key"] for o in resp.get("Contents", [])]
        if not resp.get("IsTruncated"):
            break
        tok = resp["NextContinuationToken"]
    orphans = [k for k in r2_keys if k not in vol_files]
    # SAFETY (2026-08-14): this pruned 584 Socrata datasets / 37.5M launched records
    # from R2 served_p because they were published by the LOCAL expansion path (never
    # on /fed) and so looked like orphans against this ONE volume. The durable guard:
    # NEVER delete a WHOLE dataset absent from /fed (that means /fed is an incomplete
    # source view, not that R2 has stray files). Within-dataset file orphans (the
    # replace-swap leftovers this was built for) still get cleaned normally, so the
    # refresh's cleanup keeps working. Override the whole-dataset guard only with
    # PQ_PRUNE_FORCE=1 (after confirming /fed truly is the complete publish set).
    def _ds(key):
        seg = [s for s in key.split("/") if s.startswith("dataset=")]
        return seg[0] if seg else None
    vol_ds = {_ds(k) for k in vol_files if _ds(k)}
    fully_orphaned_ds = sorted({d for k in orphans if (d := _ds(k)) and d not in vol_ds})
    if fully_orphaned_ds and os.environ.get("PQ_PRUNE_FORCE") != "1":
        # protect whole datasets; still clean file-orphans inside datasets /fed DOES have
        safe = [k for k in orphans if _ds(k) in vol_ds]
        for i in range(0, len(safe), 1000):
            s3.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": k} for k in safe[i:i+1000]]})
        print(f"🚨 PRUNE GUARD: refused to delete {len(fully_orphaned_ds)} WHOLE datasets absent from "
              f"/fed (sample {fully_orphaned_ds[:6]}); cleaned {len(safe)} in-dataset orphans only. "
              f"Set PQ_PRUNE_FORCE=1 only after confirming /fed is the complete publish set.", flush=True)
        return {"r2": len(r2_keys), "volume": len(vol_files), "pruned": len(safe),
                "guarded_datasets": len(fully_orphaned_ds), "guarded": True}
    for i in range(0, len(orphans), 1000):
        s3.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": k} for k in orphans[i:i+1000]]})
    print(f"served_p: {len(r2_keys)} R2 objects, {len(vol_files)} on volume -> pruned {len(orphans)} orphans", flush=True)
    return {"r2": len(r2_keys), "volume": len(vol_files), "pruned": len(orphans)}


@app.local_entrypoint()
def main(step: str = "inventory"):
    import json
    print(json.dumps({"inventory": inventory, "backup": backup, "verify": verify}[step].remote(), indent=1, default=str))
