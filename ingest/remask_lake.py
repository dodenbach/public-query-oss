#!/usr/bin/env python3
"""FULL-LAKE re-mask, per-dataset, streaming — the job that runs in the CF Container next to R2
(off Modal, off the RAM/disk-constrained local machine). For each dataset partition in the raw R2
records lake it: reads the partition, applies the serve's EXACT mask (store._view_sql + the parallel
store._mask_attributes pass — parity-verified byte-identical to the serial mask), and APPENDS the
person-safe rows to the gold.records Iceberg table. Bounded memory: one dataset at a time.

Reuses the proven engine from mask_at_write_parallel (same store._mask_attributes = same person-
safety guarantee; parallelism + column-replace only). Idempotent-ish: pass --datasets to re-mask a
subset (e.g. a resume), --dry-run to list what would run without touching R2/catalog.

ENV:
  R2_S3_ENDPOINT           e.g. https://<acct>.r2.cloudflarestorage.com   (DuckDB httpfs)
  R2_ACCESS_KEY_ID / R2_SECRET_ACCESS_KEY                                 (DuckDB httpfs read)
  CF_R2_TOKEN              CF API token, R2 Data Catalog rw               (pyiceberg append)
  LAKE_URI                 default s3://YOUR-R2-BUCKET/pubquery/served_p/records
  MASK_WORKERS             default = cpu_count
Run (in the container, or locally with creds for a single-dataset test):
  MASK_WORKERS=4 python ingest/remask_lake.py [--datasets a,b,c] [--dry-run] [--limit N]
"""
import os, sys, time
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "server"))
from mask_at_write_parallel import _mask_worker  # SAME worker = SAME mask = parity

LAKE_URI = os.environ.get("LAKE_URI", "s3://YOUR-R2-BUCKET/pubquery/served_p/records")
NS = "gold"
TBL = os.environ.get("GOLD_TBL", "records")   # override to a throwaway for end-to-end tests
WAREHOUSE = os.environ.get("WAREHOUSE", "YOUR_CF_ACCOUNT_ID_YOUR-R2-BUCKET")
CATALOG_URI = os.environ.get(
    "CATALOG_URI", "https://catalog.cloudflarestorage.com/YOUR_CF_ACCOUNT_ID/YOUR-R2-BUCKET")

# canonical projection (must match ingest/register_gold_iceberg.py so appends share one schema)
COLS = ["record_id", "dataset", "dataset_type", "entity_name", "entity_key", "title", "attributes",
        "jurisdiction", "address", "address_base", "parcel", "event_date", "amount", "status",
        "key_type", "confidence", "lat", "lon", "provenance", "source_dataset", "source_license",
        "source_url", "pulled_at"]
_CAST = {"address": "VARCHAR", "address_base": "VARCHAR", "parcel": "VARCHAR", "status": "VARCHAR",
         "amount": "DOUBLE", "lat": "DOUBLE", "lon": "DOUBLE", "confidence": "DOUBLE"}


def _sel():
    parts = []
    for c in COLS:
        if c == "event_date":
            parts.append('TRY_CAST(CAST("event_date" AS VARCHAR) AS DATE) AS "event_date"')
        elif c in _CAST:
            parts.append(f'CAST("{c}" AS {_CAST[c]}) AS "{c}"')
        else:
            parts.append(f'"{c}"')
    return ", ".join(parts)


def _canon(read_expr):
    return ("(SELECT * REPLACE("
            "CAST(entity_name AS VARCHAR) AS entity_name,"
            "CAST(entity_key AS VARCHAR) AS entity_key,"
            "CAST(title AS VARCHAR) AS title,"
            "CAST(attributes AS VARCHAR) AS attributes) "
            f"FROM {read_expr})")


def main():
    import duckdb, store
    import pyarrow as pa
    from multiprocessing import Pool

    args = sys.argv[1:]
    dry = "--dry-run" in args
    only = None
    for i, a in enumerate(args):
        if a == "--datasets":
            only = set(args[i + 1].split(","))
    limit = None
    for i, a in enumerate(args):
        if a == "--limit":
            limit = int(args[i + 1])
    workers = int(os.environ.get("MASK_WORKERS", os.cpu_count() or 4))
    BATCH_ROWS = int(os.environ.get("BATCH_ROWS", "1000000"))  # stream big datasets in row-batches
    # Probe multiprocessing ONCE. Some container runtimes (e.g. CF Containers) ship no /dev/shm, so
    # Pool()'s POSIX semaphores fail with ENOENT. Rather than error every dataset and write nothing,
    # degrade to serial (proven, same _mask_worker = same parity) and press on.
    if workers > 1:
        try:
            with Pool(1) as _p:
                _p.map(int, [1])
        except Exception as e:
            print(f"[remask-lake] parallel unavailable ({type(e).__name__}: {str(e)[:80]}); "
                  f"degrading to serial", flush=True)
            workers = 1

    con = duckdb.connect()
    con.execute("PRAGMA memory_limit='6GB'")
    # R2 httpfs for reading the raw parquet lake
    ep = os.environ.get("R2_S3_ENDPOINT", "")
    ak = os.environ.get("R2_ACCESS_KEY_ID", "")
    sk = os.environ.get("R2_SECRET_ACCESS_KEY", "")
    if ep:
        con.execute("INSTALL httpfs; LOAD httpfs;")
        host = ep.replace("https://", "").replace("http://", "")
        con.execute(f"SET s3_endpoint='{host}'; SET s3_region='auto'; SET s3_url_style='path';")
        con.execute(f"SET s3_access_key_id='{ak}'; SET s3_secret_access_key='{sk}';")
        # A stalled R2 range request on a big single-file dataset (e.g. the 47.5M cthru file) otherwise
        # hangs the container FOREVER (running, 0 rows). Bound each request so a stall becomes a
        # retryable error instead: the per-dataset retry below then re-attempts, and a truly bad
        # dataset errors out cleanly rather than wedging the whole shard.
        for stmt in ("SET http_timeout=60000", "SET http_retries=5", "SET http_retry_backoff=2",
                     "SET http_keep_alive=false"):
            try: con.execute(stmt)
            except Exception: pass

    con.execute(store._MACROS)

    rebuild = "--rebuild" in args
    resume = "--resume" in args   # skip datasets already present in the target table (idempotent re-run)

    # 1) enumerate partition DIRECTORIES via glob (dataset values contain ':' which the hive path
    #    URL-encodes as %3A, so we read the ENCODED dir directly rather than reconstruct it).
    files = con.execute(f"SELECT file FROM glob('{LAKE_URI}/*/*.parquet')").fetchall()
    parts = sorted({f[0].rsplit("/", 1)[0] for f in files})   # distinct 'dataset=ENCODED' dirs
    if only:
        # match on the DECODED dataset value carried in each dir name
        from urllib.parse import unquote
        parts = [p for p in parts if unquote(p.rsplit("dataset=", 1)[-1]) in only]
    if limit:
        parts = parts[:limit]
    print(f"[remask-lake] {len(parts)} dataset partitions; workers={workers}; dry={dry} rebuild={rebuild}",
          flush=True)
    if dry:
        from urllib.parse import unquote
        for p in parts:
            print("   would re-mask:", unquote(p.rsplit("dataset=", 1)[-1]))
        return

    # STATUS to R2 — container stdout is NOT visible via `wrangler tail`, so persist progress/errors
    # to an R2 object we can read directly with duckdb. Best-effort; never fatal itself.
    STATUS = os.environ.get("STATUS_URI", "s3://YOUR-R2-BUCKET/pubquery/_remask_status.parquet")
    def report(msg):
        m = str(msg).replace("'", "''")[:6000]
        print("[remask-lake]", str(msg)[:500], flush=True)
        try:
            con.execute(f"COPY (SELECT now()::VARCHAR AS ts, '{m}' AS msg) TO '{STATUS}' (FORMAT PARQUET)")
        except Exception:
            pass

    try:
        from pyiceberg.catalog.rest import RestCatalog
        from urllib.parse import unquote
        import traceback
        token = os.environ.get("CF_R2_TOKEN") or (
            open(os.path.expanduser("~/.of_spike_token")).read().strip()
            if os.path.exists(os.path.expanduser("~/.of_spike_token")) else None)
        if not token:
            report("FATAL: CF_R2_TOKEN required"); sys.exit(1)
        catalog = RestCatalog(name="of_remask", warehouse=WAREHOUSE, uri=CATALOG_URI, token=token)
        catalog.create_namespace_if_not_exists(NS)
        report(f"catalog ok; {len(parts)} partitions; workers={workers}; rebuild={rebuild}; tbl={TBL}")
        if rebuild:
            ref = con.execute(f"SELECT {_sel()} FROM read_parquet('{parts[0]}/*.parquet', hive_partitioning=1) LIMIT 0").fetch_arrow_table()
            try: catalog.drop_table((NS, TBL))
            except Exception: pass
            catalog.create_table((NS, TBL), schema=ref.schema)
            report(f"created fresh {NS}.{TBL}")
        tbl = catalog.load_table((NS, TBL))

        # RESUME: skip datasets already present in the target table (idempotent re-run of a shard that
        # hung or died partway). Fully-written datasets are skipped; a dataset left partial by a
        # mid-stream death is caught by the per-dataset exact-count gate downstream, not here.
        done_set = set()
        if resume:
            try:
                fps = [f.file.file_path for f in tbl.scan().plan_files()]
                if fps:
                    done_set = {r[0] for r in con.execute(
                        f"SELECT DISTINCT dataset FROM read_parquet({fps})").fetchall()}
                report(f"resume: {len(done_set)} datasets present, skipping them")
            except Exception:
                report("resume: could not read existing datasets; processing all")

        total, errs, skipped = 0, 0, 0
        t_all = time.time()
        for di, part in enumerate(parts, 1):
            t0 = time.time()
            ds = unquote(part.rsplit("dataset=", 1)[-1])
            if resume and ds in done_set:
                skipped += 1
                continue
            attempt = 0
            while True:
                attempt += 1
                nread, nout = 0, 0
                try:
                    rd = _canon(f"read_parquet('{part}/*.parquet', hive_partitioning=1)")
                    con.execute(store._view_sql("gm", rd, "", "", False, False))
                    # STREAM in bounded row-batches (peak memory = one batch, not one dataset) so the
                    # giant partitions fit a 12 GiB container. SAME _mask_worker = parity preserved.
                    reader = con.execute(f"SELECT {_sel()} FROM gm").fetch_record_batch(BATCH_ROWS)
                    for rb in reader:
                        at = pa.Table.from_batches([rb])
                        nread += at.num_rows
                        if at.num_rows and "attributes" in at.column_names:
                            blobs = at.column("attributes").to_pylist()
                            if workers <= 1:
                                newattr = _mask_worker(blobs)            # serial, no Pool
                            else:
                                chunk = max(2000, len(blobs) // (workers * 8) + 1)
                                chunks = [blobs[i:i + chunk] for i in range(0, len(blobs), chunk)]
                                with Pool(workers) as pool:
                                    masked = pool.map(_mask_worker, chunks)
                                newattr = [x for mc in masked for x in mc]
                            at = at.set_column(at.column_names.index("attributes"),
                                               "attributes", pa.array(newattr, type=pa.string()))
                        if at.num_rows:
                            tbl.append(at)
                            nout += at.num_rows
                    total += nout
                    line = f"[{di}/{len(parts)}] {ds}: read {nread:,} -> +{nout:,} (tot {total:,}) {time.time()-t0:.1f}s"
                    print("[remask-lake]", line, flush=True)
                    if di == 1 or di % 25 == 0:
                        report(line)
                    break  # success
                except Exception:
                    # Retry ONLY if nothing was appended yet (a stalled/failed initial read) — that is
                    # safe from duplicates. A mid-stream failure (nout>0) is not retried.
                    if nout == 0 and attempt < 3:
                        print(f"[remask-lake] retry {ds} attempt {attempt} (read failed clean)", flush=True)
                        time.sleep(2)
                        continue
                    errs += 1
                    report(f"DATASET-ERROR {ds} (attempt {attempt}, nout={nout}): {traceback.format_exc()[-1500:]}")
                    break
        report(f"DONE total={total:,} datasets={len(parts)} skipped={skipped} errs={errs} in {time.time()-t_all:.0f}s")
    except Exception:
        import traceback as _tb
        report(f"FATAL: {_tb.format_exc()[-2500:]}")
        raise


if __name__ == "__main__":
    main()
