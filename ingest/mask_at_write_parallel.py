#!/usr/bin/env python3
"""PARALLEL mask-at-write — full-lake scale. Same mask as ingest/mask_at_write.py, but:
  - STEP 2 (per-row Python _mask_attributes) is fanned across CPU cores, and
  - the masked attributes are written by REPLACING the arrow column in one pass (no rowid-join
    UPDATE — that was O(batches x table-size) and dominated the big tables).

PARITY BY CONSTRUCTION: every worker calls the SAME store._mask_attributes on the SAME raw blob and
results are reassembled IN ORDER, so the output is byte-identical to the serial mask.

MUST run under the pyarrow python (the .venv has no pyarrow):
  MASK_WORKERS=6 /Library/Frameworks/Python.framework/Versions/3.13/bin/python3 \
      ingest/mask_at_write_parallel.py <src.parquet> <out.parquet>
"""
import sys, os, time
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "server"))


def _mask_worker(blobs):
    """Mask a list of raw attribute blobs -> list of masked blobs (same order, unchanged passes
    through). Module-level + spawn-safe: each worker imports store fresh."""
    import store
    out = []
    for b in blobs:
        if b is None:
            out.append(None)
        else:
            s = b if isinstance(b, str) else str(b)
            out.append(store._mask_attributes(s))
    return out


def _canon_src(path):
    return ("(SELECT * REPLACE("
            "CAST(entity_name AS VARCHAR) AS entity_name,"
            "CAST(entity_key AS VARCHAR) AS entity_key,"
            "CAST(title AS VARCHAR) AS title,"
            "CAST(attributes AS VARCHAR) AS attributes) "
            f"FROM read_parquet('{path}'))")


def main():
    import duckdb, store
    import pyarrow as pa
    import pyarrow.parquet as pq
    from multiprocessing import Pool

    SRC, OUT = sys.argv[1], sys.argv[2]
    WORKERS = int(os.environ.get("MASK_WORKERS", os.cpu_count() or 4))
    os.makedirs(os.path.dirname(OUT) or ".", exist_ok=True)

    con = duckdb.connect()
    con.execute("PRAGMA memory_limit='6GB'")
    con.execute(store._MACROS)
    src_cols = [d[0] for d in con.execute(f"describe select * from read_parquet('{SRC}')").fetchall()]
    n_src = con.execute(f"select count(*) from read_parquet('{SRC}')").fetchone()[0]

    # STEP 1 — serve's exact entity/title mask + suppression filter -> arrow (no intermediate table).
    con.execute(store._view_sql("gm", _canon_src(SRC), "", "", False, False))
    colsel = ", ".join(f'"{c}"' for c in src_cols)
    at = con.execute(f"SELECT {colsel} FROM gm").fetch_arrow_table()
    print(f"[parallel] {SRC}: {n_src:,} rows -> {at.num_rows:,} after mask+suppression "
          f"({n_src - at.num_rows:,} suppressed); {WORKERS} workers", flush=True)

    # STEP 2 — attributes masked in parallel, reassembled in order, column replaced in one pass.
    if "attributes" in at.column_names:
        blobs = at.column("attributes").to_pylist()
        t0 = time.time()
        chunk = max(2000, len(blobs) // (WORKERS * 8) + 1)
        chunks = [blobs[i:i + chunk] for i in range(0, len(blobs), chunk)]
        with Pool(WORKERS) as pool:
            parts = pool.map(_mask_worker, chunks)
        newattr = [x for part in parts for x in part]
        n_changed = sum(1 for a, b in zip(blobs, newattr) if a != b)
        dt = time.time() - t0
        idx = at.column_names.index("attributes")
        at = at.set_column(idx, "attributes", pa.array(newattr, type=pa.string()))
        print(f"[parallel] STEP2 masked {n_changed:,} blobs / {len(blobs):,} rows in {dt:.1f}s "
              f"({len(blobs) / dt:,.0f} rows/s)", flush=True)

    pq.write_table(at, OUT)
    print(f"[parallel] wrote {OUT} -> person-safe-at-rest.", flush=True)


if __name__ == "__main__":
    main()
