#!/usr/bin/env python3
"""MASK-AT-WRITE (Cloudflare migration, eng-review Finding 1): bake the PROVEN serve mask into a
person-safe-at-rest gold table, so the stateless serve reads already-masked rows and carries ZERO
shape-masking. Person-exclusion stays in the batch pipeline; the migration's #1 risk (a hand-ported
TS classifier drifting from Python) is ELIMINATED because the shape-mask never leaves Python.

PARITY-BY-CONSTRUCTION: reuses store's ONE mask definition, not a re-derivation:
  - entity_name / entity_key / title  <- store._view_sql (the exact SQL the serve view uses:
       is_biz_safe / looks_personal / has_person_marker / person_shape macros + the title CASE
       incl. property_assessment owner-gating + institutional-title exemptions) + suppression filter.
  - attributes (recursive: source_name, trade_name, owner, nested) <- store._mask_attributes on the
       RAW JSON STRING (the person-shape backstop that catches sole-proprietor DBA names).

Run:  .venv/bin/python ingest/mask_at_write.py <src.parquet> <out.parquet>
"""
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "server"))
import duckdb, store

SRC = sys.argv[1] if len(sys.argv) > 1 else "data/records/de_bizlic.parquet"
OUT = sys.argv[2] if len(sys.argv) > 2 else "data/gold_safe/de_bizlic.parquet"
os.makedirs(os.path.dirname(OUT), exist_ok=True)

def canon_src(path):
    # Normalize the local edge-parquet's canonical string columns to VARCHAR before the serve
    # mask. The R2 `records` table unifies these to VARCHAR; some local edge parquets type
    # entity_name/entity_key as INTEGER (numeric ids) or attributes as JSON, which trips the
    # serve macros' upper()/regexp (VARCHAR-only). This cast makes the local input match the
    # canonical schema the serve actually reads — it does NOT touch the mask logic.
    return ("(SELECT * REPLACE("
            "CAST(entity_name AS VARCHAR) AS entity_name,"
            "CAST(entity_key AS VARCHAR) AS entity_key,"
            "CAST(title AS VARCHAR) AS title,"
            "CAST(attributes AS VARCHAR) AS attributes) "
            f"FROM read_parquet('{path}'))")

con = duckdb.connect()
# Resource limits so the big property tables don't spill unbounded temp onto a near-full disk.
try:
    con.execute("PRAGMA memory_limit='6GB'")
    con.execute("PRAGMA threads=4")
    con.execute(f"PRAGMA temp_directory='{os.path.dirname(OUT)}/_duck_tmp'")
    con.execute("PRAGMA max_temp_directory_size='6GB'")
except Exception:
    pass
con.execute(store._MACROS)
src_cols = [d[0] for d in con.execute(f"describe select * from read_parquet('{SRC}')").fetchall()]
n_src = con.execute(f"select count(*) from read_parquet('{SRC}')").fetchone()[0]

# STEP 1 — the serve's EXACT entity_name/entity_key/title mask + suppression filter (no joins).
con.execute(store._view_sql("gm", canon_src(SRC), "", "", False, False))
colsel = ", ".join(f'"{c}"' for c in src_cols)
con.execute(f"CREATE OR REPLACE TABLE masked AS SELECT {colsel} FROM gm")
n_masked = con.execute("select count(*) from masked").fetchone()[0]
n_ind = con.execute(f"select count(*) from masked where entity_name = '{store.WITHHELD}'").fetchone()[0]

print(f"[mask-at-write] {SRC}: {n_src:,} rows", flush=True)
print(f"  after serve mask + suppression filter: {n_masked:,} rows "
      f"({n_src - n_masked:,} suppressed)", flush=True)
print(f"  entity_name withheld (individuals): {n_ind:,}", flush=True)

# STEP 2 — attributes: Python recursive mask on the raw JSON string (serve does this post-fetch).
# BATCHED (2026-08-18): applying a single UPDATE-join over millions of changed rows spilled ~2G of
# DuckDB temp on the big property tables (il_ptax/sos_CO/cook_sales) and nearly hit disk-full. The
# masking output is byte-identical; only the write is batched so the temp table (and its spill)
# stays bounded (<=BATCH rows at a time). Same store._mask_attributes calls, same result.
n_attr = 0
if "attributes" in src_cols:
    rows = con.execute(f"SELECT rowid, attributes FROM masked").fetchall()
    updates = []
    for rid, blob in rows:
        if blob is None:
            continue
        s = blob if isinstance(blob, str) else str(blob)
        cleaned = store._mask_attributes(s)
        if cleaned != s:
            n_attr += 1
            updates.append((cleaned, rid))
    if updates:
        con.execute("CREATE TEMP TABLE _upd(v VARCHAR, rid BIGINT)")
        BATCH = 200000
        for i in range(0, len(updates), BATCH):
            con.execute("DELETE FROM _upd")
            con.executemany("INSERT INTO _upd VALUES (?,?)", updates[i:i + BATCH])
            con.execute("UPDATE masked SET attributes = _upd.v FROM _upd WHERE masked.rowid = _upd.rid")
    print(f"  attribute blobs masked (source_name/trade_name/owner/...): {n_attr:,}", flush=True)

con.execute(f"COPY masked TO '{OUT}' (FORMAT PARQUET)")
print(f"[mask-at-write] wrote {OUT} -> person-safe-at-rest. Gate it with mask_parity_audit.py.")
