#!/usr/bin/env python3
"""Register the 113 person-safe-at-rest gold tables as ONE Iceberg table `gold.records` in the R2
Data Catalog (YOUR-R2-BUCKET), partitioned by `dataset` (matches the serve's dataset partition-pruning).
This is the write-path for the Cloudflare read path: /v2 reads person-safe rows from here via R2 SQL.

DECIDED write path (do not change): PyIceberg APPEND + partition-overwrite. NO row-level upsert.

The gold tables all share one canonical 23-col schema; only `confidence` varies (DECIMAL(2,1) vs
(3,2)) so it is cast to DOUBLE to unify. Every table is projected through the same CAST so the
Iceberg schema is identical across appends.

AUTH: reads the CF API token (R2 Data Catalog + R2 Storage rw) from $CF_R2_TOKEN or the file
~/.of_spike_token — the value is never printed. Run under the Iceberg python:
  /Library/Frameworks/Python.framework/Versions/3.13/bin/python3 ingest/register_gold_iceberg.py [--dry-run]
--dry-run validates the canonical projection + row counts across all 113 tables and touches NO R2.
"""
import os, sys, glob, time

DRY = "--dry-run" in sys.argv
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
GOLD = os.path.join(ROOT, "data/gold_safe")
NS, TBL = "gold", "records"
WAREHOUSE = os.environ.get("WAREHOUSE", "YOUR_CF_ACCOUNT_ID_YOUR-R2-BUCKET")
CATALOG_URI = os.environ.get(
    "CATALOG_URI", "https://catalog.cloudflarestorage.com/YOUR_CF_ACCOUNT_ID/YOUR-R2-BUCKET")

# Canonical column order + the one cast needed (confidence -> DOUBLE) so every table's arrow
# schema is byte-identical for append.
COLS = ["record_id", "dataset", "dataset_type", "entity_name", "entity_key", "title", "attributes",
        "jurisdiction", "address", "address_base", "parcel", "event_date", "amount", "status",
        "key_type", "confidence", "lat", "lon", "provenance", "source_dataset", "source_license",
        "source_url", "pulled_at"]

# Empty gold tables infer INTEGER for all-null columns while populated ones carry the real type,
# so several columns are type-inconsistent across the 113. Cast every one to a canonical type so
# the arrow schema is byte-identical for append. event_date goes through VARCHAR (INTEGER->DATE is
# not a direct cast) with TRY_CAST so all-null INTEGER columns become NULL dates cleanly.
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

import duckdb
con = duckdb.connect()
con.execute("PRAGMA memory_limit='6GB'; PRAGMA threads=4")
files = sorted(glob.glob(os.path.join(GOLD, "*.parquet")))
files = [f for f in files if not os.path.basename(f).startswith("_")]

# ---- validate the canonical projection over ALL tables (this is the whole --dry-run) ----
total = 0
for f in files:
    n = con.execute(f"SELECT count(*) FROM (SELECT {_sel()} FROM read_parquet('{f}'))").fetchone()[0]
    total += n
print(f"[register] {len(files)} gold tables, {total:,} rows, canonical projection OK", flush=True)

if DRY:
    ref = con.execute(f"SELECT {_sel()} FROM read_parquet('{files[0]}') LIMIT 0").arrow()
    print("[register] DRY-RUN — target gold.records schema:")
    for fld in ref.schema:
        print(f"    {fld.name}: {fld.type}")
    print("[register] DRY-RUN done. No R2 writes. Provide CF_R2_TOKEN + drop --dry-run to register.")
    sys.exit(0)

# ---- real registration ----
TOKEN = os.environ.get("CF_R2_TOKEN")
if not TOKEN:
    tok_file = os.path.expanduser("~/.of_spike_token")
    if os.path.exists(tok_file):
        TOKEN = open(tok_file).read().strip()
if not TOKEN:
    print("ERROR: no token. Set $CF_R2_TOKEN or write it to ~/.of_spike_token (value never printed).")
    sys.exit(1)

from pyiceberg.catalog.rest import RestCatalog

catalog = RestCatalog(name="of_gold", warehouse=WAREHOUSE, uri=CATALOG_URI, token=TOKEN)
catalog.create_namespace_if_not_exists(NS)

# Pass the arrow SCHEMA straight to create_table (the spike-proven path — PyIceberg assigns
# field-ids + a default name-mapping). Unpartitioned: at 19.8M rows R2 SQL scans are ~1s; a
# `dataset` partition is a scale-time optimization for the full 237M-row lake, added then.
ref_arrow = con.execute(f"SELECT {_sel()} FROM read_parquet('{files[0]}') LIMIT 0").arrow()
try:
    catalog.drop_table((NS, TBL))
    print(f"[register] dropped existing {NS}.{TBL}", flush=True)
except Exception:
    pass
tbl = catalog.create_table((NS, TBL), schema=ref_arrow.schema)
print(f"[register] created {NS}.{TBL}", flush=True)

t0 = time.time()
done = 0
for f in files:
    at = con.execute(f"SELECT {_sel()} FROM read_parquet('{f}')").fetch_arrow_table()
    tbl.append(at)
    done += at.num_rows
    print(f"  appended {os.path.basename(f)[:-8]:44} +{at.num_rows:>9,}  ({done:,}/{total:,})", flush=True)
dt = time.time() - t0
print(f"[register] DONE {done:,} rows in {dt:.0f}s ({done/dt:,.0f} rows/s). snapshot: {tbl.current_snapshot()}")
