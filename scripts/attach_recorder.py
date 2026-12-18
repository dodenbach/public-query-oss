#!/usr/bin/env python3
"""Bounded spine attach for the Part 3 RECORDER records only (Part 3.5A).

The existing parcel_map already covers the pre-existing store; only the 5.65M
new recorder records need attaching. Two tiers (precision-first), mirroring
spine.attach():
  TIER A parcel-key — exact assessor key (record `parcel` / attrs.pin /
    attrs.bbl) matches parcel_index parcel_id within the record's state
    (Cook PIN, NYC BBL). HIGH (0.95).
  TIER B address — (state, base-address) unique -> attach; ambiguous -> candidate
    set kept, never collapsed.
Then parcel_map.parquet = old map minus recorder rows + the new recorder rows
(written atomically: tmp file then rename).
"""
import os, sys, duckdb
HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(ROOT, "ingest"))
from spine import MACROS, REC_STATE   # same normalization + state cascade

DATA = f"{ROOT}/data"
STORE = f"{DATA}/records.parquet"; IDX = f"{DATA}/parcel_index.parquet"
PMAP = f"{DATA}/parcel_map.parquet"; TMP = f"{DATA}/parcel_map_new.parquet"

con = duckdb.connect()
con.execute("SET threads=4"); con.execute("SET preserve_insertion_order=false")
con.execute(f"SET temp_directory='{DATA}/_tmp'"); con.execute("SET max_temp_directory_size='7GiB'")
con.execute(MACROS)

print("1) recorder records ...", flush=True)
con.execute(f"""CREATE OR REPLACE TABLE recs AS
  SELECT record_id, dataset, key_type, address, address_base,
         {REC_STATE} rec_state,
         regexp_replace(coalesce(nullif(parcel,''),
           json_extract_string(attributes,'$.pin'),
           json_extract_string(attributes,'$.bbl')), '\\.[0-9]*$','') pkey
  FROM read_parquet('{STORE}')
  WHERE dataset LIKE 'recorder:%' OR dataset = 'nyc_business_licenses'""")
n = con.execute("SELECT count(*) FROM recs").fetchone()[0]
print(f"   {n:,} recorder records", flush=True)

print("2) TIER A parcel-key ...", flush=True)
con.execute("""CREATE OR REPLACE TABLE pkeys AS
  SELECT DISTINCT rec_state state, pkey FROM recs
  WHERE pkey IS NOT NULL AND pkey<>'' AND rec_state IS NOT NULL""")
con.execute(f"""CREATE OR REPLACE TABLE keymatch AS
  SELECT p.state, p.parcel_id, any_value(p.parcel_id_kind) kind, any_value(p.county) county
  FROM read_parquet('{IDX}') p SEMI JOIN pkeys k ON k.state=p.state AND k.pkey=p.parcel_id
  GROUP BY 1,2""")
print(f"   key matches: {con.execute('SELECT count(*) FROM keymatch').fetchone()[0]:,}", flush=True)

print("3) TIER B address ...", flush=True)
con.execute("""CREATE OR REPLACE TABLE reckeys AS
  SELECT DISTINCT rec_state state, address_base addr_base FROM recs
  WHERE address_base IS NOT NULL AND address_base<>'' AND rec_state IS NOT NULL""")
con.execute(f"""CREATE OR REPLACE TABLE keyidx AS
  SELECT state, addr_base, count(DISTINCT parcel_id) n_parcels,
         any_value(parcel_id) parcel_any, any_value(parcel_id_kind) kind_any,
         any_value(county) county_any, list(DISTINCT parcel_id)[1:8] parcel_candidates
  FROM (SELECT p.state, p.addr_base, p.parcel_id, p.parcel_id_kind, p.county
        FROM read_parquet('{IDX}') p SEMI JOIN reckeys k ON k.state=p.state AND k.addr_base=p.addr_base
        WHERE p.addr_base IS NOT NULL AND p.addr_base<>'') GROUP BY 1,2""")

print("4) merge + write ...", flush=True)
con.execute(f"""COPY (
  SELECT * FROM read_parquet('{PMAP}') WHERE dataset NOT LIKE 'recorder:%' AND dataset <> 'nyc_business_licenses'
  UNION ALL BY NAME
  SELECT r.record_id, r.dataset, r.key_type, r.rec_state,
         CASE WHEN km.parcel_id IS NOT NULL THEN km.parcel_id
              WHEN k.n_parcels=1 THEN k.parcel_any END parcel_id,
         CASE WHEN km.parcel_id IS NOT NULL THEN km.kind
              WHEN k.n_parcels=1 THEN k.kind_any END parcel_id_kind,
         CASE WHEN km.parcel_id IS NOT NULL THEN km.county
              WHEN k.n_parcels=1 THEN k.county_any END parcel_county,
         r.rec_state parcel_state,
         CASE WHEN km.parcel_id IS NOT NULL THEN 'parcel_key'
              WHEN k.state IS NULL THEN 'unmatched'
              WHEN k.n_parcels=1 THEN 'address_unique'
              ELSE 'address_ambiguous' END match_method,
         CASE WHEN km.parcel_id IS NOT NULL THEN 1 ELSE coalesce(k.n_parcels,0) END match_cardinality,
         CASE WHEN km.parcel_id IS NOT NULL THEN 0.95
              WHEN k.n_parcels=1 THEN 0.85 WHEN k.n_parcels>1 THEN 0.5 END match_confidence,
         CASE WHEN km.parcel_id IS NOT NULL THEN NULL ELSE k.parcel_candidates END parcel_candidates
  FROM recs r
  LEFT JOIN keymatch km ON km.state=r.rec_state AND km.parcel_id=r.pkey
    AND r.pkey IS NOT NULL AND r.pkey<>'' AND r.rec_state IS NOT NULL
  LEFT JOIN keyidx k ON k.state=r.rec_state AND k.addr_base=r.address_base
    AND r.address_base IS NOT NULL AND r.address_base<>'' AND r.rec_state IS NOT NULL
) TO '{TMP}' (FORMAT PARQUET)""")
os.replace(TMP, PMAP)

rows = con.execute(f"""SELECT dataset, count(*),
    sum((match_method='parcel_key')::INT), sum((match_method='address_unique')::INT),
    sum((match_method='address_ambiguous')::INT)
  FROM read_parquet('{PMAP}') WHERE dataset LIKE 'recorder:%' GROUP BY 1 ORDER BY 2 DESC""").fetchall()
print("\nRECORDER ATTACH RESULTS:")
for ds, tot, pk, uniq, amb in rows:
    print(f"  {ds:26} {tot:>10,} | parcel_key {pk:>10,} | addr_unique {uniq:>8,} | ambig {amb:>7,} | attached {100*(pk+uniq+amb)/tot:5.1f}%", flush=True)
tot_all = con.execute(f"SELECT count(*) FROM read_parquet('{PMAP}')").fetchone()[0]
print(f"parcel_map total rows: {tot_all:,}")
