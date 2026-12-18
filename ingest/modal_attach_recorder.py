"""
Bounded spine ATTACH for the Part 3 recorder records, ON MODAL (the local run
kept getting killed with the session). Reads the 5 recorder CANON parquets from
the pq-federal-bulk volume + the parcel lake (now including NYC PLUTO) from the
YOUR-R2-BUCKET volume, and computes the two-tier attach exactly like spine.attach():

  TIER A parcel-key — exact assessor key (record `parcel` / attrs.pin /
    attrs.bbl) = lake parcel id within the record's state (Cook PIN, NYC BBL).
  TIER B address — (state, base-address) unique -> attach; ambiguous -> candidate
    set, never collapsed.

Writes /fed/pq_spine/parcel_map_recorder.parquet. The local driver merges it into
the serving parcel_map (old map minus recorder rows + these rows).

Run:  modal run --detach ingest/modal_attach_recorder.py::attach
Then: modal volume get pq-federal-bulk pq_spine/parcel_map_recorder.parquet ...
"""
import modal

app = modal.App("pq-attach-recorder")
img = modal.Image.debian_slim().pip_install("duckdb==1.1.3")
lake = modal.Volume.from_name("YOUR-R2-BUCKET")
fed = modal.Volume.from_name("pq-federal-bulk")

MACROS = r"""
CREATE OR REPLACE MACRO collapse(x) AS regexp_replace(upper(trim(x)),'\s+',' ','g');
CREATE OR REPLACE MACRO stdsuf(x) AS regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(x,'\bAVENUE\b','AVE'),'\bSTREET\b','ST'),'\bBOULEVARD\b','BLVD'),'\bDRIVE\b','DR'),'\bROAD\b','RD'),'\bPLACE\b','PL'),'\bCOURT\b','CT'),'\bPARKWAY\b','PKWY'),'\bTERRACE\b','TER');
CREATE OR REPLACE MACRO base(x) AS coalesce(nullif(regexp_extract(stdsuf(collapse(x)),'^(.*\s(?:ST|AVE|AV|BLVD|DR|RD|PL|CT|LN|PKWY|TER|WAY|HWY|SQ|PLZ|CIR|XING|ROW|PATH|PT|TRL|WALK))(?:\s|$)',1),''),stdsuf(collapse(x)));
"""
# recorder jurisdictions -> state (fixed set; no need for the full cascade)
JUR2ST = """CASE
  WHEN jurisdiction LIKE '%IL%' THEN 'IL'
  WHEN jurisdiction LIKE '%Connecticut%' THEN 'CT'
  WHEN jurisdiction LIKE '%New York City%' THEN 'NY'
  WHEN jurisdiction LIKE '%Colorado%' THEN 'CO' END"""

RECS = ["cook_sales", "ct_sales", "nyc_sales", "co_ucc", "ct_ucc"]


@app.function(image=img, volumes={"/lake": lake, "/fed": fed}, timeout=7200, cpu=16.0, memory=65536)
def attach():
    import duckdb, os
    con = duckdb.connect(); con.execute("SET threads=16"); con.execute("SET preserve_insertion_order=false")
    os.makedirs("/fed/pq_spine", exist_ok=True)
    con.execute("PRAGMA temp_directory='/fed/pq_spine/tmp'"); con.execute("SET max_temp_directory_size='200GiB'")
    con.execute(MACROS)
    files = " UNION ALL BY NAME ".join(
        f"SELECT record_id, dataset, key_type, jurisdiction, address_base, parcel, attributes FROM read_parquet('/fed/soc_{r}.parquet')" for r in RECS)
    con.execute(f"""CREATE OR REPLACE TABLE recs AS
      SELECT record_id, dataset, key_type, address_base, {JUR2ST} rec_state,
        regexp_replace(coalesce(nullif(CAST(parcel AS VARCHAR),''),
          json_extract_string(attributes,'$.pin'),
          json_extract_string(attributes,'$.bbl')), '\\.[0-9]*$','') pkey
      FROM ({files})""")
    n = con.execute("SELECT count(*) FROM recs").fetchone()[0]
    print(f"recorder records: {n:,}", flush=True)

    # lake-derived index keys (identical parcel_id formula to modal_spine/spine)
    con.execute("""CREATE OR REPLACE VIEW lk AS
      SELECT state, county,
        CASE WHEN parcel IS NOT NULL AND parcel<>'' THEN parcel
             ELSE 'SYN:'||state||':'||md5(base(situs_addr)||'|'||coalesce(situs_city,'')) END parcel_id,
        CASE WHEN parcel IS NOT NULL AND parcel<>'' THEN 'apn' ELSE 'synthesized' END parcel_id_kind,
        base(situs_addr) addr_base
      FROM read_parquet('/lake/parcels/*/*.parquet', union_by_name=true)
      WHERE (situs_addr IS NOT NULL AND situs_addr<>'') OR (parcel IS NOT NULL AND parcel<>'')""")
    # TIER A
    con.execute("""CREATE OR REPLACE TABLE pkeys AS
      SELECT DISTINCT rec_state state, pkey FROM recs
      WHERE pkey IS NOT NULL AND pkey<>'' AND rec_state IS NOT NULL""")
    con.execute("""CREATE OR REPLACE TABLE keymatch AS
      SELECT l.state, l.parcel_id, any_value(l.parcel_id_kind) kind, any_value(l.county) county
      FROM lk l SEMI JOIN pkeys k ON k.state=l.state AND k.pkey=l.parcel_id
      GROUP BY 1,2""")
    print(f"TIER A key matches: {con.execute('SELECT count(*) FROM keymatch').fetchone()[0]:,}", flush=True)
    # TIER B
    con.execute("""CREATE OR REPLACE TABLE reckeys AS
      SELECT DISTINCT rec_state state, address_base addr_base FROM recs
      WHERE address_base IS NOT NULL AND address_base<>'' AND rec_state IS NOT NULL""")
    con.execute("""CREATE OR REPLACE TABLE keyidx AS
      SELECT state, addr_base, count(DISTINCT parcel_id) n_parcels,
             any_value(parcel_id) parcel_any, any_value(parcel_id_kind) kind_any,
             any_value(county) county_any, list(DISTINCT parcel_id)[1:8] parcel_candidates
      FROM (SELECT l.state, l.addr_base, l.parcel_id, l.parcel_id_kind, l.county
            FROM lk l SEMI JOIN reckeys k ON k.state=l.state AND k.addr_base=l.addr_base
            WHERE l.addr_base IS NOT NULL AND l.addr_base<>'') GROUP BY 1,2""")
    print(f"TIER B addr keys resolved: {con.execute('SELECT count(*) FROM keyidx').fetchone()[0]:,}", flush=True)
    con.execute("""COPY (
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
    ) TO '/fed/pq_spine/parcel_map_recorder.parquet' (FORMAT PARQUET)""")
    fed.commit()
    rows = con.execute("""SELECT dataset, count(*),
        sum((match_method='parcel_key')::INT), sum((match_method='address_unique')::INT),
        sum((match_method='address_ambiguous')::INT)
      FROM read_parquet('/fed/pq_spine/parcel_map_recorder.parquet') GROUP BY 1 ORDER BY 2 DESC""").fetchall()
    print("\nRECORDER ATTACH RESULTS:", flush=True)
    out = []
    for ds, tot, pk, uniq, amb in rows:
        print(f"  {ds:26} {tot:>10,} | parcel_key {pk:>10,} | addr_unique {uniq:>8,} | ambig {amb:>7,} | attached {100*(pk+uniq+amb)/tot:5.1f}%", flush=True)
        out.append({"dataset": ds, "records": tot, "parcel_key": pk, "addr_unique": uniq, "ambiguous": amb})
    return out


@app.local_entrypoint()
def main():
    import json
    print(json.dumps(attach.remote(), indent=1))
