"""
COVERAGE-PASS downstream, ON MODAL (local runs kept dying with the session):
  merge   - served/records.parquet := old served (minus any prior rows of the new
            datasets) UNION the new soc_* pulls, deduped by record_id.
  attach  - two-tier spine attach (exact parcel-key, then address) for the new
            datasets; merged into served/parcel_map.parquet.
  resolve - rebuild served/canonical_map.parquet + canonical_entity.parquet over
            the merged served store (resolver.py logic incl. the SAM UEI xwalk).
Everything writes to the pq-federal-bulk volume served/ set that the hosted API
ships from (R2 sync via the backup step afterwards).

Run: modal run --detach ingest/modal_coverage_merge.py::main --step all
"""
import modal

app = modal.App("pq-coverage-merge")
img = modal.Image.debian_slim().pip_install("duckdb==1.1.3")
lake = modal.Volume.from_name("YOUR-R2-BUCKET")
fed = modal.Volume.from_name("pq-federal-bulk")

# this pass's new datasets: volume file -> (dataset id, state for spine attach).
# REPLACE semantics: prior rows of these dataset ids are dropped, the file wins.
NEW = {
    # pass 3: building permits + the staged-never-served LA/SF registrations
    "soc_nyc_permits.parquet": ("nyc_building_permits", "NY"),
    "soc_chi_permits_full.parquet": ("chi_building_permits", "IL"),
    "soc_sf_permits.parquet": ("sf_building_permits", "CA"),
    "soc_la_biz.parquet": ("la_business_registrations", "CA"),
    "soc_sf_biz.parquet": ("sf_business_registrations", "CA"),
}
# APPEND semantics: unioned + deduped by record_id (old store rows win) — used for
# the USASpending FY25 bulk tails whose dataset ids ALREADY exist in the store
# (dataset-replace would wipe the FY08-24 >$1M awards from the API pulls).
APPEND = ["gov_usaspending_contracts_fy25bulk.parquet",
          "gov_usaspending_assistance_fy25bulk.parquet"]

MACROS = r"""
CREATE OR REPLACE MACRO collapse(x) AS regexp_replace(upper(trim(x)),'\s+',' ','g');
CREATE OR REPLACE MACRO stdsuf(x) AS regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(x,'\bAVENUE\b','AVE'),'\bSTREET\b','ST'),'\bBOULEVARD\b','BLVD'),'\bDRIVE\b','DR'),'\bROAD\b','RD'),'\bPLACE\b','PL'),'\bCOURT\b','CT'),'\bPARKWAY\b','PKWY'),'\bTERRACE\b','TER');
CREATE OR REPLACE MACRO base(x) AS coalesce(nullif(regexp_extract(stdsuf(collapse(x)),'^(.*\s(?:ST|AVE|AV|BLVD|DR|RD|PL|CT|LN|PKWY|TER|WAY|HWY|SQ|PLZ|CIR|XING|ROW|PATH|PT|TRL|WALK))(?:\s|$)',1),''),stdsuf(collapse(x)));
CREATE OR REPLACE MACRO entkey(x) AS regexp_replace(regexp_replace(collapse(x),'[.,]',''),'\b(LLC|L L C|INC|INCORPORATED|CORP|CORPORATION|CO|LP|LLP|LTD|COMPANY)\b$','');
"""
CANON_ID = r"""
CASE
  WHEN json_extract_string(r.attributes,'$.uei')<>'' AND json_extract_string(r.attributes,'$.uei') IS NOT NULL THEN 'UEI:'||json_extract_string(r.attributes,'$.uei')
  WHEN json_extract_string(r.attributes,'$.ein')<>'' AND json_extract_string(r.attributes,'$.ein') IS NOT NULL THEN 'EIN:'||json_extract_string(r.attributes,'$.ein')
  WHEN json_extract_string(r.attributes,'$.cik')<>'' AND json_extract_string(r.attributes,'$.cik') IS NOT NULL THEN 'CIK:'||json_extract_string(r.attributes,'$.cik')
  WHEN json_extract_string(r.attributes,'$.npi')<>'' AND json_extract_string(r.attributes,'$.npi') IS NOT NULL THEN 'NPI:'||json_extract_string(r.attributes,'$.npi')
  WHEN r.dataset='federal:fdic' THEN 'FDIC:'||replace(r.record_id,'federal:fdic:','')
  WHEN r.dataset='federal:fec'  THEN 'FEC:'||replace(r.record_id,'federal:fec:','')
  WHEN x.uei IS NOT NULL THEN 'UEI:'||x.uei
  WHEN r.entity_key<>'' AND r.entity_key IS NOT NULL AND r.address_base<>'' AND r.address_base IS NOT NULL THEN 'NA:'||md5(r.entity_key||'|'||r.address_base)
  ELSE 'REC:'||r.record_id
END"""


@app.function(image=img, volumes={"/lake": lake, "/fed": fed}, timeout=10800, cpu=16.0, memory=131072)
def run(skip_merge: bool = False):
    import duckdb, os, json
    con = duckdb.connect(); con.execute("SET threads=16"); con.execute("SET preserve_insertion_order=false")
    con.execute("PRAGMA temp_directory='/fed/served/tmp'"); con.execute("SET max_temp_directory_size='200GiB'")
    con.execute(MACROS)
    S = "/fed/served"
    new_ds = ",".join(f"'{d}'" for d, _ in NEW.values())
    if skip_merge:
        n = con.execute(f"SELECT count(*) FROM read_parquet('{S}/records.parquet')").fetchone()[0]
        print(f"1) SKIPPED merge (records already {n:,})", flush=True)
        return _attach_resolve(con, S, new_ds, n)

    # ---- 1) MERGE into served/records.parquet (dedupe by record_id) ----
    cols = [c[0] for c in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{S}/records.parquet')").fetchall()]
    canon = ", ".join(f'"{c}"' for c in cols)
    parts = [f"SELECT {canon} FROM read_parquet('{S}/records.parquet') WHERE dataset NOT IN ({new_ds})"]
    for f in NEW:
        have = {c[0] for c in con.execute(f"DESCRIBE SELECT * FROM read_parquet('/fed/{f}')").fetchall()}
        fill = ", ".join(f"now()::VARCHAR \"{c}\"" if c == "pulled_at" else f"NULL::VARCHAR \"{c}\""
                         for c in cols if c not in have)
        extra = (", " + fill) if fill else ""
        parts.append(f"SELECT {canon} FROM (SELECT *{extra} FROM read_parquet('/fed/{f}'))")
    for f in APPEND:
        have = {c[0] for c in con.execute(f"DESCRIBE SELECT * FROM read_parquet('/fed/{f}')").fetchall()}
        fill = ", ".join(f"now()::VARCHAR \"{c}\"" if c == "pulled_at" else f"NULL::VARCHAR \"{c}\""
                         for c in cols if c not in have)
        extra = (", " + fill) if fill else ""
        parts.append(f"SELECT {canon} FROM (SELECT *{extra} FROM read_parquet('/fed/{f}'))")
    con.execute(f"""COPY (SELECT * EXCLUDE rn FROM (
        SELECT *, row_number() OVER (PARTITION BY record_id) rn
        FROM ({' UNION ALL BY NAME '.join(parts)})) WHERE rn=1)
      TO '{S}/records_new.parquet' (FORMAT PARQUET)""")
    os.replace(f"{S}/records_new.parquet", f"{S}/records.parquet")
    fed.commit()
    n = con.execute(f"SELECT count(*) FROM read_parquet('{S}/records.parquet')").fetchone()[0]
    print(f"1) served/records merged: {n:,} rows", flush=True)

    return _attach_resolve(con, S, new_ds, n)


def _attach_resolve(con, S, new_ds, n):
    # ---- 2) ATTACH the new datasets (two tiers) -> served/parcel_map ----
    con.execute(f"""CREATE OR REPLACE TABLE recs AS
      SELECT record_id, dataset, key_type, address_base,
        CASE dataset {' '.join(f"WHEN '{d}' THEN '{st}'" for d, st in NEW.values())} END rec_state,
        regexp_replace(coalesce(nullif(CAST(parcel AS VARCHAR),''),
          json_extract_string(attributes,'$.pin'), json_extract_string(attributes,'$.bbl')), '\\.[0-9]*$','') pkey
      FROM read_parquet('{S}/records.parquet') WHERE dataset IN ({new_ds})""")
    con.execute("""CREATE OR REPLACE VIEW lk AS
      SELECT state, county,
        CASE WHEN parcel IS NOT NULL AND parcel<>'' THEN parcel
             ELSE 'SYN:'||state||':'||md5(base(situs_addr)||'|'||coalesce(situs_city,'')) END parcel_id,
        CASE WHEN parcel IS NOT NULL AND parcel<>'' THEN 'apn' ELSE 'synthesized' END parcel_id_kind,
        base(situs_addr) addr_base
      FROM read_parquet('/lake/parcels/*/*.parquet', union_by_name=true)
      WHERE (situs_addr IS NOT NULL AND situs_addr<>'') OR (parcel IS NOT NULL AND parcel<>'')""")
    con.execute("""CREATE OR REPLACE TABLE pkeys AS SELECT DISTINCT rec_state state, pkey FROM recs
      WHERE pkey IS NOT NULL AND pkey<>'' AND rec_state IS NOT NULL""")
    con.execute("""CREATE OR REPLACE TABLE keymatch AS
      SELECT l.state, l.parcel_id, any_value(l.parcel_id_kind) kind, any_value(l.county) county
      FROM lk l SEMI JOIN pkeys k ON k.state=l.state AND k.pkey=l.parcel_id GROUP BY 1,2""")
    # per-STATE address tier (the single-shot keyidx OOM'd at 7M keys); no list()
    # candidate aggregation (memory-heavy; candidates dropped for these datasets)
    states = sorted({st for _, st in NEW.values()})
    con.execute("CREATE OR REPLACE TABLE keyidx (state VARCHAR, addr_base VARCHAR, n_parcels BIGINT, parcel_any VARCHAR, kind_any VARCHAR, county_any VARCHAR, parcel_candidates VARCHAR[])")
    for st in states:
        con.execute(f"""INSERT INTO keyidx
          SELECT state, addr_base, count(DISTINCT parcel_id), any_value(parcel_id),
                 any_value(parcel_id_kind), any_value(county), NULL
          FROM (SELECT l.state, l.addr_base, l.parcel_id, l.parcel_id_kind, l.county
                FROM (SELECT * FROM lk WHERE state='{st}') l
                SEMI JOIN (SELECT DISTINCT address_base addr_base FROM recs
                           WHERE rec_state='{st}' AND address_base IS NOT NULL AND address_base<>'') k
                  ON k.addr_base=l.addr_base
                WHERE l.addr_base IS NOT NULL AND l.addr_base<>'') GROUP BY 1,2""")
        print(f"   keyidx {st}: {con.execute("SELECT count(*) FROM keyidx WHERE state=?", [st]).fetchone()[0]:,}", flush=True)
    # CHECKPOINT the key tables so the map/resolve steps can run in fresh containers
    con.execute(f"COPY keymatch TO '{S}/_ck_keymatch.parquet' (FORMAT PARQUET)")
    con.execute(f"COPY keyidx TO '{S}/_ck_keyidx.parquet' (FORMAT PARQUET)")
    con.execute(f"COPY recs TO '{S}/_ck_recs.parquet' (FORMAT PARQUET)")
    fed.commit()
    print("   checkpointed keys+recs", flush=True)
    map_step.spawn()
    print("spawned map_step (server-side chain)", flush=True)
    return {"step": "keys checkpointed; map_step spawned"}
    con.execute(f"""COPY (
      SELECT * FROM read_parquet('{S}/parcel_map.parquet') WHERE dataset NOT IN ({new_ds})
      UNION ALL BY NAME
      SELECT r.record_id, r.dataset, r.key_type, r.rec_state,
             CASE WHEN km.parcel_id IS NOT NULL THEN km.parcel_id WHEN k.n_parcels=1 THEN k.parcel_any END parcel_id,
             CASE WHEN km.parcel_id IS NOT NULL THEN km.kind WHEN k.n_parcels=1 THEN k.kind_any END parcel_id_kind,
             CASE WHEN km.parcel_id IS NOT NULL THEN km.county WHEN k.n_parcels=1 THEN k.county_any END parcel_county,
             r.rec_state parcel_state,
             CASE WHEN km.parcel_id IS NOT NULL THEN 'parcel_key' WHEN k.state IS NULL THEN 'unmatched'
                  WHEN k.n_parcels=1 THEN 'address_unique' ELSE 'address_ambiguous' END match_method,
             CASE WHEN km.parcel_id IS NOT NULL THEN 1 ELSE coalesce(k.n_parcels,0) END match_cardinality,
             CASE WHEN km.parcel_id IS NOT NULL THEN 0.95 WHEN k.n_parcels=1 THEN 0.85 WHEN k.n_parcels>1 THEN 0.5 END match_confidence,
             CASE WHEN km.parcel_id IS NOT NULL THEN NULL ELSE k.parcel_candidates END parcel_candidates
      FROM recs r
      LEFT JOIN keymatch km ON km.state=r.rec_state AND km.parcel_id=r.pkey AND r.pkey IS NOT NULL AND r.pkey<>''
      LEFT JOIN keyidx k ON k.state=r.rec_state AND k.addr_base=r.address_base
        AND r.address_base IS NOT NULL AND r.address_base<>''
    ) TO '{S}/parcel_map_new.parquet' (FORMAT PARQUET)""")
    os.replace(f"{S}/parcel_map_new.parquet", f"{S}/parcel_map.parquet")
    fed.commit()
    att = con.execute(f"""SELECT dataset, count(*), sum((match_method='parcel_key')::INT),
        sum((match_method='address_unique')::INT), sum((match_method='address_ambiguous')::INT)
      FROM read_parquet('{S}/parcel_map.parquet') WHERE dataset IN ({new_ds}) GROUP BY 1 ORDER BY 2 DESC""").fetchall()
    print("2) ATTACH (new datasets):", flush=True)
    for ds, tot, pk, au, aa in att:
        print(f"   {ds:28} {tot:>9,} | parcel_key {pk:>9,} | addr {au:>8,} | ambig {aa:>7,} | {100*(pk+au+aa)/tot:5.1f}%", flush=True)

    # ---- 3) RESOLVER: canonical_map + canonical_entity over the merged store ----
    con.execute(f"""CREATE OR REPLACE TABLE sam_xwalk AS
      SELECT entity_key ek, address_base ab, any_value(json_extract_string(attributes,'$.uei')) uei
      FROM read_parquet('{S}/records.parquet')
      WHERE dataset='federal:sam_entity' AND entity_key<>'' AND entity_key IS NOT NULL
        AND address_base<>'' AND address_base IS NOT NULL
      GROUP BY 1,2 HAVING count(DISTINCT json_extract_string(attributes,'$.uei'))=1""")
    con.execute(f"""CREATE OR REPLACE TABLE cmap AS
      SELECT r.record_id, {CANON_ID} canonical_entity_id,
        CASE WHEN {CANON_ID} LIKE 'NA:%' THEN 'name+address' WHEN {CANON_ID} LIKE 'REC:%' THEN 'name-only(singleton)'
             WHEN x.uei IS NOT NULL AND json_extract_string(r.attributes,'$.uei') IS NULL THEN 'UEI(SAM name+address)'
             ELSE 'strong-id' END entity_link,
        CASE WHEN {CANON_ID} LIKE 'NA:%' THEN 0.6 WHEN {CANON_ID} LIKE 'REC:%' THEN 0.3
             WHEN x.uei IS NOT NULL AND json_extract_string(r.attributes,'$.uei') IS NULL THEN 0.9 ELSE 0.99 END entity_confidence,
        r.entity_name, r.dataset, r.source_dataset
      FROM read_parquet('{S}/records.parquet') r
      LEFT JOIN sam_xwalk x ON x.ek=r.entity_key AND x.ab=r.address_base""")
    con.execute(f"COPY (SELECT record_id, canonical_entity_id, entity_link, entity_confidence FROM cmap) TO '{S}/canonical_map_new.parquet' (FORMAT PARQUET)")
    os.replace(f"{S}/canonical_map_new.parquet", f"{S}/canonical_map.parquet")
    con.execute(f"""COPY (
      SELECT canonical_entity_id,
        CASE WHEN canonical_entity_id LIKE 'NA:%' THEN 'MEDIUM' WHEN canonical_entity_id LIKE 'REC:%' THEN 'LOW' ELSE 'HIGH' END tier,
        any_value(entity_link) link, count(*) n_records, count(DISTINCT source_dataset) n_sources,
        max(entity_name) sample_name, list(DISTINCT source_dataset)[1:6] sources
      FROM cmap GROUP BY 1,2) TO '{S}/canonical_entity_new.parquet' (FORMAT PARQUET)""")
    os.replace(f"{S}/canonical_entity_new.parquet", f"{S}/canonical_entity.parquet")
    fed.commit()
    ents = con.execute("SELECT count(DISTINCT canonical_entity_id) FROM cmap").fetchone()[0]
    print(f"3) resolver: {ents:,} canonical entities over {n:,} records", flush=True)
    return {"records": n, "canonical_entities": ents,
            "attach": [{"dataset": a[0], "rows": a[1], "parcel_key": a[2], "addr": a[3], "ambig": a[4]} for a in att]}


@app.function(image=img, volumes={"/lake": lake, "/fed": fed}, timeout=10800, cpu=16.0, memory=131072)
def map_step():
    """Resume from checkpoints: parcel_map merge only."""
    import duckdb, os
    con = duckdb.connect(); con.execute("SET threads=16"); con.execute("SET preserve_insertion_order=false")
    con.execute("PRAGMA temp_directory='/fed/served/tmp'"); con.execute("SET max_temp_directory_size='200GiB'")
    S = "/fed/served"
    new_ds = ",".join(f"'{d}'" for d, _ in NEW.values())
    for t in ("recs", "keymatch", "keyidx"):
        con.execute(f"CREATE OR REPLACE TABLE {t} AS SELECT * FROM read_parquet('{S}/_ck_{t}.parquet')")
    con.execute(f"""COPY (
      SELECT * FROM read_parquet('{S}/parcel_map.parquet') WHERE dataset NOT IN ({new_ds})
      UNION ALL BY NAME
      SELECT r.record_id, r.dataset, r.key_type, r.rec_state,
             CASE WHEN km.parcel_id IS NOT NULL THEN km.parcel_id WHEN k.n_parcels=1 THEN k.parcel_any END parcel_id,
             CASE WHEN km.parcel_id IS NOT NULL THEN km.kind WHEN k.n_parcels=1 THEN k.kind_any END parcel_id_kind,
             CASE WHEN km.parcel_id IS NOT NULL THEN km.county WHEN k.n_parcels=1 THEN k.county_any END parcel_county,
             r.rec_state parcel_state,
             CASE WHEN km.parcel_id IS NOT NULL THEN 'parcel_key' WHEN k.state IS NULL THEN 'unmatched'
                  WHEN k.n_parcels=1 THEN 'address_unique' ELSE 'address_ambiguous' END match_method,
             CASE WHEN km.parcel_id IS NOT NULL THEN 1 ELSE coalesce(k.n_parcels,0) END match_cardinality,
             CASE WHEN km.parcel_id IS NOT NULL THEN 0.95 WHEN k.n_parcels=1 THEN 0.85 WHEN k.n_parcels>1 THEN 0.5 END match_confidence,
             NULL parcel_candidates
      FROM recs r
      LEFT JOIN keymatch km ON km.state=r.rec_state AND km.parcel_id=r.pkey AND r.pkey IS NOT NULL AND r.pkey<>''
      LEFT JOIN keyidx k ON k.state=r.rec_state AND k.addr_base=r.address_base
        AND r.address_base IS NOT NULL AND r.address_base<>''
    ) TO '{S}/parcel_map_new.parquet' (FORMAT PARQUET)""")
    os.replace(f"{S}/parcel_map_new.parquet", f"{S}/parcel_map.parquet")
    fed.commit()
    att = con.execute(f"""SELECT dataset, count(*), sum((match_method='parcel_key')::INT),
        sum((match_method='address_unique')::INT)
      FROM read_parquet('{S}/parcel_map.parquet') WHERE dataset IN ({new_ds}) GROUP BY 1 ORDER BY 2 DESC""").fetchall()
    for a in att:
        print("ATTACH", a, flush=True)
    # SELF-CHAIN: kick the resolver server-side (no local driver to babysit/kill)
    resolve_step.spawn()
    print("spawned resolve_step (server-side chain)", flush=True)
    return [list(a) for a in att]


@app.function(image=img, volumes={"/fed": fed}, timeout=10800, cpu=16.0, memory=131072)
def resolve_step():
    """Resolver via STREAMING COPY (no materialized cmap — memory-safe)."""
    import duckdb, os
    con = duckdb.connect(); con.execute("SET threads=16"); con.execute("SET preserve_insertion_order=false")
    con.execute("PRAGMA temp_directory='/fed/served/tmp'"); con.execute("SET max_temp_directory_size='200GiB'")
    S = "/fed/served"
    con.execute(f"""CREATE OR REPLACE TABLE sam_xwalk AS
      SELECT entity_key ek, address_base ab, any_value(json_extract_string(attributes,'$.uei')) uei
      FROM read_parquet('{S}/records.parquet')
      WHERE dataset='federal:sam_entity' AND entity_key<>'' AND entity_key IS NOT NULL
        AND address_base<>'' AND address_base IS NOT NULL
      GROUP BY 1,2 HAVING count(DISTINCT json_extract_string(attributes,'$.uei'))=1""")
    con.execute(f"""COPY (
      SELECT r.record_id, {CANON_ID} canonical_entity_id,
        CASE WHEN {CANON_ID} LIKE 'NA:%' THEN 'name+address' WHEN {CANON_ID} LIKE 'REC:%' THEN 'name-only(singleton)'
             WHEN x.uei IS NOT NULL AND json_extract_string(r.attributes,'$.uei') IS NULL THEN 'UEI(SAM name+address)'
             ELSE 'strong-id' END entity_link,
        CASE WHEN {CANON_ID} LIKE 'NA:%' THEN 0.6 WHEN {CANON_ID} LIKE 'REC:%' THEN 0.3
             WHEN x.uei IS NOT NULL AND json_extract_string(r.attributes,'$.uei') IS NULL THEN 0.9 ELSE 0.99 END entity_confidence
      FROM read_parquet('{S}/records.parquet') r
      LEFT JOIN sam_xwalk x ON x.ek=r.entity_key AND x.ab=r.address_base
    ) TO '{S}/canonical_map_new.parquet' (FORMAT PARQUET)""")
    os.replace(f"{S}/canonical_map_new.parquet", f"{S}/canonical_map.parquet")
    fed.commit()
    print("canonical_map written", flush=True)
    con.execute(f"""COPY (
      SELECT m.canonical_entity_id,
        CASE WHEN m.canonical_entity_id LIKE 'NA:%' THEN 'MEDIUM'
             WHEN m.canonical_entity_id LIKE 'REC:%' THEN 'LOW' ELSE 'HIGH' END tier,
        any_value(m.entity_link) link, count(*) n_records, count(DISTINCT r.source_dataset) n_sources,
        max(r.entity_name) sample_name, list(DISTINCT r.source_dataset)[1:6] sources
      FROM read_parquet('{S}/canonical_map.parquet') m
      JOIN read_parquet('{S}/records.parquet') r USING (record_id)
      GROUP BY 1,2) TO '{S}/canonical_entity_new.parquet' (FORMAT PARQUET)""")
    os.replace(f"{S}/canonical_entity_new.parquet", f"{S}/canonical_entity.parquet")
    fed.commit()
    r = con.execute(f"SELECT count(*), count(DISTINCT canonical_entity_id) FROM read_parquet('{S}/canonical_map.parquet')").fetchone()
    print(f"resolver: {r[1]:,} canonical entities over {r[0]:,} records", flush=True)
    return list(r)


@app.local_entrypoint()
def main(step: str = "all"):
    import json
    print(json.dumps(run.remote(skip_merge=(step == "attach")), indent=1, default=str))
