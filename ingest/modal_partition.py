"""
PARTITION REFACTOR — the served store re-laid out as DATASET PARTITIONS so a
coverage pass is a file APPEND, not a 40M-row rewrite. Integrity is stronger,
not weaker: a bad ingest touches only its own partition; rollback = delete one
directory; the monolith stays untouched until parity is verified.

Layout on the volume (mirrored to R2 under pubquery/served_p/):
  served_p/records/dataset=<id>/*.parquet        (hive-partitioned)
  served_p/canonical_map/dataset=<id>/*.parquet  (dataset carried on each row)
  served_p/parcel_map/dataset=<id>/*.parquet

Steps:
  migrate  - one-time: partition the three monoliths; VERIFY exact per-dataset
             + total count parity before declaring success.
  add      - the NEW merge engine: for each staged file, write ONLY its
             partitions (records + canonical delta + attach delta vs the
             MATERIALIZED served/parcel_index — no raw-lake scan). Replace
             semantics per dataset; append via in-partition dedupe.
Writes go to container-local SSD first, then move to the volume (sequential).

Run: modal deploy ingest/modal_partition.py
     python -c "import modal; print(modal.Function.from_name('pq-partition','migrate').spawn().object_id)"
"""
import modal

app = modal.App("pq-partition")
img = modal.Image.debian_slim().pip_install("duckdb==1.1.3")
fed = modal.Volume.from_name("pq-federal-bulk")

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

S = "/fed/served"
P = "/fed/served_p"


def _con():
    import duckdb
    con = duckdb.connect(); con.execute("SET threads=16"); con.execute("SET preserve_insertion_order=false")
    con.execute("PRAGMA temp_directory='/tmp/duck'"); con.execute("SET max_temp_directory_size='200GiB'")
    con.execute(MACROS)
    return con


def _move_tree(src, dst):
    import os, shutil
    os.makedirs(dst, exist_ok=True)
    for root, _, files in os.walk(src):
        rel = os.path.relpath(root, src)
        os.makedirs(os.path.join(dst, rel), exist_ok=True)
        for f in files:
            shutil.move(os.path.join(root, f), os.path.join(dst, rel, f))


@app.function(image=img, volumes={"/fed": fed}, timeout=10800, cpu=16.0, memory=65536)
def migrate():
    """One-time: monoliths -> partitions on local SSD -> move to volume -> VERIFY parity."""
    import os, json, shutil
    con = _con()
    local = "/tmp/served_p"
    shutil.rmtree(local, ignore_errors=True)
    os.makedirs(local, exist_ok=True)
    # records
    con.execute(f"""COPY (SELECT * FROM read_parquet('{S}/records.parquet'))
      TO '{local}/records' (FORMAT PARQUET, PARTITION_BY (dataset))""")
    print("records partitioned (local)", flush=True)
    # canonical_map: carry dataset via join
    con.execute(f"""COPY (
      SELECT m.*, r.dataset FROM read_parquet('{S}/canonical_map.parquet') m
      JOIN read_parquet('{S}/records.parquet') r USING (record_id))
      TO '{local}/canonical_map' (FORMAT PARQUET, PARTITION_BY (dataset))""")
    print("canonical_map partitioned (local)", flush=True)
    # parcel_map (has dataset)
    con.execute(f"""COPY (SELECT * FROM read_parquet('{S}/parcel_map.parquet'))
      TO '{local}/parcel_map' (FORMAT PARQUET, PARTITION_BY (dataset))""")
    print("parcel_map partitioned (local)", flush=True)
    # move to volume (sequential copy — fast on netfs)
    shutil.rmtree(P, ignore_errors=True)
    _move_tree(local, P)
    fed.commit()
    print("moved to volume", flush=True)
    # VERIFY: exact parity per store before declaring success
    checks = {}
    for name, mono in [("records", f"{S}/records.parquet"),
                       ("canonical_map", f"{S}/canonical_map.parquet"),
                       ("parcel_map", f"{S}/parcel_map.parquet")]:
        pn = con.execute(f"SELECT count(*) FROM read_parquet('{P}/{name}/*/*.parquet', hive_partitioning=1)").fetchone()[0]
        mn = con.execute(f"SELECT count(*) FROM read_parquet('{mono}')").fetchone()[0]
        checks[name] = {"partitioned": pn, "monolith": mn, "match": pn == mn}
        print(f"VERIFY {name}: partitioned {pn:,} vs monolith {mn:,} -> {'MATCH' if pn==mn else 'MISMATCH'}", flush=True)
    per_ds = con.execute(f"""
      WITH p AS (SELECT dataset, count(*) n FROM read_parquet('{P}/records/*/*.parquet', hive_partitioning=1) GROUP BY 1),
           m AS (SELECT dataset, count(*) n FROM read_parquet('{S}/records.parquet') GROUP BY 1)
      SELECT count(*) FROM p FULL JOIN m USING (dataset) WHERE coalesce(p.n,-1) <> coalesce(m.n,-2)""").fetchone()[0]
    checks["per_dataset_mismatches"] = per_ds
    print(f"VERIFY per-dataset mismatches: {per_ds}", flush=True)
    with open(f"{P}/_migration.json", "w") as f:
        json.dump(checks, f, indent=1)
    fed.commit()
    return checks


@app.function(image=img, volumes={"/fed": fed}, timeout=7200, cpu=16.0, memory=65536)
def compact():
    """One parquet file per partition (the PARTITION_BY write produced dozens of
    tiny row-group files per dataset — bad for R2 sync + read perf)."""
    import os, glob as g, shutil
    con = _con()
    n = 0
    for store in ("records", "canonical_map", "parcel_map"):
        for pdir in sorted(g.glob(f"{P}/{store}/dataset=*")):
            files = g.glob(f"{pdir}/*.parquet")
            if len(files) <= 1:
                continue
            tmp = "/tmp/compact.parquet"
            con.execute(f"COPY (SELECT * FROM read_parquet('{pdir}/*.parquet')) TO '{tmp}' (FORMAT PARQUET)")
            for f in files:
                os.remove(f)
            shutil.move(tmp, f"{pdir}/data_0.parquet")
            n += 1
    fed.commit()
    total = sum(len(g.glob(f"{P}/{s}/dataset=*/*.parquet")) for s in ("records", "canonical_map", "parcel_map"))
    print(f"compacted {n} partitions; total files now {total}", flush=True)
    return {"compacted": n, "total_files": total}




# parcel_map partitions MUST share one column order+type set: DuckDB pushes
# equality filters into the parquet scans, and heterogeneous file schemas
# mis-bind the pushed filter (live /parcel returned 0 rows). This is the one
# true shape; add() writes it and normalize_pmaps() rewrites drifted files.
PMAP_SHAPE = [("record_id", "VARCHAR"), ("key_type", "VARCHAR"), ("rec_state", "VARCHAR"),
              ("parcel_id", "VARCHAR"), ("parcel_id_kind", "VARCHAR"), ("parcel_county", "VARCHAR"),
              ("parcel_state", "VARCHAR"), ("match_method", "VARCHAR"), ("match_cardinality", "BIGINT"),
              ("match_confidence", "DOUBLE"), ("parcel_candidates", "VARCHAR"), ("dataset", "VARCHAR")]
PMAP_SEL = ", ".join(f'CAST("{c}" AS {t}) "{c}"' for c, t in PMAP_SHAPE)

# DATE SANITY: impossible dates are nulled for the time axis; the raw value is
# preserved in attributes.event_date_raw. Bad = pre-1900, the 1900-01-01
# placeholder, or > today + 366d (future grace covers scheduled permits).
_ED = "TRY_CAST(event_date AS DATE)"
_ED_BAD = f"({_ED} <= DATE '1900-01-01' OR {_ED} > current_date + INTERVAL 366 DAY)"

def _sane_select(cols, ctyp):
    """Column list casting to store types, with event_date cleaned and the raw
    value stashed into attributes when it was nulled."""
    parts = []
    for c in cols:
        if c == "event_date":
            parts.append(f"CAST(CASE WHEN {_ED} IS NULL OR {_ED_BAD} THEN NULL "
                         f"ELSE {_ED} END AS {ctyp[c]}) \"event_date\"")
        elif c == "parcel":
            # parcel_id float-coercion strip AT SOURCE (was read-only in serve _RECAST):
            # a numeric source parcel stringifies to '18419.00000000'/'379.0' and never
            # matches the real APN. Digit-float shape ONLY; dashed/decimal/lettered APNs
            # + leading zeros untouched. KEEP IN LOCKSTEP with canon.SQL_CLEAN_PARCEL and
            # the serve _RECAST (server/store.py) — same transform, three call sites.
            parts.append(
                f"CAST(CASE WHEN regexp_full_match(CAST(parcel AS VARCHAR),'[0-9]+\\.0+') "
                f"THEN split_part(CAST(parcel AS VARCHAR),'.',1) ELSE CAST(parcel AS VARCHAR) "
                f"END AS {ctyp[c]}) \"parcel\"")
        elif c == "attributes":
            base = "coalesce(nullif(trim(attributes),''),'{}')"
            patched = (f"CASE WHEN json_valid({base}) THEN json_merge_patch({base}, "
                       f"json_object('event_date_raw', CAST(event_date AS VARCHAR))) "
                       f"ELSE json_object('event_date_raw', CAST(event_date AS VARCHAR)) END")
            parts.append(f"CAST(CASE WHEN {_ED} IS NOT NULL AND {_ED_BAD} THEN {patched} "
                         f"ELSE attributes END AS {ctyp[c]}) \"attributes\"")
        else:
            parts.append(f'CAST("{c}" AS {ctyp[c]}) "{c}"')
    return ", ".join(parts)

@app.function(image=img, volumes={"/fed": fed}, timeout=7200, cpu=16.0, memory=65536)
def add(files_json: str):
    """THE NEW MERGE: [{file, dataset, state?, mode: replace|append}] -> write only
    those partitions (records + canonical delta + attach delta vs parcel_index)."""
    import os, json, shutil, glob as g
    fed.reload()   # warm containers hold a stale volume snapshot
    jobs = json.loads(files_json)
    con = _con()
    # canonical columns from an existing partition
    any_part = g.glob(f"{P}/records/*/*.parquet")[0]
    info = con.execute(f"DESCRIBE SELECT * FROM read_parquet('{any_part}')").fetchall()
    cols = [c[0] for c in info if c[0] != "dataset"]
    ctyp = {c[0]: c[1] for c in info}
    canon = ", ".join(f'"{c}"' for c in cols)
    # staged files may carry bare-NULL (INT32) or mistyped columns -> force store
    # types; event_date passes DATE SANITY (raw kept in attributes.event_date_raw)
    canon_cast = _sane_select(cols, ctyp)
    # SAM xwalk cache (rebuild only if missing)
    xw = f"{P}/_sam_xwalk.parquet"
    if not os.path.exists(xw):
        con.execute(f"""COPY (SELECT entity_key ek, address_base ab,
            any_value(json_extract_string(attributes,'$.uei')) uei
          FROM read_parquet('{P}/records/dataset=federal%3Asam_entity/*.parquet')
          WHERE entity_key<>'' AND entity_key IS NOT NULL AND address_base<>'' AND address_base IS NOT NULL
          GROUP BY 1,2 HAVING count(DISTINCT json_extract_string(attributes,'$.uei'))=1)
          TO '{xw}' (FORMAT PARQUET)""")
    out = []
    for j in jobs:
        f, ds, st, mode = j["file"], j["dataset"], j.get("state"), j.get("mode", "replace")
        dse = ds.replace(":", "%3A")   # hive dirs percent-encode the colon
        pdirs = {k: f"{P}/{k}/dataset={dse}" for k in ("records", "canonical_map", "parcel_map")}
        have = {c[0] for c in con.execute(f"DESCRIBE SELECT * FROM read_parquet('/fed/{f}')").fetchall()}
        fill = ", ".join(f"now()::VARCHAR \"{c}\"" if c == "pulled_at" else f"NULL::{ctyp[c]} \"{c}\""
                         for c in cols if c not in have and c != "dataset")
        extra = (", " + fill) if fill else ""
        src = f"(SELECT *{extra} FROM read_parquet('/fed/{f}'))"
        if mode == "append" and os.path.exists(pdirs["records"]):
            src = f"""(SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY record_id ORDER BY src_ord) rn
              FROM (SELECT {canon}, 0 src_ord FROM read_parquet('{pdirs['records']}/*.parquet')
                    UNION ALL BY NAME SELECT {canon}, 1 src_ord FROM {src})) WHERE rn=1)"""
        loc = f"/tmp/part_{abs(hash(ds))}"
        shutil.rmtree(loc, ignore_errors=True); os.makedirs(loc)
        # record_id is the store's identity: staged extracts can carry duplicate ids
        # (e.g. SAM multi-row entities) -> keep one row per record_id
        con.execute(f"""COPY (SELECT {canon_cast} FROM {src} t
          QUALIFY row_number() OVER (PARTITION BY record_id) = 1)
          TO '{loc}/r.parquet' (FORMAT PARQUET)""")
        # canonical delta
        cid = CANON_ID.replace("r.dataset", f"'{ds}'")   # r.parquet carries no dataset col
        con.execute(f"""COPY (SELECT r.record_id, {cid} canonical_entity_id,
            CASE WHEN {cid} LIKE 'NA:%' THEN 'name+address' WHEN {cid} LIKE 'REC:%' THEN 'name-only(singleton)'
                 WHEN x.uei IS NOT NULL AND json_extract_string(r.attributes,'$.uei') IS NULL THEN 'UEI(SAM name+address)'
                 ELSE 'strong-id' END entity_link,
            CASE WHEN {cid} LIKE 'NA:%' THEN 0.6 WHEN {cid} LIKE 'REC:%' THEN 0.3
                 WHEN x.uei IS NOT NULL AND json_extract_string(r.attributes,'$.uei') IS NULL THEN 0.9 ELSE 0.99 END entity_confidence
          FROM read_parquet('{loc}/r.parquet') r
          LEFT JOIN read_parquet('{xw}') x ON x.ek=r.entity_key AND x.ab=r.address_base)
          TO '{loc}/c.parquet' (FORMAT PARQUET)""")
        # attach delta vs the MATERIALIZED index (no raw-lake scan)
        if st:
            # rec_state: fixed for single-state datasets; per-record attrs.state for
            # NATIONWIDE datasets (state='*', e.g. EPA facilities)
            st_expr = "json_extract_string(attributes,'$.state')" if st == "*" else f"'{st}'"
            con.execute(f"""COPY (
              WITH recs AS (SELECT record_id, '{ds}' dataset, key_type, address_base, {st_expr} rec_state,
                     regexp_replace(coalesce(nullif(CAST(parcel AS VARCHAR),''),
                       json_extract_string(attributes,'$.pin'), json_extract_string(attributes,'$.bbl')), '\\.[0-9]*$','') pkey
                   FROM read_parquet('{loc}/r.parquet')),
              km AS (SELECT i.state, i.parcel_id, any_value(i.parcel_id_kind) kind, any_value(i.county) county
                     FROM read_parquet('{S}/parcel_index.parquet') i
                     SEMI JOIN (SELECT DISTINCT rec_state, pkey FROM recs WHERE pkey IS NOT NULL AND pkey<>'' AND rec_state IS NOT NULL) k
                       ON k.rec_state=i.state AND k.pkey=i.parcel_id
                     GROUP BY 1,2),
              ki AS (SELECT i.state, i.addr_base, count(DISTINCT i.parcel_id) n, any_value(i.parcel_id) pid,
                            any_value(i.parcel_id_kind) kind, any_value(i.county) county
                     FROM read_parquet('{S}/parcel_index.parquet') i
                     SEMI JOIN (SELECT DISTINCT rec_state, address_base FROM recs WHERE address_base IS NOT NULL AND address_base<>'' AND rec_state IS NOT NULL) k
                       ON k.rec_state=i.state AND k.address_base=i.addr_base
                     GROUP BY 1,2)
              SELECT {PMAP_SEL} FROM (
              SELECT r.record_id, r.dataset, r.key_type, r.rec_state,
                CASE WHEN km.parcel_id IS NOT NULL THEN km.parcel_id WHEN ki.n=1 THEN ki.pid END parcel_id,
                CASE WHEN km.parcel_id IS NOT NULL THEN km.kind WHEN ki.n=1 THEN ki.kind END parcel_id_kind,
                CASE WHEN km.parcel_id IS NOT NULL THEN km.county WHEN ki.n=1 THEN ki.county END parcel_county,
                r.rec_state parcel_state,
                CASE WHEN km.parcel_id IS NOT NULL THEN 'parcel_key' WHEN ki.addr_base IS NULL THEN 'unmatched'
                     WHEN ki.n=1 THEN 'address_unique' ELSE 'address_ambiguous' END match_method,
                CASE WHEN km.parcel_id IS NOT NULL THEN 1 ELSE coalesce(ki.n,0) END match_cardinality,
                CASE WHEN km.parcel_id IS NOT NULL THEN 0.95 WHEN ki.n=1 THEN 0.85 WHEN ki.n>1 THEN 0.5 END match_confidence,
                NULL parcel_candidates
              FROM recs r
              LEFT JOIN km ON km.state=r.rec_state AND km.parcel_id=r.pkey AND r.pkey IS NOT NULL AND r.pkey<>''
              LEFT JOIN ki ON ki.state=r.rec_state AND ki.addr_base=r.address_base AND r.address_base IS NOT NULL AND r.address_base<>'')
            ) TO '{loc}/p.parquet' (FORMAT PARQUET)""")
        # atomic-ish partition swap: write new dir then replace
        for key, fn in (("records", "r"), ("canonical_map", "c"), ("parcel_map", "p")):
            if fn == "p" and not st:
                continue
            tmpdir = pdirs[key] + "._new"
            shutil.rmtree(tmpdir, ignore_errors=True); os.makedirs(tmpdir, exist_ok=True)
            shutil.move(f"{loc}/{fn}.parquet", f"{tmpdir}/data_0.parquet")
            shutil.rmtree(pdirs[key], ignore_errors=True)
            os.rename(tmpdir, pdirs[key])
        n = con.execute(f"SELECT count(*) FROM read_parquet('{pdirs['records']}/*.parquet')").fetchone()[0]
        att = None
        if st:
            att = con.execute(f"""SELECT sum((match_method='parcel_key')::INT),
                sum((match_method='address_unique')::INT) FROM read_parquet('{pdirs['parcel_map']}/*.parquet')""").fetchone()
        out.append({"dataset": ds, "records": n, "attach": list(att) if att else None})
        print(f"ADD {ds}: {n:,} records | attach {att}", flush=True)
        shutil.rmtree(loc, ignore_errors=True)
    fed.commit()
    return out


@app.function(image=img, volumes={"/fed": fed}, timeout=1800, cpu=16.0, memory=65536)
def summary():
    """Per-dataset rollup of the partitioned store (for the license register)."""
    con = _con()
    return con.execute(f"""SELECT dataset, any_value(dataset_type), any_value(jurisdiction),
        any_value(source_url), any_value(source_license), count(*) recs
      FROM read_parquet('{P}/records/*/*.parquet', hive_partitioning=1)
      GROUP BY dataset ORDER BY recs DESC""").fetchall()


@app.local_entrypoint()
def main(step: str = "migrate", files: str = "[]"):
    if step == "migrate":
        import json
        print(json.dumps(migrate.remote(), indent=1))
    else:
        print(add.remote(files))

@app.function(image=img, volumes={"/fed": fed}, timeout=14400, cpu=16.0, memory=65536)
def sanitize(datasets_json: str = "[]"):
    """DATE-SANITY BACKFILL over existing record partitions. Rewrites only the
    partitions that contain offenders (pre-1900 / 1900-01-01 placeholder /
    far-future); raw values preserved in attributes.event_date_raw. Returns
    per-dataset before/after offender counts."""
    import os, json, shutil, glob as g
    fed.reload()
    con = _con()
    want = set(json.loads(datasets_json))
    out = []
    for junk in g.glob(f"{P}/records/dataset=*._sane"):
        shutil.rmtree(junk, ignore_errors=True)   # leftovers from an interrupted run
    for d in sorted(g.glob(f"{P}/records/dataset=*")):
        if d.endswith("._sane") or not os.path.isdir(d):
            continue
        ds = os.path.basename(d).split("=", 1)[1].replace("%3A", ":")
        if want and ds not in want:
            continue
        info = con.execute(f"DESCRIBE SELECT * FROM read_parquet('{d}/*.parquet')").fetchall()
        cols = [c[0] for c in info]
        ctyp = {c[0]: c[1] for c in info}
        if "event_date" not in cols:
            continue
        nbad = con.execute(f"""SELECT count(*) FROM read_parquet('{d}/*.parquet')
            WHERE {_ED} IS NOT NULL AND {_ED_BAD}""").fetchone()[0]
        if nbad == 0:
            continue
        sel = _sane_select(cols, ctyp)
        tmp = d + "._sane"
        shutil.rmtree(tmp, ignore_errors=True); os.makedirs(tmp)
        con.execute(f"COPY (SELECT {sel} FROM read_parquet('{d}/*.parquet')) TO '{tmp}/data_0.parquet' (FORMAT PARQUET)")
        n0 = con.execute(f"SELECT count(*) FROM read_parquet('{d}/*.parquet')").fetchone()[0]
        n1 = con.execute(f"SELECT count(*) FROM read_parquet('{tmp}/data_0.parquet')").fetchone()[0]
        assert n0 == n1, f"{ds}: row count changed {n0}->{n1}"
        shutil.rmtree(d); os.rename(tmp, d)
        out.append({"dataset": ds, "offenders_nulled": nbad, "rows": n1})
        print(f"SANITIZE {ds}: {nbad:,} bad dates nulled (raw kept) / {n1:,} rows", flush=True)
    fed.commit()
    return out

@app.function(image=img, volumes={"/fed": fed}, timeout=7200, cpu=8.0, memory=32768)
def normalize_pmaps():
    """Rewrite every parcel_map partition file to PMAP_SHAPE (uniform column
    order + types) so parquet filter pushdown binds correctly across the tree."""
    import os, shutil, glob as g
    fed.reload()
    con = _con()
    fixed = 0
    for d in sorted(g.glob(f"{P}/parcel_map/dataset=*")):
        if not os.path.isdir(d) or d.endswith("._norm"):
            continue
        if not g.glob(f"{d}/*.parquet"):
            continue
        info = con.execute(f"DESCRIBE SELECT * FROM read_parquet('{d}/*.parquet')").fetchall()
        have = [(c[0], c[1]) for c in info]
        if have == PMAP_SHAPE:
            continue
        cols = {c[0] for c in info}
        sel = ", ".join(f'CAST("{c}" AS {t}) "{c}"' if c in cols else f'NULL::{t} "{c}"'
                        for c, t in PMAP_SHAPE)
        tmp = d + "._norm"
        shutil.rmtree(tmp, ignore_errors=True); os.makedirs(tmp)
        con.execute(f"COPY (SELECT {sel} FROM read_parquet('{d}/*.parquet')) TO '{tmp}/data_0.parquet' (FORMAT PARQUET)")
        n0 = con.execute(f"SELECT count(*) FROM read_parquet('{d}/*.parquet')").fetchone()[0]
        n1 = con.execute(f"SELECT count(*) FROM read_parquet('{tmp}/data_0.parquet')").fetchone()[0]
        assert n0 == n1, f"{d}: {n0} -> {n1}"
        shutil.rmtree(d); os.rename(tmp, d)
        fixed += 1
    fed.commit()
    print(f"normalized {fixed} parcel_map partitions", flush=True)
    return fixed
