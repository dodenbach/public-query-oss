"""
#7 EXTERNAL CROSSWALKS + CORPORATE HIERARCHY — bridge GLEIF (LEI + parent/child
hierarchy) and SEC EDGAR (CIK + tickers) to the entities we serve, as a LABELLED
`external_entity` tier (never merged into canonical_map). The genuinely-new capability
over the existing internal shared-ID crosswalks: corporate PARENT/SUBSIDIARY structure.

Local prep (free, done outside Modal) produced three parquets (mounted here):
  gleif_lei.parquet       3.4M LEI -> legal_name/address/reg#/jurisdiction (358K US)
  gleif_hierarchy.parquet 383K child_lei -> parent_lei (+ rel_type)
  edgar.parquet           7,997 CIK -> tickers/name (public companies)

BRIDGE (precision-first, person-safe):
  * match target = the Splink candidates.parquet (our 28.8M is_biz_safe business
    entities: unique_id=entity_key, ename=cleaned name). Reusing it = no new store scan
    AND inherits the person-exclusion (individuals never enter).
  * only NAME-UNIQUE external entities bridge (a normalized name mapping to exactly ONE
    LEI / CIK), the same precision rule as the name_unique tier — a generic shared name
    never links. Keyed by entity_key so the serve lookup mirrors splink_edges.

OUTPUT: served_p/external_entity/data.parquet keyed by entity_key:
  lei, lei_name, jurisdiction, cik, tickers, parent_lei, parent_name,
  n_subsidiaries, subsidiary_names(list, capped). Reported, never merged.

  MODAL_PROFILE=YOUR_MODAL_PROFILE modal run ingest/modal_gleif_bridge.py::run
"""
import os
import modal, os

app = modal.App("pq-gleif-bridge")
HERE = os.path.dirname(os.path.abspath(__file__))
WORK = os.environ.get("PQ_WORK_DIR", "./work/x7")
img = (modal.Image.debian_slim(python_version="3.12")
       .pip_install("duckdb==1.1.3")
       .add_local_file(f"{WORK}/gleif_lei.parquet", "/data/gleif_lei.parquet", copy=True)
       .add_local_file(f"{WORK}/gleif_hierarchy.parquet", "/data/gleif_hierarchy.parquet", copy=True)
       .add_local_file(f"{WORK}/edgar.parquet", "/data/edgar.parquet", copy=True))
R2 = modal.Secret.from_name("r2-credentials")

# SAME normalization as the Splink candidate ename (so GLEIF/EDGAR names line up with
# our entity_key match target): upper, strip non-alphanumeric-or-space, collapse spaces.
def _norm(col):
    return (f"upper(regexp_replace(regexp_replace(trim({col}),'[^A-Za-z0-9 ]','','g'),"
            f"'\\s+',' ','g'))")

# corporate-control relationships only (funds/subfunds/feeders are a different tree).
_CTRL = "('IS_DIRECTLY_CONSOLIDATED_BY','IS_ULTIMATELY_CONSOLIDATED_BY','IS_INTERNATIONAL_BRANCH_OF')"


@app.function(image=img, secrets=[R2], timeout=3600, cpu=8.0, memory=32768)
def bridge():
    import duckdb, os
    con = duckdb.connect(); con.execute("SET memory_limit='26GB'; SET temp_directory='/tmp';")
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"SET s3_endpoint='{os.environ['R2_ENDPOINT'].replace('https://','')}';")
    con.execute(f"SET s3_access_key_id='{os.environ['R2_ACCESS_KEY_ID']}';")
    con.execute(f"SET s3_secret_access_key='{os.environ['R2_SECRET_ACCESS_KEY']}';")
    con.execute("SET s3_url_style='path'; SET s3_use_ssl=true;")
    b = os.environ.get("R2_BUCKET", "YOUR-R2-BUCKET")
    CAND = f"read_parquet('s3://{b}/pubquery/staging/splink/candidates.parquet')"

    # --- name-unique GLEIF (US) and EDGAR bridges ---
    con.execute(f"""CREATE TABLE gl AS
        SELECT lei, legal_name, jurisdiction, {_norm('legal_name')} AS gname
        FROM read_parquet('/data/gleif_lei.parquet')
        WHERE country='US' AND legal_name IS NOT NULL AND length(legal_name)>4""")
    con.execute("""CREATE TABLE gl_uniq AS
        SELECT gname, any_value(lei) lei, any_value(legal_name) legal_name, any_value(jurisdiction) jurisdiction
        FROM gl GROUP BY gname HAVING count(DISTINCT lei)=1""")
    con.execute(f"""CREATE TABLE ed AS
        SELECT cik, cname, tickers, {_norm('cname')} AS gname
        FROM read_parquet('/data/edgar.parquet') WHERE cname IS NOT NULL AND length(cname)>4""")
    con.execute("""CREATE TABLE ed_uniq AS
        SELECT gname, any_value(cik) cik, any_value(cname) cname, any_value(tickers) tickers
        FROM ed GROUP BY gname HAVING count(DISTINCT cik)=1""")

    # --- hierarchy with names: for a given LEI, its PARENT (this lei is the child) ---
    con.execute(f"""CREATE TABLE parent_of AS
        SELECT h.child_lei AS lei, h.parent_lei AS parent_lei, p.legal_name AS parent_name
        FROM read_parquet('/data/gleif_hierarchy.parquet') h
        JOIN read_parquet('/data/gleif_lei.parquet') p ON p.lei = h.parent_lei
        WHERE h.rel_type IN {_CTRL}
        QUALIFY row_number() OVER (PARTITION BY h.child_lei
                 ORDER BY CASE h.rel_type WHEN 'IS_DIRECTLY_CONSOLIDATED_BY' THEN 0 ELSE 1 END)=1""")
    # for a given LEI, its SUBSIDIARIES (this lei is the parent), capped list
    con.execute(f"""CREATE TABLE subs_of AS
        SELECT h.parent_lei AS lei, count(*) AS n_subsidiaries,
               list(c.legal_name)[1:10] AS subsidiary_names
        FROM read_parquet('/data/gleif_hierarchy.parquet') h
        JOIN read_parquet('/data/gleif_lei.parquet') c ON c.lei = h.child_lei
        WHERE h.rel_type IN {_CTRL}
        GROUP BY h.parent_lei""")

    # --- match bridges to our entity_keys (candidates.ename) ---
    con.execute(f"""CREATE TABLE ext AS
        WITH m_gl AS (
          SELECT DISTINCT c.unique_id AS entity_key, g.lei, g.legal_name AS lei_name, g.jurisdiction
          FROM {CAND} c JOIN gl_uniq g ON g.gname = c.ename),
        m_ed AS (
          SELECT DISTINCT c.unique_id AS entity_key, e.cik, e.tickers
          FROM {CAND} c JOIN ed_uniq e ON e.gname = c.ename)
        SELECT coalesce(g.entity_key, e.entity_key) AS entity_key,
               g.lei, g.lei_name, g.jurisdiction,
               e.cik, e.tickers,
               p.parent_lei, p.parent_name,
               s.n_subsidiaries, s.subsidiary_names
        FROM m_gl g
        FULL JOIN m_ed e ON e.entity_key = g.entity_key
        LEFT JOIN parent_of p ON p.lei = g.lei
        LEFT JOIN subs_of  s ON s.lei = g.lei""")
    stats = con.execute("""SELECT count(*) n, count(lei) with_lei, count(cik) with_cik,
        count(parent_lei) with_parent, count(n_subsidiaries) with_subs FROM ext""").fetchone()
    con.execute(f"COPY ext TO 's3://{b}/pubquery/served_p/external_entity/data.parquet' (FORMAT PARQUET)")
    samp = con.execute("""SELECT lei_name, tickers, parent_name, n_subsidiaries FROM ext
        WHERE parent_name IS NOT NULL ORDER BY n_subsidiaries DESC NULLS LAST LIMIT 8""").fetchall()
    out = {"entity_keys": stats[0], "with_lei": stats[1], "with_cik": stats[2],
           "with_parent": stats[3], "with_subsidiaries": stats[4], "sample": samp}
    print(f"EXTERNAL_ENTITY {out}", flush=True)
    return out


@app.function(image=img, secrets=[R2], timeout=900, cpu=4.0, memory=16384)
def sample_ext_test(n: int = 6):
    """Deterministic positive test cases for the external_ids serve tier: entity_keys
    WITH a corporate parent, resolved to a canonical_entity_id (pruned via the entity's
    source dataset from candidates)."""
    import duckdb, os
    con = duckdb.connect(); con.execute("SET memory_limit='12GB'; SET temp_directory='/tmp';")
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"SET s3_endpoint='{os.environ['R2_ENDPOINT'].replace('https://','')}';")
    con.execute(f"SET s3_access_key_id='{os.environ['R2_ACCESS_KEY_ID']}';")
    con.execute(f"SET s3_secret_access_key='{os.environ['R2_SECRET_ACCESS_KEY']}';")
    con.execute("SET s3_url_style='path'; SET s3_use_ssl=true;")
    b = os.environ.get("R2_BUCKET", "YOUR-R2-BUCKET")
    EXT = f"s3://{b}/pubquery/served_p/external_entity/data.parquet"
    CAND = f"s3://{b}/pubquery/staging/splink/candidates.parquet"
    cand = con.execute(f"""SELECT e.entity_key, e.lei_name, e.parent_name, e.n_subsidiaries, c.sources
        FROM read_parquet('{EXT}') e JOIN read_parquet('{CAND}') c ON c.unique_id = e.entity_key
        WHERE e.parent_lei IS NOT NULL ORDER BY e.n_subsidiaries DESC NULLS LAST LIMIT 300""").fetchall()
    out = []; seen = set()
    for ek, lname, pname, nsub, srcs in cand:
        ds = (srcs or "").split(",")[0].strip()
        if not ds or ds in seen:
            continue
        enc = "dataset=" + ds.replace(":", "%3A")
        rec = f"read_parquet('s3://{b}/pubquery/served_p/records/{enc}/*.parquet', union_by_name=1)"
        cm = f"read_parquet('s3://{b}/pubquery/served_p/canonical_map/{enc}/*.parquet', union_by_name=1)"
        try:
            row = con.execute(f"""SELECT c.canonical_entity_id FROM {rec} r JOIN {cm} c ON c.record_id=r.record_id
                WHERE r.entity_key = ? AND c.canonical_entity_id IS NOT NULL LIMIT 1""", [ek]).fetchone()
        except Exception:
            row = None
        if row and row[0]:
            out.append({"canonical_entity_id": row[0], "entity_key": ek, "lei_name": lname,
                        "parent_name": pname, "n_subs": nsub, "dataset": ds})
            seen.add(ds)
        if len(out) >= n:
            break
    print(f"SAMPLE_EXT {out}", flush=True)
    return out


@app.local_entrypoint()
def run():
    import json
    print("GLEIF_BRIDGE:", json.dumps(bridge.remote(), default=str))


@app.local_entrypoint()
def run_sample():
    import json
    print("SAMPLE_EXT:", json.dumps(sample_ext_test.remote(), default=str))
