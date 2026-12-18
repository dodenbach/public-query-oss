"""
#8 SPLINK full-graph — probabilistic entity linkage (Fellegi-Sunter, calibrated) over
the FULL business-entity graph, producing a LABELLED linkage layer for the serve. The
pilot (modal_splink_pilot.py, SAM+FL SOS) validated the model; this scales it.

DESIGN (person-safe by construction + precision-first + cost-minimizing):
  * UNIT = the serve's own `entity_key` (upper-normalized name). Edges are keyed by
    entity_key so serve integration is a DIRECT lookup (compute an entity's key ->
    fetch probable-same keys); no canonical_entity_id join needed.
  * BUSINESS ONLY: candidates are filtered by is_biz_safe() (imported VERBATIM from
    server/store.py). Individuals are never linked -> the 77.8M assessor owners drop
    out, honoring person-exclusion AND cutting scale.
  * ADDRESS-FREQUENCY SUPPRESSION (the Rocket-cluster lesson): an address used by > 8
    distinct entities is a registered-agent / mail-drop and is NULLed so it never
    drives a merge; only rare (real shared-identity) addresses survive.
  * LABELLED, NEVER AUTO-MERGED: output is served_p/splink_edges/ (entity_key pairs +
    CALIBRATED match_probability). The serve REPORTS these as "probable-same" (same
    safety model as name_unique_edges); canonical_map is untouched. Zero merge risk.

TWO STAGES so the expensive scan is cached and model tuning re-runs cheaply:
  candidates : full 315M-row scan of records -> is_biz_safe filter -> distinct business
               entities (entity_key, rep name, rare address, sources). Resumable per
               dataset. One-time heavy read. -> staging/splink/candidates.parquet
  link       : read candidates (small) -> Splink (EM calibration) -> served_p/splink_edges.
               Cheap; re-run for threshold/blocking tuning without re-scanning.

  MODAL_PROFILE=YOUR_MODAL_PROFILE modal run ingest/modal_splink_full.py::run_candidates
  MODAL_PROFILE=YOUR_MODAL_PROFILE modal run ingest/modal_splink_full.py::run_link
"""
import modal, os

app = modal.App("pq-splink-full")
HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)

# candidate scan needs DuckDB + the serve's is_biz_safe macros: mount server/ and import
# _MACROS VERBATIM so business-shape filtering is byte-identical to what the serve applies.
scan_img = (modal.Image.debian_slim(python_version="3.12")
            .pip_install("duckdb==1.1.3", "boto3")
            .add_local_dir(os.path.join(ROOT, "server"), remote_path="/root/server", copy=True))
link_img = (modal.Image.debian_slim(python_version="3.12")
            .pip_install("splink", "pandas"))  # latest splink (its own duckdb; EM bug fixed)
R2 = modal.Secret.from_name("r2-credentials")

STG = "pubquery/staging/splink"


def _r2(con):
    import os
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"SET s3_endpoint='{os.environ['R2_ENDPOINT'].replace('https://','')}';")
    con.execute(f"SET s3_access_key_id='{os.environ['R2_ACCESS_KEY_ID']}';")
    con.execute(f"SET s3_secret_access_key='{os.environ['R2_SECRET_ACCESS_KEY']}';")
    con.execute("SET s3_url_style='path'; SET s3_use_ssl=true;")


@app.function(image=scan_img, secrets=[R2], timeout=14400, cpu=8.0, memory=65536)
def candidates(aggregate_only: bool = False):
    """Full scan: per-dataset, keep is_biz_safe business entities only. Writes a small
    per-dataset partial (entity_key, ename, eaddr, source_dataset, nrec); resumable via
    a _cdone marker. Then aggregates all partials into candidates.parquet with global
    address-frequency suppression."""
    import duckdb, os, sys, hashlib, boto3
    sys.path.insert(0, "/root")
    from server.store import _MACROS  # is_biz_safe VERBATIM from the serve
    os.makedirs("/tmp/spill", exist_ok=True)
    con = duckdb.connect(config={"threads": 8})
    con.execute("SET memory_limit='48GB'; SET temp_directory='/tmp/spill'; SET preserve_insertion_order=false;")
    _r2(con)
    con.execute(_MACROS)
    b = os.environ.get("R2_BUCKET", "YOUR-R2-BUCKET")
    s3 = boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"], aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"], aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])
    pg = s3.get_paginator("list_objects_v2")

    parts = []
    for page in pg.paginate(Bucket=b, Prefix="pubquery/served_p/records/", Delimiter="/"):
        parts += [cp["Prefix"].split("dataset=", 1)[1].rstrip("/") for cp in page.get("CommonPrefixes", []) if "dataset=" in cp["Prefix"]]
    cdone = set()
    for page in pg.paginate(Bucket=b, Prefix=f"{STG}/_cdone/"):
        cdone |= {o["Key"].rsplit("/", 1)[-1] for o in page.get("Contents", [])}
    print(f"record datasets: {len(parts)} | cdone: {len(cdone)}", flush=True)

    if not aggregate_only:
        done = 0; kept = 0; errs = 0
        for i, ds in enumerate(parts):
            tag = hashlib.md5(ds.encode()).hexdigest()[:12]
            if tag in cdone:
                continue
            enc = "dataset=" + ds.replace(":", "%3A")
            rec = f"read_parquet('s3://{b}/pubquery/served_p/records/{enc}/*.parquet', union_by_name=1)"
            local = "/tmp/cand.parquet"
            try:
                # business-safe entities only; clean name for fuzzy match; keep raw key +
                # address_base. Aggregate to distinct (entity_key, address_base) within the
                # dataset so one dataset can't inflate an address's global frequency.
                n = con.execute(f"""COPY (
                    SELECT entity_key,
                           any_value(entity_name) AS entity_name,
                           upper(regexp_replace(trim(any_value(entity_name)), '[^A-Za-z0-9 ]', '', 'g')) AS ename,
                           NULLIF(upper(trim(coalesce(address_base,''))),'') AS eaddr,
                           '{ds}' AS source_dataset,
                           count(*) AS nrec
                    FROM {rec}
                    WHERE entity_key IS NOT NULL AND entity_key<>'' AND length(entity_key)>4
                      AND is_biz_safe(entity_name)
                    GROUP BY entity_key, eaddr
                ) TO '{local}' (FORMAT PARQUET)""").fetchone()
                m = n[0] if n else 0
                if m > 0:
                    s3.upload_file(local, b, f"{STG}/parts/{tag}.parquet")
                    kept += m
                if os.path.exists(local):
                    os.remove(local)
            except Exception as e:
                errs += 1; print(f"[{i}] {ds[:40]} ERR {str(e)[:140]}", flush=True)
            s3.put_object(Bucket=b, Key=f"{STG}/_cdone/{tag}", Body=b"")
            done += 1
            if done % 50 == 0:
                print(f"progress {i}/{len(parts)} done={done} kept_rows={kept:,} errs={errs}", flush=True)
        print(f"SCAN DONE kept_rows={kept:,} errs={errs}", flush=True)

    # AGGREGATE: distinct business entity = entity_key. Representative name = the mode of
    # ename. Representative address = the entity's most-common rare address (global
    # frequency > 8 -> NULL). source_datasets = the set. This is the Splink input.
    P = f"read_parquet('s3://{b}/{STG}/parts/*.parquet')"
    con.execute(f"""CREATE TABLE k AS
        SELECT entity_key,
               arg_max(ename, nrec) AS ename,
               list(DISTINCT eaddr) FILTER (eaddr IS NOT NULL) AS addrs,
               string_agg(DISTINCT source_dataset, ',') AS sources,
               sum(nrec) AS nrec,
               -- entity's most-common address (by summed nrec) as its representative
               arg_max(eaddr, nrec) FILTER (eaddr IS NOT NULL) AS rep_addr
        FROM (SELECT entity_key, ename, eaddr, source_dataset, sum(nrec) nrec
              FROM {P} GROUP BY 1,2,3,4)
        GROUP BY entity_key""")
    # global address frequency: how many DISTINCT entity_keys share each rep_addr
    con.execute("""CREATE TABLE af AS
        SELECT rep_addr, count(*) c FROM k WHERE rep_addr IS NOT NULL GROUP BY 1""")
    con.execute("""CREATE TABLE cand AS
        SELECT k.entity_key AS unique_id, k.ename, k.sources, k.nrec,
               CASE WHEN a.c <= 8 THEN k.rep_addr ELSE NULL END AS eaddr
        FROM k LEFT JOIN af a ON a.rep_addr = k.rep_addr
        WHERE k.ename IS NOT NULL AND length(k.ename) > 4""")
    con.execute(f"COPY cand TO 's3://{b}/{STG}/candidates.parquet' (FORMAT PARQUET)")
    stats = con.execute("""SELECT count(*) n, count(eaddr) with_addr,
        count(DISTINCT eaddr) uniq_addr FROM cand""").fetchone()
    out = {"candidate_entities": stats[0], "with_rare_address": stats[1], "distinct_addresses": stats[2]}
    print(f"CANDIDATES {out}", flush=True)
    return out


@app.function(image=link_img, secrets=[R2], timeout=10800, cpu=16.0, memory=131072)
def link(predict_threshold: float = 0.95, cluster_threshold: float = 0.98):
    """Read candidates.parquet -> Splink (EM-calibrated) -> served_p/splink_edges/. Edges
    are entity_key pairs with a CALIBRATED match_probability. Read-only w.r.t. the serve;
    this only writes the additive splink_edges store."""
    import duckdb, os  # writes via DuckDB COPY TO s3:// (httpfs), no boto3 needed
    con = duckdb.connect()
    con.execute("SET memory_limit='110GB'; SET temp_directory='/tmp';")
    _r2(con)
    b = os.environ.get("R2_BUCKET", "YOUR-R2-BUCKET")
    df = con.execute(f"""SELECT unique_id, ename, eaddr, sources
        FROM read_parquet('s3://{b}/{STG}/candidates.parquet')""").df()
    df["unique_id"] = df["unique_id"].astype(str)
    df["ename"] = df["ename"].fillna("").astype(str)
    n = len(df)
    print(f"candidate entities: {n:,}", flush=True)

    from splink import Linker, SettingsCreator, DuckDBAPI, block_on
    import splink.comparison_library as cl
    settings = SettingsCreator(
        link_type="dedupe_only",
        probability_two_random_records_match=1e-6,
        # PRECISION blocking: exact cleaned-name OR exact rare-address. Bounds pairs;
        # each distinct name/address is its own block.
        blocking_rules_to_generate_predictions=[block_on("ename"), block_on("eaddr")],
        comparisons=[
            cl.JaroWinklerAtThresholds("ename", [0.95, 0.88]),
            cl.LevenshteinAtThresholds("eaddr", [2, 5]),
        ],
        retain_intermediate_calculation_columns=False,
    )
    linker = Linker(df, settings, DuckDBAPI())
    linker.training.estimate_u_using_random_sampling(max_pairs=5_000_000)
    linker.training.estimate_parameters_using_expectation_maximisation(block_on("eaddr"))
    preds = linker.inference.predict(threshold_match_probability=predict_threshold)
    pdf = preds.as_duckdbpyrelation().df()
    print(f"edges >= {predict_threshold}: {len(pdf):,}", flush=True)

    import duckdb as d2
    c2 = d2.connect(); c2.register("p", pdf)
    _r2(c2)
    # SELF-CONTAINED symmetric edge list keyed by entity_key, carrying BOTH sides'
    # representative name + sources so the serve needs NO reverse lookup: it fetches the
    # queried entity's key and directly has the matched entity's name/sources to report.
    # Names are is_biz_safe businesses only (candidate filter) -> person-safe by construction.
    cand = f"read_parquet('s3://{b}/{STG}/candidates.parquet')"
    c2.execute(f"""CREATE TABLE edges AS
        WITH e AS (
          SELECT least(unique_id_l, unique_id_r) AS entity_key_a,
                 greatest(unique_id_l, unique_id_r) AS entity_key_b,
                 max(match_probability) AS match_probability
          FROM p WHERE unique_id_l <> unique_id_r
          GROUP BY 1,2)
        SELECT e.entity_key_a, ca.ename AS name_a, ca.sources AS sources_a,
               e.entity_key_b, cb.ename AS name_b, cb.sources AS sources_b,
               e.match_probability
        FROM e
        LEFT JOIN {cand} ca ON ca.unique_id = e.entity_key_a
        LEFT JOIN {cand} cb ON cb.unique_id = e.entity_key_b""")
    ne = c2.execute("SELECT count(*) FROM edges").fetchone()[0]
    # cross-source edges (a link the exact-match resolver could never make) as a headline
    xsrc = c2.execute("""SELECT count(*) FROM edges
        WHERE sources_a IS NOT NULL AND sources_b IS NOT NULL AND sources_a <> sources_b""").fetchone()[0]
    c2.execute(f"COPY edges TO 's3://{b}/pubquery/served_p/splink_edges/data.parquet' (FORMAT PARQUET)")
    # sample: highest-probability edges where the two names DIFFER (the true fuzzy links,
    # not exact-name dupes) — the value #8 adds over exact matching.
    samp = c2.execute("""SELECT name_a, name_b, sources_a, sources_b, round(match_probability,4) p
        FROM edges WHERE name_a <> name_b ORDER BY match_probability DESC LIMIT 10""").fetchall()
    out = {"candidate_entities": n, "edges": ne, "cross_source_edges": xsrc,
           "predict_threshold": predict_threshold, "sample": samp}
    print(f"SPLINK_EDGES {out}", flush=True)
    return out


refine_img = modal.Image.debian_slim(python_version="3.12").pip_install("duckdb==1.1.3")


@app.function(image=refine_img, secrets=[R2], timeout=1800, cpu=4.0, memory=16384)
def refine():
    """PRECISION post-filter on splink_edges (no Splink recompute): drop NUMBERED/SERIES
    variants — edges whose two names are identical EXCEPT for a numeric or roman series
    token ('PROJECT 1' vs 'PROJECT 2', 'PARTNERSHIP I' vs 'PARTNERSHIP IV', 'MI G1' vs
    'MI G3'). These are DISTINCT legal entities that merely share a name stem + address;
    calling them the same entity is a false positive. Surgical: exact-name cross-source
    dupes (name_a = name_b) are KEPT (base equal but names equal -> not dropped); genuine
    fuzzy matches (base differs) are KEPT. Only base_a = base_b AND name_a <> name_b drops.
    Drop-direction is the safe one (a lost true link << a wrong 'same entity' claim)."""
    import duckdb, os
    con = duckdb.connect()
    con.execute("SET memory_limit='12GB'; SET temp_directory='/tmp';")
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"SET s3_endpoint='{os.environ['R2_ENDPOINT'].replace('https://','')}';")
    con.execute(f"SET s3_access_key_id='{os.environ['R2_ACCESS_KEY_ID']}';")
    con.execute(f"SET s3_secret_access_key='{os.environ['R2_SECRET_ACCESS_KEY']}';")
    con.execute("SET s3_url_style='path'; SET s3_use_ssl=true;")
    b = os.environ.get("R2_BUCKET", "YOUR-R2-BUCKET")
    E = f"s3://{b}/pubquery/served_p/splink_edges/data.parquet"
    BAK = f"s3://{b}/pubquery/served_p/splink_edges/data.prerefine.bak.parquet"
    con.execute(f"COPY (SELECT * FROM read_parquet('{E}')) TO '{BAK}' (FORMAT PARQUET)")
    # base = name minus (a) any token containing a digit, (b) standalone roman-numeral
    # series tokens (enumerated I..XX so real words like CIVIC/MIX are never stripped).
    base = ("trim(regexp_replace(regexp_replace(regexp_replace(upper({c}),"
            "'\\b\\w*[0-9]\\w*\\b',' ','g'),"
            "'\\b(I{{1,3}}|IV|VI{{0,3}}|IX|XI{{0,3}}|XIV|XV|XVI{{0,3}}|XIX|XX)\\b',' ','g'),"
            "'\\s+',' ','g'))")
    ba, bb = base.format(c="name_a"), base.format(c="name_b")
    n0 = con.execute(f"SELECT count(*) FROM read_parquet('{E}')").fetchone()[0]
    con.execute(f"""CREATE TABLE kept AS SELECT * FROM read_parquet('{E}')
        WHERE name_a IS NULL OR name_b IS NULL OR name_a = name_b
           OR NOT ({ba} = {bb} AND {ba} <> '')""")
    n1 = con.execute("SELECT count(*) FROM kept").fetchone()[0]
    con.execute(f"COPY kept TO '{E}' (FORMAT PARQUET)")
    xsrc = con.execute("""SELECT count(*) FROM kept WHERE sources_a IS NOT NULL
        AND sources_b IS NOT NULL AND sources_a <> sources_b""").fetchone()[0]
    samp = con.execute("""SELECT name_a, name_b, round(match_probability,4) p FROM kept
        WHERE name_a <> name_b ORDER BY match_probability DESC LIMIT 12""").fetchall()
    out = {"before": n0, "after": n1, "dropped_series_variants": n0 - n1,
           "cross_source_after": xsrc, "sample": samp}
    print(f"REFINE {out}", flush=True)
    return out


@app.local_entrypoint()
def run_refine():
    import json
    print("REFINE:", json.dumps(refine.remote(), default=str))


@app.function(image=scan_img, secrets=[R2], timeout=900, cpu=4.0, memory=16384)
def sample_for_test(n: int = 6):
    """Deterministic positive test cases: pick high-prob fuzzy edges, resolve
    entity_key_a -> a canonical_entity_id (pruned by the edge's own source dataset) so
    the live /entity/id lookup can be verified against a KNOWN expected probable_same."""
    import duckdb, os
    con = duckdb.connect(); con.execute("SET memory_limit='12GB'; SET temp_directory='/tmp';")
    _r2(con)
    b = os.environ.get("R2_BUCKET", "YOUR-R2-BUCKET")
    E = f"s3://{b}/pubquery/served_p/splink_edges/data.parquet"
    edges = con.execute(f"""SELECT entity_key_a, name_a, sources_a, name_b, match_probability
        FROM read_parquet('{E}')
        WHERE name_a <> name_b AND sources_a IS NOT NULL
        ORDER BY match_probability DESC LIMIT 500""").fetchall()
    out = []
    seen = set()
    for ka, na, srcs, nb, p in edges:
        ds = (srcs or "").split(",")[0].strip()
        if not ds or ds in seen:
            continue
        enc = "dataset=" + ds.replace(":", "%3A")
        rec = f"read_parquet('s3://{b}/pubquery/served_p/records/{enc}/*.parquet', union_by_name=1)"
        cm = f"read_parquet('s3://{b}/pubquery/served_p/canonical_map/{enc}/*.parquet', union_by_name=1)"
        try:
            row = con.execute(f"""SELECT c.canonical_entity_id
                FROM {rec} r JOIN {cm} c ON c.record_id=r.record_id
                WHERE r.entity_key = ? AND c.canonical_entity_id IS NOT NULL LIMIT 1""", [ka]).fetchone()
        except Exception:
            row = None
        if row and row[0]:
            out.append({"canonical_entity_id": row[0], "entity_key_a": ka,
                        "expect_linked_like": nb, "prob": round(p, 4), "dataset": ds})
            seen.add(ds)
        if len(out) >= n:
            break
    print(f"SAMPLE_FOR_TEST {out}", flush=True)
    return out


@app.local_entrypoint()
def run_sample():
    import json
    print("SAMPLE:", json.dumps(sample_for_test.remote(), default=str))


@app.local_entrypoint()
def run_candidates(aggregate_only: str = "no"):
    import json
    print("CANDIDATES:", json.dumps(candidates.remote(aggregate_only == "yes"), default=str))


@app.local_entrypoint()
def run_link():
    import json
    print("LINK:", json.dumps(link.remote(), default=str))
