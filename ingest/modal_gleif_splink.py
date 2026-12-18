"""
GLEIF -> Splink fuzzy LEI bridge (compounds #7 + #8). The #7 external_ids tier bridges a
GLEIF LEI to our entity ONLY on an exact NAME-UNIQUE match. This links them FUZZILY via
the calibrated Splink model (name+address), catching (a) names that match ours but aren't
unique (disambiguated by address) and (b) same-address / near-identical-name cases exact
matching misses. Splink `link_only` links ACROSS the two datasets (GLEIF vs our
candidates) — it does NOT re-link our internal graph.

OUTPUT: served_p/gleif_splink_edges/data.parquet (entity_key -> lei + lei_name + prob),
surfaced in external_ids as PROBABLE (calibrated) LEI matches — labelled, never merged.
Person-safe: our side is the is_biz_safe candidates; GLEIF holders are legal entities;
serve re-masks defensively.

  MODAL_PROFILE=YOUR_MODAL_PROFILE modal run ingest/modal_gleif_splink.py::run
"""
import modal, os

app = modal.App("pq-gleif-splink")
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WORK = os.environ.get("PQ_WORK_DIR", "./work/x7")
img = (modal.Image.debian_slim(python_version="3.12")
       .pip_install("splink", "pandas")
       .add_local_file(f"{WORK}/gleif_lei.parquet", "/data/gleif_lei.parquet", copy=True))
R2 = modal.Secret.from_name("r2-credentials")

# same name normalization as the Splink candidate ename; a light street-suffix std so
# GLEIF addresses line up with our address_base distribution for the eaddr signal.
def _norm_name(c):
    return (f"upper(regexp_replace(regexp_replace(trim({c}),'[^A-Za-z0-9 ]','','g'),"
            f"'\\s+',' ','g'))")
def _std_addr(c):
    return (f"trim(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace("
            f"upper(coalesce({c},'')),'\\bSTREET\\b','ST'),'\\bAVENUE\\b','AVE'),"
            f"'\\bBOULEVARD\\b','BLVD'),'\\bDRIVE\\b','DR'),'\\s+',' ','g'))")


@app.function(image=img, secrets=[R2], timeout=10800, cpu=16.0, memory=131072)
def link(predict_threshold: float = 0.9):
    import duckdb, os
    con = duckdb.connect(); con.execute("SET memory_limit='110GB'; SET temp_directory='/tmp';")
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"SET s3_endpoint='{os.environ['R2_ENDPOINT'].replace('https://','')}';")
    con.execute(f"SET s3_access_key_id='{os.environ['R2_ACCESS_KEY_ID']}';")
    con.execute(f"SET s3_secret_access_key='{os.environ['R2_SECRET_ACCESS_KEY']}';")
    con.execute("SET s3_url_style='path'; SET s3_use_ssl=true;")
    b = os.environ.get("R2_BUCKET", "YOUR-R2-BUCKET")
    CAND = f"read_parquet('s3://{b}/pubquery/staging/splink/candidates.parquet')"

    # OUR side: entity_key -> (ename, std address). Keep only entities with an address so
    # the eaddr signal exists; keep the raw entity_key for the edge.
    ours = con.execute(f"""SELECT unique_id, ename, {_std_addr('eaddr')} AS eaddr, 'ours' AS source_dataset
        FROM {CAND} WHERE ename IS NOT NULL AND length(ename)>4""").df()
    # GLEIF side (US, active): lei -> (normalized name, std address).
    gl_df = con.execute(f"""SELECT lei AS unique_id, {_norm_name('legal_name')} AS ename,
             {_std_addr('addr1')} AS eaddr, 'gleif' AS source_dataset, legal_name
        FROM read_parquet('/data/gleif_lei.parquet')
        WHERE country='US' AND legal_name IS NOT NULL AND length(legal_name)>4""").df()
    import pandas as pd
    for df in (ours, gl_df):
        df["unique_id"] = df["unique_id"].astype(str)
        df["ename"] = df["ename"].fillna("").astype(str)
        df["eaddr"] = df["eaddr"].replace("", None)
    print(f"ours: {len(ours):,} | gleif US: {len(gl_df):,}", flush=True)

    from splink import Linker, SettingsCreator, DuckDBAPI, block_on
    import splink.comparison_library as cl
    settings = SettingsCreator(
        link_type="link_only",   # links ACROSS the two frames only, never within
        probability_two_random_records_match=1e-6,
        blocking_rules_to_generate_predictions=[block_on("ename"), block_on("eaddr")],
        comparisons=[cl.JaroWinklerAtThresholds("ename", [0.95, 0.88]),
                     cl.LevenshteinAtThresholds("eaddr", [2, 5])],
        retain_intermediate_calculation_columns=False,
    )
    linker = Linker([gl_df[["unique_id", "ename", "eaddr", "source_dataset"]],
                     ours[["unique_id", "ename", "eaddr", "source_dataset"]]],
                    settings, DuckDBAPI())
    linker.training.estimate_u_using_random_sampling(max_pairs=5_000_000)
    linker.training.estimate_parameters_using_expectation_maximisation(block_on("eaddr"))
    preds = linker.inference.predict(threshold_match_probability=predict_threshold)
    pdf = preds.as_duckdbpyrelation().df()
    print(f"cross edges >= {predict_threshold}: {len(pdf):,}", flush=True)

    import duckdb as d2
    c2 = d2.connect(); c2.register("p", pdf); c2.register("gl", gl_df)
    _r2(c2, b)
    # normalize edge direction: figure out which side is the LEI (source_dataset_l/r).
    # link_only preds carry source_dataset_l/r + unique_id_l/r; keep GLEIF<->ours pairs.
    c2.execute(f"""CREATE TABLE edges AS
        WITH e AS (
          SELECT CASE WHEN source_dataset_l='gleif' THEN unique_id_l ELSE unique_id_r END AS lei,
                 CASE WHEN source_dataset_l='gleif' THEN unique_id_r ELSE unique_id_l END AS entity_key,
                 CASE WHEN source_dataset_l='gleif' THEN ename_l ELSE ename_r END AS lei_ename,
                 match_probability
          FROM p WHERE source_dataset_l <> source_dataset_r)
        SELECT e.entity_key, e.lei, g.legal_name AS lei_name, max(e.match_probability) AS match_probability
        FROM e LEFT JOIN gl g ON g.unique_id = e.lei
        GROUP BY e.entity_key, e.lei, g.legal_name""")
    ne = c2.execute("SELECT count(*) FROM edges").fetchone()[0]
    nent = c2.execute("SELECT count(DISTINCT entity_key) FROM edges").fetchone()[0]
    c2.execute(f"COPY edges TO 's3://{b}/pubquery/served_p/gleif_splink_edges/data.parquet' (FORMAT PARQUET)")
    samp = c2.execute("""SELECT entity_key, lei_name, round(match_probability,4) p
        FROM edges ORDER BY match_probability DESC LIMIT 10""").fetchall()
    out = {"ours": len(ours), "gleif_us": len(gl_df), "edges": ne, "entities_with_lei": nent,
           "predict_threshold": predict_threshold, "sample": samp}
    print(f"GLEIF_SPLINK {out}", flush=True)
    return out


def _r2(con, b):
    import os
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"SET s3_endpoint='{os.environ['R2_ENDPOINT'].replace('https://','')}';")
    con.execute(f"SET s3_access_key_id='{os.environ['R2_ACCESS_KEY_ID']}';")
    con.execute(f"SET s3_secret_access_key='{os.environ['R2_SECRET_ACCESS_KEY']}';")
    con.execute("SET s3_url_style='path'; SET s3_use_ssl=true;")


@app.function(image=img, secrets=[R2], timeout=900, cpu=4.0, memory=16384)
def sample_test(n: int = 6):
    """Deterministic positive test cases: fuzzy-LEI edges resolved to a canonical_entity_id
    (pruned via the entity's source dataset from candidates) for a live probable_lei check."""
    import duckdb, os
    con = duckdb.connect(); con.execute("SET memory_limit='12GB'; SET temp_directory='/tmp';")
    _r2(con, os.environ.get("R2_BUCKET", "YOUR-R2-BUCKET"))
    b = os.environ.get("R2_BUCKET", "YOUR-R2-BUCKET")
    E = f"s3://{b}/pubquery/served_p/gleif_splink_edges/data.parquet"
    C = f"s3://{b}/pubquery/staging/splink/candidates.parquet"
    cand = con.execute(f"""SELECT e.entity_key, e.lei_name, e.match_probability, c.sources
        FROM read_parquet('{E}') e JOIN read_parquet('{C}') c ON c.unique_id = e.entity_key
        ORDER BY e.match_probability DESC LIMIT 400""").fetchall()
    out = []; seen = set()
    for ek, lname, p, srcs in cand:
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
                        "prob": round(p, 4), "dataset": ds})
            seen.add(ds)
        if len(out) >= n:
            break
    print(f"SAMPLE_TEST {out}", flush=True)
    return out


@app.local_entrypoint()
def run_sample():
    import json
    print("SAMPLE:", json.dumps(sample_test.remote(), default=str))


@app.local_entrypoint()
def run():
    import json
    print("GLEIF_SPLINK:", json.dumps(link.remote(), default=str))
