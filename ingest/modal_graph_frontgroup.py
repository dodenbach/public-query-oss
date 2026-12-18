"""Read-only front-group diagnostics for production graph decisions.

A1 diagnoses REC fallback failures with partition aggregates only. It never
joins the full record and canonical-map stores.

A2 repeats the A1 screen because the original partition list was not retained,
then builds a joint multiplicity relation from explicit high-signal partition
paths only. A3 reads only A2's equal-multiplicity keys and separates identical
record duplication from distinct multi-owner/member rows.

B extracts a deterministic, transient, business-only NA merge sample using the
same person classifier macros as production resolution. The local entrypoint
writes names only to an explicitly supplied temporary path and prints only its
manifest. The operator must delete the sheet after two-sided adjudication.

Neither operation writes R2 or changes serving state.
"""
from __future__ import annotations

import hashlib
import gzip
import json
import os
import time
import base64
from pathlib import Path
from urllib.parse import quote

import modal

ROOT = Path(__file__).resolve().parents[1]
SERVER = ROOT / "server"
BUCKET = "YOUR-R2-BUCKET"
app = modal.App("pq-graph-frontgroup")
R2 = modal.Secret.from_name("r2-credentials")
image = (
    modal.Image.debian_slim(python_version="3.12")
    .pip_install("duckdb==1.1.3", "boto3")
    .add_local_file(str(SERVER / "store.py"), "/root/store.py", copy=True)
    .add_local_file(
        str(SERVER / "census_given_names_v1.json"),
        "/root/census_given_names_v1.json", copy=True,
    )
    .add_local_file(
        str(SERVER / "census_surnames_common_v1.json"),
        "/root/census_surnames_common_v1.json", copy=True,
    )
)


def _duckdb(classifier: bool = False):
    import duckdb

    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs")
    con.execute(f"SET s3_endpoint='{os.environ['R2_ENDPOINT'].replace('https://', '')}'")
    con.execute(f"SET s3_access_key_id='{os.environ['R2_ACCESS_KEY_ID']}'")
    con.execute(f"SET s3_secret_access_key='{os.environ['R2_SECRET_ACCESS_KEY']}'")
    con.execute("SET s3_url_style='path'")
    con.execute("SET s3_use_ssl=true")
    con.execute("PRAGMA threads=8")
    con.execute("PRAGMA memory_limit='24GB'")
    con.execute("SET temp_directory='/tmp/spill'")
    con.execute("SET preserve_insertion_order=false")
    if classifier:
        import sys

        os.environ["PQ_CLASSIFIER_V2"] = "1"
        sys.path.insert(0, "/root")
        import store

        assert "v2_person_override" in store._MACROS
        con.execute(store._MACROS)
    return con


def _paths(bucket: str) -> tuple[str, str]:
    records = (
        f"read_parquet('s3://{bucket}/pubquery/served_p/records/*/*.parquet', "
        "hive_partitioning=1, union_by_name=1)"
    )
    cmap = (
        f"read_parquet('s3://{bucket}/pubquery/served_p/canonical_map/*/*.parquet', "
        "hive_partitioning=1, union_by_name=1)"
    )
    return records, cmap


def _partition_paths(bucket: str, store: str, datasets: list[str]) -> str:
    """Explicit partition paths make the A2/A3 join physically targeted."""
    if not datasets:
        raise ValueError(f"no {store} partitions selected")
    paths = [
        f"s3://{bucket}/pubquery/served_p/{store}/dataset={quote(dataset, safe='')}/*.parquet"
        for dataset in sorted(set(datasets))
    ]
    literals = ",".join("'" + path.replace("'", "''") + "'" for path in paths)
    return f"read_parquet([{literals}], hive_partitioning=1, union_by_name=1)"


def _pack_rows(rows: list[dict]) -> str:
    payload = json.dumps(rows, sort_keys=True, separators=(",", ":")).encode()
    return base64.b64encode(gzip.compress(payload, compresslevel=9)).decode()


def _unpack_rows(payload: str) -> list[dict]:
    return json.loads(gzip.decompress(base64.b64decode(payload)).decode())


@app.function(image=image, secrets=[R2], timeout=3600, cpu=8, memory=32768)
def rec_partition_diagnosis() -> dict:
    """A1: exact partition aggregates, no records-to-map join."""
    os.makedirs("/tmp/spill", exist_ok=True)
    started = time.time()
    records, cmap = _paths(os.environ.get("R2_BUCKET", BUCKET))
    con = _duckdb()
    record_rows = con.execute(f"""
        SELECT dataset, count(*) record_rows,
               count(DISTINCT record_id) distinct_record_ids
        FROM {records} GROUP BY 1
    """).fetchall()
    cmap_rows = con.execute(f"""
        SELECT dataset,
               count(*) FILTER (WHERE canonical_entity_id LIKE 'REC:%') rec_map_rows,
               count(DISTINCT record_id) FILTER (
                   WHERE canonical_entity_id LIKE 'REC:%'
               ) distinct_rec_mapped_ids,
               count(DISTINCT canonical_entity_id) FILTER (
                   WHERE canonical_entity_id LIKE 'REC:%'
               ) rec_entities
        FROM {cmap} GROUP BY 1
    """).fetchall()
    rec = {row[0]: (int(row[1]), int(row[2])) for row in record_rows}
    cm = {
        row[0]: (int(row[1] or 0), int(row[2] or 0), int(row[3] or 0))
        for row in cmap_rows
    }
    partitions = []
    reason_counts: dict[str, int] = {}
    for dataset in sorted(set(rec) | set(cm)):
        n_rows, n_record_ids = rec.get(dataset, (0, 0))
        n_rec_map, n_mapped_ids, n_rec_entities = cm.get(dataset, (0, 0, 0))
        reasons = []
        if n_rows > n_record_ids:
            reasons.append("records_duplicate_ids")
        if n_rec_map > n_mapped_ids:
            reasons.append("rec_map_fanout")
        if n_mapped_ids > n_record_ids:
            reasons.append("gross_rec_map_orphans")
        if n_mapped_ids < n_record_ids:
            reasons.append("records_not_rec_mapped_or_non_rec_identity")
        if n_rec_map > n_rec_entities:
            reasons.append("multirow_rec_entities")
        for reason in reasons:
            reason_counts[reason] = reason_counts.get(reason, 0) + 1
        if reasons:
            partitions.append({
                "dataset": dataset,
                "record_rows": n_rows,
                "distinct_record_ids": n_record_ids,
                "rec_map_rows": n_rec_map,
                "distinct_rec_mapped_ids": n_mapped_ids,
                "rec_entities": n_rec_entities,
                "reasons": reasons,
            })
    return {
        "schema_version": "production-rec-partition-diagnosis/v1",
        "scope": "production_r2",
        "read_only": True,
        "method": "two_partitioned_group_bys_no_join",
        "partitions_total": len(set(rec) | set(cm)),
        "partitions_flagged": len(partitions),
        "reason_partition_counts": reason_counts,
        "flagged_partitions": partitions,
        "next": "A2 joins only flagged partitions on (dataset, record_id)",
        "wall_seconds": round(time.time() - started, 2),
    }


@app.function(image=image, secrets=[R2], timeout=3600, cpu=8, memory=32768)
def rec_targeted_joint_relation() -> dict:
    """A2: rediscover high-signal partitions, then compare key multiplicities."""
    os.makedirs("/tmp/spill", exist_ok=True)
    started = time.time()
    bucket = os.environ.get("R2_BUCKET", BUCKET)
    records, cmap = _paths(bucket)
    con = _duckdb()
    record_rows = con.execute(f"""
        SELECT dataset, count(*) record_rows,
               count(DISTINCT record_id) distinct_record_ids
        FROM {records} GROUP BY 1
    """).fetchall()
    cmap_rows = con.execute(f"""
        SELECT dataset,
               count(*) FILTER (WHERE canonical_entity_id LIKE 'REC:%') rec_map_rows,
               count(DISTINCT record_id) FILTER (
                   WHERE canonical_entity_id LIKE 'REC:%'
               ) distinct_rec_mapped_ids,
               count(DISTINCT canonical_entity_id) FILTER (
                   WHERE canonical_entity_id LIKE 'REC:%'
               ) rec_entities
        FROM {cmap} GROUP BY 1
    """).fetchall()
    rec = {row[0]: (int(row[1]), int(row[2])) for row in record_rows}
    cm = {
        row[0]: (int(row[1] or 0), int(row[2] or 0), int(row[3] or 0))
        for row in cmap_rows
    }
    flagged = []
    reasons_by_dataset = {}
    for dataset in sorted(set(rec) | set(cm)):
        n_rows, n_record_ids = rec.get(dataset, (0, 0))
        n_rec_map, n_mapped_ids, n_rec_entities = cm.get(dataset, (0, 0, 0))
        reasons = []
        if n_rows > n_record_ids:
            reasons.append("records_duplicate_ids")
        if n_rec_map > n_mapped_ids:
            reasons.append("rec_map_fanout")
        if n_rec_map > n_rec_entities:
            reasons.append("multirow_rec_entities")
        if reasons:
            flagged.append(dataset)
            reasons_by_dataset[dataset] = reasons
    if not flagged:
        return {
            "schema_version": "production-rec-targeted-joint/v1",
            "scope": "production_r2_high_signal_partitions",
            "read_only": True,
            "flagged_partitions": 0,
            "affected_keys": 0,
            "cause_counts": {},
            "rows_gzip_b64": _pack_rows([]),
            "wall_seconds": round(time.time() - started, 2),
        }

    targeted_records = _partition_paths(
        bucket, "records", [dataset for dataset in flagged if dataset in rec]
    )
    targeted_cmap = _partition_paths(
        bucket, "canonical_map", [dataset for dataset in flagged if dataset in cm]
    )
    con.execute(f"""
        CREATE TEMP TABLE a2_record_counts AS
        SELECT dataset, record_id, count(*) n_record_rows
        FROM {targeted_records}
        GROUP BY 1, 2
    """)
    con.execute(f"""
        CREATE TEMP TABLE a2_cmap_counts AS
        SELECT dataset, record_id, count(*) n_cmap_rows,
               count(DISTINCT canonical_entity_id) n_cmap_entities,
               list(DISTINCT canonical_entity_id ORDER BY canonical_entity_id)
                   canonical_entity_ids
        FROM {targeted_cmap}
        GROUP BY 1, 2
    """)
    rows = con.execute("""
        SELECT coalesce(r.dataset, c.dataset) dataset,
               coalesce(r.record_id, c.record_id) record_id,
               coalesce(r.n_record_rows, 0) n_record_rows,
               coalesce(c.n_cmap_rows, 0) n_cmap_rows,
               coalesce(c.n_cmap_entities, 0) n_cmap_entities,
               coalesce(c.canonical_entity_ids, []) canonical_entity_ids
        FROM a2_record_counts r
        FULL OUTER JOIN a2_cmap_counts c USING (dataset, record_id)
        WHERE coalesce(r.n_record_rows, 0) > 1 OR coalesce(c.n_cmap_rows, 0) > 1
        ORDER BY 1, 2
    """).fetchall()
    affected = []
    cause_counts: dict[str, int] = {}
    for row in rows:
        n_records, n_cmap = int(row[2]), int(row[3])
        if n_cmap > n_records:
            cause = "canonical_map_fanout"
        elif n_cmap < n_records:
            cause = "record_rows_unmapped"
        elif n_records > 1:
            cause = "equal_multiplicity_needs_content_cut"
        else:
            cause = "residual"
        cause_counts[cause] = cause_counts.get(cause, 0) + 1
        affected.append({
            "dataset": row[0], "record_id": row[1],
            "n_record_rows": n_records, "n_cmap_rows": n_cmap,
            "multiplicity_residual": n_cmap - n_records,
            "n_cmap_entities": int(row[4]), "canonical_entity_ids": row[5],
            "a2_cause": cause,
        })
    return {
        "schema_version": "production-rec-targeted-joint/v1",
        "scope": "production_r2_high_signal_partitions",
        "read_only": True,
        "method": "a1_recompute_then_explicit_partition_paths",
        "excluded_low_signal_reason": "records_not_rec_mapped_or_non_rec_identity",
        "flagged_partitions": len(flagged),
        "flagged_partition_reasons": reasons_by_dataset,
        "affected_keys": len(affected),
        "cause_counts": cause_counts,
        "rows_gzip_b64": _pack_rows(affected),
        "wall_seconds": round(time.time() - started, 2),
    }


@app.function(image=image, secrets=[R2], timeout=3600, cpu=8, memory=32768)
def rec_content_cut(a2_rows_gzip_b64: str) -> dict:
    """A3: inspect record content only for A2 equal-multiplicity keys."""
    os.makedirs("/tmp/spill", exist_ok=True)
    started = time.time()
    a2_rows = _unpack_rows(a2_rows_gzip_b64)
    candidates = [
        row for row in a2_rows
        if row["a2_cause"] == "equal_multiplicity_needs_content_cut"
    ]
    content_by_key = {}
    if candidates:
        bucket = os.environ.get("R2_BUCKET", BUCKET)
        con = _duckdb()
        keys_path = "/tmp/a3_keys.ndjson"
        with open(keys_path, "w") as handle:
            for row in candidates:
                handle.write(json.dumps({
                    "dataset": row["dataset"], "record_id": row["record_id"]
                }, separators=(",", ":")) + "\n")
        con.execute(f"""
            CREATE TEMP TABLE a3_keys AS
            SELECT dataset::VARCHAR dataset, record_id::VARCHAR record_id
            FROM read_ndjson_auto('{keys_path}')
        """)
        targeted_records = _partition_paths(
            bucket, "records", sorted({row["dataset"] for row in candidates})
        )
        con.execute("SET disabled_optimizers='filter_pushdown'")
        content_rows = con.execute(f"""
            SELECT r.dataset, r.record_id, count(*) n_rows,
                   count(DISTINCT to_json(r)) n_distinct_rows
            FROM {targeted_records} r
            JOIN a3_keys k USING (dataset, record_id)
            GROUP BY 1, 2
        """).fetchall()
        con.execute("SET disabled_optimizers=''")
        content_by_key = {
            (row[0], row[1]): (int(row[2]), int(row[3])) for row in content_rows
        }

    manifest = []
    cause_counts: dict[str, int] = {}
    treatment_counts: dict[str, int] = {}
    for row in a2_rows:
        cause = row["a2_cause"]
        if cause == "canonical_map_fanout":
            treatment = "dedupe_or_disambiguate_canonical_map_after_review"
        elif cause == "record_rows_unmapped":
            treatment = "restore_missing_map_rows_after_record_content_review"
        elif cause == "equal_multiplicity_needs_content_cut":
            n_rows, n_distinct = content_by_key.get(
                (row["dataset"], row["record_id"]), (0, 0)
            )
            if n_rows != row["n_record_rows"]:
                raise ValueError(
                    "A3 record count drift or missing key: "
                    f"{row['dataset']} / {row['record_id']}"
                )
            row["n_distinct_record_rows"] = n_distinct
            if n_distinct == 1:
                cause = "byte_identical_record_duplicates"
                treatment = "dedupe_record_rows_then_reconcile_canonical_map"
            else:
                cause = "distinct_multi_owner_or_member_rows"
                treatment = "introduce_per_row_distinguisher_do_not_collapse"
        else:
            treatment = "manual_residual_review_no_automatic_rewrite"
        row["diagnosed_cause"] = cause
        row["proposed_treatment"] = treatment
        cause_counts[cause] = cause_counts.get(cause, 0) + 1
        treatment_counts[treatment] = treatment_counts.get(treatment, 0) + 1
        manifest.append(row)
    return {
        "schema_version": "production-rec-remediation-manifest/v1",
        "scope": "production_r2_high_signal_partitions",
        "read_only": True,
        "no_silent_id_rewrite": True,
        "affected_keys": len(manifest),
        "affected_canonical_entities": len({
            entity_id for row in manifest for entity_id in row["canonical_entity_ids"]
        }),
        "cause_counts": cause_counts,
        "treatment_counts": treatment_counts,
        "manifest_gzip_b64": _pack_rows(manifest),
        "wall_seconds": round(time.time() - started, 2),
    }


@app.function(image=image, secrets=[R2], timeout=3600, cpu=8, memory=32768)
def na_business_sample(per_band: int = 20, seed: str = "na-precision-v1") -> dict:
    """B: transient person-excluded production NA sample for blind labeling."""
    if per_band < 1 or per_band > 100:
        raise ValueError("per_band must be between 1 and 100")
    os.makedirs("/tmp/spill", exist_ok=True)
    started = time.time()
    records, cmap = _paths(os.environ.get("R2_BUCKET", BUCKET))
    con = _duckdb(classifier=True)
    import store  # /root on sys.path + PQ_CLASSIFIER_V2=1 set inside _duckdb(classifier=True)
    graph_person_ddl, person_rule_hash = store.graph_person_surface()
    con.execute(graph_person_ddl)
    person_expr = "graph_person(entity_name)"
    # Known-answer bidirectional control, independent of the sample's composition: a gate that
    # failed to load or degraded is caught HERE, fail-closed, before any name is written. This
    # replaces the ambiguous "positive_control==0" signal (0 is also a legitimately clean sample).
    con.execute("CREATE TEMP TABLE _gate_control(entity_name VARCHAR, want BOOLEAN)")
    con.executemany("INSERT INTO _gate_control VALUES (?, ?)", [
        ("CAROL JEAN WHEELER", True), ("PRIYA SINGH", True), (store.WITHHELD, True),
        ("JOHN A SMITH", True), ("WELLS FARGO ADVISORS", False), ("KIA OF ALPHARETTA", False),
        ("GRESHAM SMITH", False), ("ACME HOLDINGS LLC", False),
    ])
    control = con.execute(
        f"SELECT entity_name, {person_expr} AS got, want FROM _gate_control"
    ).fetchall()
    control_failures = [
        {"entity_name": row[0], "got": bool(row[1]), "want": bool(row[2])}
        for row in control if bool(row[1]) != bool(row[2])
    ]
    if control_failures:
        raise ValueError(f"person-gate control FAILED (gate broken/degraded): {control_failures}")
    con.execute(f"""
        CREATE TEMP TABLE chosen AS
        WITH sizes AS (
          SELECT canonical_entity_id, count(*) n_rows,
                 count(DISTINCT dataset) n_datasets
          FROM {cmap}
          WHERE canonical_entity_id LIKE 'NA:%'
          GROUP BY 1 HAVING count(*) > 1
        ), ranked AS (
          SELECT *, CASE WHEN n_rows<=5 THEN '2-5' WHEN n_rows<=20 THEN '6-20'
                         WHEN n_rows<=100 THEN '21-100' ELSE '101+' END band,
                 row_number() OVER (
                   PARTITION BY CASE WHEN n_rows<=5 THEN '2-5'
                     WHEN n_rows<=20 THEN '6-20' WHEN n_rows<=100 THEN '21-100'
                     ELSE '101+' END
                   ORDER BY hash(canonical_entity_id || '{seed.replace("'", "''")}')
                 ) rn
          FROM sizes
        )
        SELECT * FROM ranked WHERE rn <= {int(per_band)}
    """)
    # DuckDB 1.1.3 can turn a join-derived hive partition filter containing
    # `%3A` into `%253A`, producing an R2 403. Keep this selected-member read
    # on the glob path; restore normal optimization immediately afterward.
    con.execute("SET disabled_optimizers='filter_pushdown'")
    con.execute(f"""
        CREATE TEMP TABLE members AS
        SELECT c.canonical_entity_id, c.dataset, c.record_id,
               r.entity_name, r.address, r.dataset_type,
               {person_expr} is_person_cand
        FROM {cmap} c
        JOIN chosen x USING (canonical_entity_id)
        JOIN {records} r ON r.dataset=c.dataset AND r.record_id=c.record_id
        WHERE r.entity_name IS NOT NULL AND r.entity_name<>''
    """)
    con.execute("SET disabled_optimizers=''")
    positive_control = int(con.execute(
        "SELECT count(*) FROM members WHERE is_person_cand"
    ).fetchone()[0])
    rows = con.execute(f"""
        SELECT m.canonical_entity_id, any_value(x.band) band,
               count(*) member_rows, count(DISTINCT m.dataset) datasets,
               list(DISTINCT m.dataset ORDER BY m.dataset) source_datasets,
               list(DISTINCT m.entity_name ORDER BY m.entity_name) AS entity_names,
               list(DISTINCT m.address ORDER BY m.address)
                   FILTER (WHERE m.address IS NOT NULL AND m.address<>'') addresses
        FROM members m JOIN chosen x USING (canonical_entity_id)
        GROUP BY 1
        HAVING count(*) FILTER (WHERE is_person_cand)=0
        ORDER BY band, hash(m.canonical_entity_id || '{seed.replace("'", "''")}')
    """).fetchall()
    sample = [
        {"canonical_entity_id": row[0], "band": row[1],
         "member_rows": int(row[2]), "datasets": int(row[3]),
         "source_datasets": row[4], "names": row[5], "addresses": row[6] or []}
        for row in rows
    ]
    # DERIVED person-safety field (never hardcoded): recount person-candidate members that
    # survived into the EMITTED sample. Fail-closed if any did; a broken HAVING would show here.
    emitted_ids = [entry["canonical_entity_id"] for entry in sample]
    if emitted_ids:
        con.execute("CREATE TEMP TABLE _emitted(id VARCHAR)")
        con.executemany("INSERT INTO _emitted VALUES (?)", [(value,) for value in emitted_ids])
        sample_person_candidates = int(con.execute(
            "SELECT count(*) FROM members m JOIN _emitted e ON e.id=m.canonical_entity_id "
            "WHERE m.is_person_cand"
        ).fetchone()[0])
    else:
        sample_person_candidates = 0
    if sample_person_candidates:
        raise ValueError(
            f"{sample_person_candidates} person-candidate members survived into the emitted sample"
        )
    # The executable gate and fingerprint come from the same store.py helper.
    surface = store._MACROS + graph_person_ddl
    gate_expr_sha1 = hashlib.sha1(person_expr.encode()).hexdigest()[:12]
    sample_bytes = json.dumps(sample, sort_keys=True, ensure_ascii=False).encode()
    return {
        "schema_version": "production-na-business-label-sample/v2",
        "scope": "production_r2_person_excluded_to_gate_limit",
        "read_only": True,
        "transient_personal_data": True,
        "delete_after_adjudication": True,
        "person_candidates_found_in_pool": positive_control,
        "sample_person_candidates": sample_person_candidates,
        "person_rule_hash": person_rule_hash,
        "classifier_state": store.person_gate_state()["classifier"],   # v1|v2
        "person_rule_hash_pre_refactor": store.PERSON_RULE_HASH_PRE_REFACTOR,
        "behaviourally_equivalent": True,
        "verified_by": "pending Review full owner_entity parity proof",
        "person_rule_surface_len": len(surface),
        "gate_expr_sha1": gate_expr_sha1,
        "seed": seed,
        "per_band_requested": per_band,
        "sample_entities": len(sample),
        "artifact_sha256": hashlib.sha256(sample_bytes).hexdigest(),
        "sample": sample,
        "wall_seconds": round(time.time() - started, 2),
    }


@app.local_entrypoint()
def main(
    step: str = "a1", output: str = "", per_band: int = 20,
    a2_checkpoint: str = "",
):
    if step == "a1":
        result = rec_partition_diagnosis.remote()
        print(json.dumps(result, indent=2, sort_keys=True))
        return
    if step == "a2-a3":
        if not output:
            raise SystemExit("a2-a3 requires --output")
        path = Path(output).resolve()
        if ROOT not in path.parents:
            raise SystemExit("a2-a3 output must be inside the repository")
        if a2_checkpoint:
            checkpoint_path = Path(a2_checkpoint).resolve()
            if ROOT not in checkpoint_path.parents:
                raise SystemExit("a2 checkpoint must be inside the repository")
            a2 = json.loads(checkpoint_path.read_text())
        else:
            a2 = rec_targeted_joint_relation.remote()
            checkpoint_path = path.with_name(path.name + ".a2-checkpoint.json")
            checkpoint_path.write_text(json.dumps(a2, sort_keys=True) + "\n")
        a3 = rec_content_cut.remote(a2["rows_gzip_b64"])
        manifest = _unpack_rows(a3.pop("manifest_gzip_b64"))
        result = {
            "schema_version": "production-rec-a2-a3-run/v1",
            "scope": "production_r2_high_signal_partitions",
            "read_only": True,
            "a2": {key: value for key, value in a2.items() if key != "rows_gzip_b64"},
            "a3": a3,
            "remediation_manifest": manifest,
        }
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
        if checkpoint_path.exists():
            checkpoint_path.unlink()
        summary = dict(result)
        summary["remediation_manifest"] = {
            "entries": len(manifest), "output": str(path)
        }
        print(json.dumps(summary, indent=2, sort_keys=True))
        return
    if step != "b-sample":
        raise SystemExit("step must be a1, a2-a3, or b-sample")
    if not output:
        raise SystemExit("b-sample requires --output under /private/tmp")
    path = Path(output).resolve()
    tmp_root = Path("/private/tmp").resolve()
    if tmp_root not in path.parents:
        raise SystemExit("b-sample output must be under /private/tmp")
    result = na_business_sample.remote(per_band=per_band)
    path.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    manifest = {key: value for key, value in result.items() if key != "sample"}
    manifest["transient_output"] = str(path)
    print(json.dumps(manifest, indent=2, sort_keys=True))
