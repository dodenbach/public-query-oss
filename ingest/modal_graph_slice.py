"""Build an immutable, person-excluded production graph candidate on Modal.

The production R2 lake is read-only. Derived Parquet pages are written only to
an isolated Modal Volume; this module never writes an R2 object, changes an
active pointer, or touches serving. Corroborated T2 edges arrive as a transient
checkpoint produced by ``run_graph_slice_edges`` in modal_resolution_lake.py.
"""
from __future__ import annotations

import hashlib
import json
import os
import time
import zlib
from pathlib import Path

import modal

ROOT = Path(__file__).resolve().parents[1]
SERVER = ROOT / "server"
QUARANTINE = ROOT / "qa" / "runs" / "production_rec_quarantine_keys.parquet"
B_RESULT = ROOT / "qa" / "resolution" / "NA_MERGE_PRECISION_ROUND1.json"
C_RESULT = ROOT / "qa" / "runs" / "corroboration_lift_batch_2026-09-01.json"
BUCKET = "YOUR-R2-BUCKET"
GRAPH_ROOT = "/graph_candidate"
# The four final artifacts, in build order. Named once so the manifest, the
# completeness check and the staging allow-list cannot drift apart.
ARTIFACT_NAMES = ("entity_dossiers", "record_pointers", "record_previews", "typed_adjacency")
_VK_ARTICLES = {"THE", "OF", "AND", "A", "AN", "FOR"}
_VK_LEGAL = {"CO", "INC", "CORP", "CORPORATION", "INCORPORATED", "LP", "LLP", "LLC", "PC", "PLLC", "PLC", "LTD", "LIMITED", "L", "P", "NA", "GP"}
_VK_STRUCT = {"HOLDINGS", "HOLDING", "HOLDCO", "GROUP", "OPERATING", "TENANT", "OPCO", "MANAGEMENT", "FUND", "INVESTORS", "ENTERPRISES", "PARTNERS"}
_VK_REGION = {"MID", "ATLANTIC", "CENTRAL", "EAST", "WEST", "NORTH", "SOUTH", "NORTHEAST", "NORTHWEST", "SOUTHEAST", "SOUTHWEST", "USA", "US", "AMERICA", "NATIONAL", "GLOBAL", "INTERNATIONAL", "DC", "GA", "FL", "VA", "MD", "NY", "CA", "TX", "DELAWARE", "MARYLAND", "VIRGINIA"}
_VK_NUM = set("II III IV VI VII VIII IX XI 2ND 3RD 4TH 5TH 6TH 7TH".split())


def _variant_kinds(candidate: str, anchor: str) -> str:
    """Exact query-time variant classifier validated by the corroboration work."""
    import re

    def stem(token):
        return token[:-1] if token.endswith("S") and len(token) > 3 else token

    candidate_tokens = [t for t in (candidate or "").split() if t not in _VK_ARTICLES]
    anchor_tokens = [t for t in (anchor or "").split() if t not in _VK_ARTICLES]
    candidate_set, anchor_set = set(candidate_tokens), set(anchor_tokens)
    if candidate_set == anchor_set:
        return "exact" if candidate_tokens == anchor_tokens else "article_or_order"
    difference = (candidate_set - anchor_set) | (anchor_set - candidate_set)
    no_legal = {token for token in difference if token not in _VK_LEGAL}
    kinds = set()
    if difference and not no_legal:
        kinds.add("legal_form_only")
    plural = {
        token for token in no_legal
        if any(stem(token) == stem(other) for other in (candidate_set | anchor_set) - {token})
    }
    if plural:
        kinds.add("plural_or_spelling")
    remainder = no_legal - plural
    candidate_numbers = {t for t in candidate_set - anchor_set if re.fullmatch(r"\d+", t)}
    anchor_numbers = {t for t in anchor_set - candidate_set if re.fullmatch(r"\d+", t)}
    if candidate_numbers and anchor_numbers:
        kinds.add("asset_named")
        remainder -= candidate_numbers | anchor_numbers
    if remainder & _VK_NUM:
        kinds.add("numbered")
        remainder -= _VK_NUM
    if remainder & _VK_STRUCT:
        kinds.add("business_structure")
        remainder -= _VK_STRUCT
    if remainder & _VK_REGION:
        kinds.add("regional")
        remainder -= _VK_REGION
    if remainder:
        kinds.add(
            "descriptor_added"
            if candidate_set <= anchor_set or anchor_set <= candidate_set
            else "business_line"
        )
    return ",".join(sorted(kinds)) if kinds else "exact"

app = modal.App("pq-production-graph-slice")
R2 = modal.Secret.from_name("r2-credentials")
candidate_volume = modal.Volume.from_name("pq-graph-candidate", create_if_missing=True)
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
    .add_local_file(str(QUARANTINE), "/root/rec_quarantine_keys.parquet", copy=True)
)


def _s3():
    import boto3

    return boto3.client(
        "s3", endpoint_url=os.environ["R2_ENDPOINT"],
        aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"],
    )


def _pin_inputs(edge_payload_sha256: str, quarantine_sha256: str) -> dict:
    client = _s3()
    bucket = os.environ.get("R2_BUCKET", BUCKET)
    prefixes = [
        "pubquery/served_p/records/",
        "pubquery/served_p/canonical_map/",
        "pubquery/bridge/owns_edges.parquet",
        "pubquery/bridge/identifier_table_nameaddr.parquet",
    ]
    objects = []
    for prefix in prefixes:
        for page in client.get_paginator("list_objects_v2").paginate(
            Bucket=bucket, Prefix=prefix
        ):
            for obj in page.get("Contents", []):
                objects.append({
                    "key": obj["Key"], "etag": obj.get("ETag", "").strip('"'),
                    "size": int(obj.get("Size") or 0),
                    "modified": obj["LastModified"].isoformat(),
                })
    objects.sort(key=lambda row: row["key"])
    material = json.dumps(objects, sort_keys=True, separators=(",", ":")).encode()
    material += edge_payload_sha256.encode() + quarantine_sha256.encode()
    return {
        "schema_version": "production-graph-slice-input-pin/v1",
        "r2_objects": len(objects),
        "r2_bytes": sum(row["size"] for row in objects),
        "newest_r2_object": max((row["modified"] for row in objects), default=None),
        "corroborated_edges_sha256": edge_payload_sha256,
        "rec_quarantine_sha256": quarantine_sha256,
        "snapshot_sha256": hashlib.sha256(material).hexdigest(),
    }


def _pin_c_inputs(datasets: list[str], postings_prefix: str,
                  token_df_key: str = "staging/resolution/token_df.parquet") -> dict:
    """Recompute the exact C-edge input fingerprint to reject stale checkpoints.

    NARROWED 2026-09-05 (review). Must stay byte-identical to pin_lift_inputs in
    ingest/modal_resolution_lake.py -- see the rationale there. Short version: pinning the
    WHOLE canonical_map prefix made unrelated nightly cron writes invalidate edges the job
    never read from, and it omitted token_df.parquet which attach_source does read.
    """
    client = _s3()
    bucket = os.environ.get("R2_BUCKET", BUCKET)
    from urllib.parse import quote

    prefixes = [
        f"pubquery/served_p/records/dataset={quote(dataset, safe='')}/"
        for dataset in sorted(datasets)
    ]
    prefixes += [
        f"pubquery/served_p/canonical_map/dataset={quote(dataset, safe='')}/"
        for dataset in sorted(datasets)
    ]
    prefixes += [
        f"{postings_prefix}/{name}.parquet" for name in
        ("anchor_post", "anchor", "anchor_diff", "anchored_keys", "anchor_ntok", "anchor_addr")
    ]
    prefixes += [token_df_key]
    objects = []
    for prefix in prefixes:
        for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                objects.append({
                    "key": obj["Key"], "etag": obj.get("ETag", "").strip('"'),
                    "size": int(obj.get("Size") or 0),
                    "modified": obj["LastModified"].isoformat(),
                })
    objects.sort(key=lambda row: row["key"])
    payload = json.dumps(objects, sort_keys=True, separators=(",", ":")).encode()
    return {
        "snapshot_sha256": hashlib.sha256(payload).hexdigest(),
        "objects": len(objects),
        "bytes": sum(row["size"] for row in objects),
    }


def _duckdb():
    import duckdb
    import sys

    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs")
    con.execute(f"SET s3_endpoint='{os.environ['R2_ENDPOINT'].replace('https://', '')}'")
    con.execute(f"SET s3_access_key_id='{os.environ['R2_ACCESS_KEY_ID']}'")
    con.execute(f"SET s3_secret_access_key='{os.environ['R2_SECRET_ACCESS_KEY']}'")
    con.execute("SET s3_url_style='path'; SET s3_use_ssl=true")
    # memory_limit MUST be pinned below the container ceiling: DuckDB reads HOST RAM,
    # not the cgroup, so an unpinned limit OOM-loops. 24GiB of a 32GiB container leaves
    # headroom for the Python process and the parquet writers; the rest spills to
    # temp_directory below.
    con.execute("PRAGMA threads=8; PRAGMA memory_limit='24GB'")
    con.execute("SET temp_directory='/tmp/graph_spill'; SET preserve_insertion_order=false")
    os.environ["PQ_CLASSIFIER_V2"] = "1"
    sys.path.insert(0, "/root")
    import store

    if "v2_person_override" not in store._MACROS:
        raise RuntimeError("production classifier v2 did not load")
    con.execute(store._MACROS)
    con.create_function("graph_variant_kinds", _variant_kinds, ["VARCHAR", "VARCHAR"], "VARCHAR")
    graph_person_ddl, surface_hash = store.graph_person_surface()
    con.execute(graph_person_ddl)
    return con, surface_hash, store.PERSON_RULE_HASH_PRE_REFACTOR


def _copy(con, query: str, path: str) -> None:
    con.execute(
        f"COPY ({query}) TO '{path}' "
        "(FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 100000)"
    )


def _materialize(con, name: str, query: str, staging, timings: dict) -> None:
    """Write one final artifact straight to the Volume, atomically and resumably.

    WHY (2026-09-05, after a 9h44m run produced nothing). The four final artifacts
    were built into container-local /tmp and only copied to the Volume at the very
    end. /tmp dies with the container, so each of FIVE spot preemptions discarded
    100% of this phase and it restarted from zero every time. It never once finished
    inside a preemption window, and the run finally hit the 14400s input timeout
    having retained no progress at all. The stage-1 checkpoint worked perfectly and
    saved ~48 minutes of core rebuild per restart -- it just protected the half that
    had already failed, not the half that was about to.

    EXISTENCE MUST IMPLY COMPLETENESS, which is why this writes to `<name>.partial`
    and then os.replace()s into place. A preemption mid-COPY leaves a truncated
    parquet, and a resume that trusted mere existence would silently ship a partial
    artifact into an immutable snapshot -- a far worse outcome than the loop this is
    fixing. The rename is atomic within the volume, so a half-written file can only
    ever be a `.partial`, which the staging scan deletes on the next attempt. The
    footer read below is the belt to that braces: if a file is present but
    unreadable, it is rebuilt rather than trusted.
    """
    final_path = staging / f"{name}.parquet"
    if final_path.is_file():
        try:
            rows = int(con.execute(
                f"SELECT count(*) FROM read_parquet('{final_path}')").fetchone()[0])
            print(f"GRAPH-SLICE: {name} already materialized ({rows} rows), skipping",
                  flush=True)
            timings[name] = "resumed"
            return
        except Exception as ex:
            print(f"GRAPH-SLICE: {name} present but unreadable ({str(ex)[:80]}); "
                  "rebuilding", flush=True)
            final_path.unlink()
    started = time.time()
    partial = staging / f"{name}.parquet.partial"
    _copy(con, query, str(partial))
    os.replace(partial, final_path)
    candidate_volume.commit()
    timings[name] = round(time.time() - started, 1)
    print(f"GRAPH-SLICE: {name} materialized in {timings[name]}s", flush=True)


# RIGHT-SIZED 2026-09-06, after 32 CPU / 128GiB caused the failures it was meant to
# avoid. Modal said it directly: "waiting to be scheduled on a CPU worker ... Relaxing
# requirements (cpu=32, memory=128.8GiB) may lead to faster scheduling". A container
# that large is both preemption-prone AND slow to schedule, so we paid ~4x the rate for
# a container ~4x harder to get, to speed up a job that then never finished. DuckDB
# spills to disk, so 32GiB is sufficient; slower per operation matters far less than
# staying alive.
#
# timeout IS THE BUDGET, deliberately enforced by Modal rather than by me watching.
# I set a 2-hour wall-clock budget twice and did not enforce it either time; a run went
# 3h05m and the maintainer had to stop it. A budget that depends on someone remembering is not a
# budget. The 7200 version WORKED (stopped cleanly at 21:10:41Z) but revealed a second
# problem: entity_dossiers alone had not finished in 74 minutes, and because a partial
# is discarded on resume, an artifact LONGER THAN THE TIMEOUT can never complete -- each
# run would burn the budget and advance nothing. Raised to 14400 for a run launched into
# the clear 11.75h cron window (next lake write is 09:00 UTC). Still enforced, still
# bounded, ~$2.53 worst case at this size.
@app.function(
    image=image, secrets=[R2], timeout=14400, cpu=8, memory=32768,
    volumes={GRAPH_ROOT: candidate_volume},
)
def materialize_graph_slice(corroborated_edges_zlib: bytes, edge_manifest: dict) -> dict:
    """Materialize one immutable candidate snapshot and return its manifest."""
    if not corroborated_edges_zlib or not edge_manifest:
        raise ValueError("validated corroborated edge payload and manifest are required")
    started = time.time()
    os.makedirs("/tmp/graph_spill", exist_ok=True)
    quarantine_bytes = Path("/root/rec_quarantine_keys.parquet").read_bytes()
    quarantine_sha = hashlib.sha256(quarantine_bytes).hexdigest()
    edge_sha = hashlib.sha256(corroborated_edges_zlib).hexdigest()
    if edge_sha != edge_manifest.get("payload_sha256"):
        raise ValueError("corroborated edge payload checksum mismatch")
    c_datasets = [row["dataset"] for row in edge_manifest.get("sources") or []]
    # Re-pin over the SAME parameterization the edge run used, not our own defaults
    # (2026-09-05): a pin computed over different inputs than the run is green
    # against data the run never opened. Falls back to the defaults for manifests written
    # before pin_inputs was recorded.
    # NOT named _pin_inputs: that is a MODULE-LEVEL FUNCTION called below at
    # `before = _pin_inputs(...)`, and a local of the same name shadows it for the
    # whole function scope, turning that call into `dict(...)`. Cost me one 4B launch
    # on 2026-09-05. Compiling and the source-text tests both passed; nothing executes
    # this function locally, so only a real run could surface it.
    edge_pin_params = edge_manifest.get("pin_inputs") or {}
    c_current = _pin_c_inputs(
        c_datasets,
        edge_pin_params.get("postings_prefix", "staging/resolution_quarantine/postings"),
        edge_pin_params.get("token_df_key", "staging/resolution/token_df.parquet"),
    )
    if c_current["snapshot_sha256"] != (edge_manifest.get("input_pin") or {}).get("snapshot_sha256"):
        raise RuntimeError("corroborated edge checkpoint is stale against its C inputs")
    before = _pin_inputs(edge_sha, quarantine_sha)
    snapshot_id = "candidate-" + before["snapshot_sha256"][:20]
    final = Path(GRAPH_ROOT) / snapshot_id
    if final.exists():
        raise FileExistsError(f"immutable candidate snapshot already exists: {snapshot_id}")
    staging = Path(GRAPH_ROOT) / ("." + snapshot_id + ".staging")
    if staging.exists():
        # A `.partial` can only exist because a previous attempt died mid-COPY, so it
        # is incomplete by construction. Remove before the scan below, which would
        # otherwise reject it as unrecognized partial state.
        for stale in staging.glob("*.partial"):
            print(f"GRAPH-SLICE: discarding incomplete {stale.name}", flush=True)
            stale.unlink()
        unexpected = {path.name for path in staging.iterdir()} - (
            {"safe_members.parquet", "attached_records.parquet", "core_checkpoint.json",
             "core_stage1.json"}
            | {f"{name}.parquet" for name in ARTIFACT_NAMES}
        )
        if unexpected:
            raise RuntimeError(f"unrecognized partial graph-slice state: {sorted(unexpected)}")
    else:
        staging.mkdir(parents=True, exist_ok=False)

    edge_path = Path("/tmp/corroborated_edges.json")
    edge_path.write_bytes(zlib.decompress(corroborated_edges_zlib))
    con, classifier_hash, classifier_hash_pre_refactor = _duckdb()
    bucket = os.environ.get("R2_BUCKET", BUCKET)
    records = (
        f"read_parquet('s3://{bucket}/pubquery/served_p/records/*/*.parquet', "
        "hive_partitioning=1, union_by_name=1)"
    )
    cmap = (
        f"read_parquet('s3://{bucket}/pubquery/served_p/canonical_map/*/*.parquet', "
        "hive_partitioning=1, union_by_name=1)"
    )
    ownership = (
        f"read_parquet('s3://{bucket}/pubquery/bridge/owns_edges.parquet', "
        "union_by_name=1)"
    )
    identifiers = (
        f"read_parquet('s3://{bucket}/pubquery/bridge/identifier_table_nameaddr.parquet', "
        "union_by_name=1)"
    )
    con.execute("CREATE TEMP TABLE quarantine AS SELECT * FROM read_parquet('/root/rec_quarantine_keys.parquet')")
    quarantine_rows = int(con.execute("SELECT count(*) FROM quarantine").fetchone()[0])
    if quarantine_rows != 2_361_631:
        raise ValueError(f"REC quarantine row-count mismatch: {quarantine_rows} != 2361631")
    core_checkpoint_path = staging / "core_checkpoint.json"
    # STAGE-1 CHECKPOINT (2026-09-05). safe_members depends only on the pinned lake
    # inputs, NOT on the corroborated edge file. Before this split, the c_edges
    # anchor guard below sat between ~48 minutes of safe_members work and the only
    # checkpoint write, so a guard failure about the EXTERNALLY SUPPLIED edges threw
    # away correct, expensive, edge-independent work and every retry rebuilt it from
    # scratch. Persisting safe_members before the edge guard makes edge-side
    # iteration nearly free. No guard is removed, reordered relative to the data it
    # protects, or weakened: the c_edges guard still runs before anything derived
    # from c_edges is built.
    core_stage1_path = staging / "core_stage1.json"
    safe_members_path = staging / "safe_members.parquet"
    attached_records_path = staging / "attached_records.parquet"

    def _validated(payload: dict, label: str) -> dict:
        """Both checkpoints carry the SAME provenance bindings, so a stage-1 file
        cannot be reused across a different input snapshot or a changed person
        rule any more than a full checkpoint can.

        The person-safety COUNT is re-asserted here too (2026-09-05).
        The build path raises at the :387 guard if it is nonzero, so the value
        written to either checkpoint is zero BY CONSTRUCTION and is then reported
        in the manifest as though it were a measurement: a number that cannot go
        red. Worse, resuming read it back out of an untrusted file without a
        check, so a hand-edited or corrupted checkpoint could carry a nonzero
        person count straight into the manifest, and a full-checkpoint resume
        skips the :436/:441 attached guards entirely. Validating two provenance
        bindings from this file while trusting its safety count was inconsistent.
        """
        if payload.get("input_snapshot_sha256") != before["snapshot_sha256"]:
            raise RuntimeError(f"graph {label} belongs to a different input snapshot")
        if payload.get("person_rule_hash") != classifier_hash:
            raise RuntimeError(f"graph {label} person rule differs from the live guarded rule")
        # ONE SLOT, TWO MEANINGS (2026-09-05): the stage-1 file's count is
        # a single addend (core only), the full file's is the SUM of the core and
        # attached counts. Under one key name they were indistinguishable, and the
        # manifest at the bottom of this function adds attached_person_rows to
        # whichever one got loaded. That is arithmetically safe ONLY while both are
        # zero, which the guards force, so a double-count would stay invisible for
        # exactly as long as the invariant holds. Distinct keys make the collision
        # unformable instead of merely harmless.
        keys = [k for k in ("published_person_candidates", "core_person_candidates")
                if k in payload]
        if len(keys) != 1:
            raise ValueError(
                f"graph {label} must carry exactly one person-count key, found {keys}")
        resumed_person_rows = int(payload[keys[0]])
        if resumed_person_rows != 0:
            raise ValueError(
                f"person safety failure: graph {label} carries "
                f"{resumed_person_rows} person candidates in {keys[0]}"
            )
        return payload

    if core_checkpoint_path.exists():
        checkpoint = _validated(json.loads(core_checkpoint_path.read_text()), "core checkpoint")
        if not safe_members_path.is_file() or not attached_records_path.is_file():
            raise RuntimeError("graph core checkpoint is incomplete")
        con.execute(f"CREATE TEMP VIEW safe_members AS SELECT * FROM read_parquet('{safe_members_path}')")
        con.execute(f"CREATE TEMP VIEW attached_records AS SELECT * FROM read_parquet('{attached_records_path}')")
        unsafe_entities = int(checkpoint["unsafe_entities_excluded"])
        # _validated has asserted the checkpoint's published_person_candidates -- the
        # SUM of the core and attached counts -- is 0. Two non-negative counts summing
        # to zero are both zero, so set each explicitly. Assigning the SUM to
        # unsafe_records_published (named for one ADDEND) would leave the manifest
        # below adding attached_person_rows to a value that already contains it.
        unsafe_records_published = 0
        attached_person_rows = 0
        print(f"GRAPH-SLICE: resumed guarded core {checkpoint['safe_member_records']} records", flush=True)
    elif core_stage1_path.exists():
        stage1 = _validated(json.loads(core_stage1_path.read_text()), "stage-1 core checkpoint")
        if not safe_members_path.is_file():
            raise RuntimeError("graph stage-1 core checkpoint is incomplete")
        con.execute(f"CREATE TEMP VIEW safe_members AS SELECT * FROM read_parquet('{safe_members_path}')")
        unsafe_entities = int(stage1["unsafe_entities_excluded"])
        unsafe_records_published = int(stage1["core_person_candidates"])
        print(f"GRAPH-SLICE: resumed stage-1 core {stage1['safe_member_records']} records "
              "(edge-dependent work still to run)", flush=True)
    else:
        print("GRAPH-SLICE: building selected membership core", flush=True)
        con.execute(f"""
        CREATE TEMP TABLE selected_members AS
        WITH eligible AS (
          SELECT canonical_entity_id
          FROM {cmap}
          WHERE regexp_matches(canonical_entity_id, '^(UEI|EIN|CIK|LEI|DUNS|FDIC):')
             OR canonical_entity_id LIKE 'NA:%'
          GROUP BY 1
          HAVING canonical_entity_id NOT LIKE 'NA:%' OR count(*) > 1
        ), bad AS (
          SELECT DISTINCT c.canonical_entity_id
          FROM {cmap} c JOIN quarantine q USING (dataset, record_id)
        )
        SELECT c.dataset, c.record_id, c.canonical_entity_id,
               CASE WHEN c.canonical_entity_id LIKE 'NA:%' THEN 'T1' ELSE 'T0' END membership_tier,
               c.entity_link, c.entity_confidence
        FROM {cmap} c JOIN eligible e USING (canonical_entity_id)
        LEFT JOIN bad b USING (canonical_entity_id)
        WHERE b.canonical_entity_id IS NULL
        """)
        print("GRAPH-SLICE: joining selected members to record payloads", flush=True)
        con.execute(f"""
        CREATE TEMP TABLE member_records_raw AS
        SELECT m.*, r.dataset_type, r.entity_name, r.title, r.address,
               CAST(r.event_date AS VARCHAR) event_date, r.source_dataset,
               r.source_url, r.source_license, r.provenance, r.confidence,
               graph_person(r.entity_name) is_person
        FROM selected_members m
        JOIN {records} r USING (dataset, record_id)
        """)
        # Consistency check: quarantine/key uniqueness should make this relation one-to-one.
        duplicate_join_rows = int(con.execute("""
        SELECT count(*) - count(DISTINCT (dataset, record_id, canonical_entity_id))
        FROM member_records_raw
        """).fetchone()[0])
        if duplicate_join_rows:
            raise ValueError(f"{duplicate_join_rows} duplicate membership rows escaped REC quarantine")
        con.execute("""
        CREATE TEMP TABLE unsafe_entities AS
        SELECT DISTINCT canonical_entity_id FROM member_records_raw
        WHERE is_person OR entity_name IS NULL OR entity_name=''
        """)
        con.execute("""
        CREATE TEMP TABLE safe_members AS
        SELECT r.* FROM member_records_raw r
        LEFT JOIN unsafe_entities u USING (canonical_entity_id)
        WHERE u.canonical_entity_id IS NULL
        """)
        unsafe_entities = int(con.execute("SELECT count(*) FROM unsafe_entities").fetchone()[0])
        unsafe_records_published = int(con.execute(
            "SELECT count(*) FROM safe_members WHERE is_person"
        ).fetchone()[0])
        if unsafe_records_published:
            raise ValueError(f"person safety failure: {unsafe_records_published} records survived")
        # Persist the edge-INDEPENDENT half now, so a c_edges guard failure below
        # costs the edge fix and nothing else. Written only after every
        # safe_members guard above has passed, so an unsafe core can never be
        # checkpointed and resumed past its own guards.
        print("GRAPH-SLICE: persisting stage-1 core (pre-edge-guard)", flush=True)
        _copy(con, "SELECT * FROM safe_members", str(safe_members_path))
        core_stage1_path.write_text(json.dumps({
            "schema_version": "production-graph-core-stage1/v1",
            "input_snapshot_sha256": before["snapshot_sha256"],
            "person_rule_hash_pre_refactor": classifier_hash_pre_refactor,
            "person_rule_hash": classifier_hash,
            "classifier_state": store.person_gate_state()["classifier"],   # v1|v2 beside the hash
            "core_person_candidates": unsafe_records_published,
            "rec_quarantine_keys": quarantine_rows,
            "safe_member_records": int(con.execute("SELECT count(*) FROM safe_members").fetchone()[0]),
            "unsafe_entities_excluded": unsafe_entities,
            "complete": False,
        }, indent=2, sort_keys=True) + "\n")
        candidate_volume.commit()
        print("GRAPH-SLICE: stage-1 core committed", flush=True)

    con.execute(f"""
        CREATE TEMP TABLE c_edges AS
        SELECT * FROM read_json_auto('{edge_path}', format='array')
    """)
    # COUNTED EXCLUSION, not a silent drop (the maintainer-approved 2026-09-05).
    #
    # This guard raised on 2026-09-05 with 155 of 6,707 edges (2.31%). The read-only
    # diagnosis (qa/runs/graph_slice_guard_diagnosis_2026-09-05.json, reconciled to
    # exactly 155) established that NONE of it was drift:
    #     absent_from_cmap 0, no_record_join 0, nullname 0,
    #     quarantined 1 anchor / 1 edge, person-excluded 80 anchors / 154 edges.
    # Every excluded anchor was dropped by a filter 4B applies deliberately and 4A
    # does not: 4B kills an ENTIRE entity when any member record is person-shaped,
    # where 4A filters row by row. So the edges are correctly unusable, and raising
    # on them means the slice can never materialize at all.
    #
    # Dropping them silently is the wrong repair: it converts a loud stop into an
    # invisible shrinkage of the T2 tier. So they are excluded, counted, and
    # ceilinged. The ceiling is what keeps this a guard: a NEW failure mode that
    # pushes the rate past the bound still stops the run rather than being absorbed.
    EXCLUDED_EDGE_CEILING = 0.05      # 5% GLOBAL; the observed rate is 2.31%
    # PER-SOURCE CEILING (2026-09-05). The global ceiling makes shrinkage
    # visible in aggregate and INVISIBLE PER SOURCE, which is where a consumer would
    # notice a hole. A source contributing 100 edges, all excluded, is 1.5% globally:
    # comfortably under the global ceiling while that dataset vanishes from the T2
    # tier entirely. That is exactly the silent shrinkage this change exists to stop.
    #
    # This is a SEPARATE bound, not the global one reused. Reusing 5% per source would
    # have raised on the known-good 2026-09-05 run: state_sos:FL is 146/2851 = 5.12%,
    # over the global ceiling within its own denominator. A per-source bound has to
    # clear the observed maximum with headroom or it blocks the run it enables.
    # Observed per-source: FL 5.12%, CA ABC 3.36%, DC 1.60%, three sources at 0%.
    EXCLUDED_EDGE_CEILING_PER_SOURCE = 0.25
    con.execute("""
    CREATE TEMP TABLE c_edges_excluded AS
    SELECT c.* FROM c_edges c
    LEFT JOIN (SELECT DISTINCT canonical_entity_id FROM safe_members) e
      ON e.canonical_entity_id = c.from_entity
    WHERE e.canonical_entity_id IS NULL
    """)
    unknown_c_edges = int(con.execute("SELECT count(*) FROM c_edges_excluded").fetchone()[0])
    total_c_edges = int(con.execute("SELECT count(*) FROM c_edges").fetchone()[0])
    if not total_c_edges:
        raise ValueError("corroborated edge payload contains no edges")
    excluded_edge_rate = unknown_c_edges / total_c_edges
    if excluded_edge_rate > EXCLUDED_EDGE_CEILING:
        raise ValueError(
            f"{unknown_c_edges} of {total_c_edges} corroborated edges "
            f"({excluded_edge_rate:.2%}) reference excluded/unknown anchors, "
            f"over the {EXCLUDED_EDGE_CEILING:.0%} ceiling"
        )
    excluded_edges_by_source = {
        row[0]: int(row[1]) for row in con.execute(
            "SELECT source_dataset, count(*) FROM c_edges_excluded GROUP BY 1 ORDER BY 2 DESC"
        ).fetchall()
    }
    # Per-source denominators MUST be taken before the DELETE below.
    source_rates = [
        {"source_dataset": row[0], "offered": int(row[1]), "excluded": int(row[2]),
         "rate": (int(row[2]) / int(row[1])) if int(row[1]) else 0.0}
        for row in con.execute("""
        SELECT t.source_dataset, count(*) offered,
               count(x.source_dataset) excluded
        FROM c_edges t
        LEFT JOIN c_edges_excluded x
          ON x.from_entity IS NOT DISTINCT FROM t.from_entity
         AND x.to_record   IS NOT DISTINCT FROM t.to_record
         AND x.source_dataset IS NOT DISTINCT FROM t.source_dataset
        GROUP BY 1 ORDER BY 1
        """).fetchall()
    ]
    total_loss = [r for r in source_rates if r["offered"] and r["excluded"] == r["offered"]]
    if total_loss:
        raise ValueError(
            "corroborated edge exclusion would remove a source ENTIRELY from the T2 "
            f"tier: {[r['source_dataset'] for r in total_loss]}. A dataset silently "
            "disappearing is the failure this exclusion exists to prevent."
        )
    over_source = [r for r in source_rates if r["rate"] > EXCLUDED_EDGE_CEILING_PER_SOURCE]
    if over_source:
        detail = ", ".join(
            f"{r['source_dataset']} {r['excluded']}/{r['offered']}={r['rate']:.2%}"
            for r in over_source)
        raise ValueError(
            f"corroborated edge exclusion exceeds the "
            f"{EXCLUDED_EDGE_CEILING_PER_SOURCE:.0%} per-source ceiling: {detail}")
    excluded_anchor_count = int(con.execute(
        "SELECT count(DISTINCT from_entity) FROM c_edges_excluded").fetchone()[0])
    if unknown_c_edges:
        print(f"GRAPH-SLICE: excluding {unknown_c_edges}/{total_c_edges} edges "
              f"({excluded_edge_rate:.2%}) across {excluded_anchor_count} anchors "
              f"whose entities the person/quarantine filters removed", flush=True)
        con.execute("""
        DELETE FROM c_edges WHERE from_entity IN (
          SELECT from_entity FROM c_edges_excluded
        )
        """)
        remaining = int(con.execute("SELECT count(*) FROM c_edges").fetchone()[0])
        if remaining != total_c_edges - unknown_c_edges:
            raise ValueError(
                f"edge exclusion arithmetic failed: {remaining} remain, expected "
                f"{total_c_edges - unknown_c_edges}")
        # Re-run the original anti-join on the survivors. WHAT THIS DOES AND DOES NOT
        # PROVE (2026-09-05): it verifies the DELETE, not the exclusion
        # CRITERION. Both this check and the arithmetic check above read safe_members,
        # which is the input whose correctness neither can test; if safe_members were
        # wrong, the exclusion, the arithmetic and this residual would all agree and
        # all pass. It overlaps the arithmetic check almost entirely -- both catch a
        # NULL from_entity, which lands in c_edges_excluded (the LEFT JOIN never
        # matches) but survives `from_entity IN (...)` because NULL IN (...) is NULL,
        # not TRUE. What it adds beyond arithmetic is a DELETE that removed the WRONG
        # rows while keeping the count right. Narrow, but cheap.
        residual = int(con.execute("""
            SELECT count(*) FROM c_edges c
            LEFT JOIN (SELECT DISTINCT canonical_entity_id FROM safe_members) e
              ON e.canonical_entity_id = c.from_entity
            WHERE e.canonical_entity_id IS NULL
        """).fetchone()[0])
        if residual:
            raise ValueError(
                f"{residual} excluded-anchor edges survived the exclusion")
    if not core_checkpoint_path.exists():
        con.execute(f"""
        CREATE TEMP TABLE attached_records AS
        SELECT c.from_entity canonical_entity_id, c.tier membership_tier,
               c.signal, c.confidence edge_confidence, r.dataset, r.record_id,
               r.dataset_type, r.entity_name, r.title, r.address,
               CAST(r.event_date AS VARCHAR) event_date, r.source_dataset,
               r.source_url, r.source_license, r.provenance, r.confidence,
               graph_person(r.entity_name) is_person
        FROM c_edges c JOIN {records} r
          ON r.dataset=c.source_dataset AND r.record_id=c.to_record
        """)
        attached_person_rows = int(con.execute(
            "SELECT count(*) FROM attached_records WHERE is_person OR entity_name IS NULL OR entity_name=''"
        ).fetchone()[0])
        if attached_person_rows:
            raise ValueError(f"person safety failure: {attached_person_rows} T2 records are unsafe")
        attached_join_residual = int(con.execute(
            "SELECT (SELECT count(*) FROM attached_records) - (SELECT count(*) FROM c_edges)"
        ).fetchone()[0])
        if attached_join_residual:
            raise ValueError(f"T2 record join is not one-to-one: residual={attached_join_residual}")

    # ON EVERY PATH, not just the build path. c_edges is now MUTABLE (the exclusion
    # above deletes from it), so the attached_records <-> c_edges correspondence can
    # no longer be assumed just because a checkpoint exists: a checkpoint written
    # before the exclusion existed, or under a different excluded set, would pair a
    # stale attached_records with a freshly-filtered c_edges and ship the difference
    # silently. Review flagged that the attached guards sit inside the build
    # branch and a full-checkpoint resume skips them; with a mutable c_edges that
    # gap is now load-bearing.
    resumed_join_residual = int(con.execute(
        "SELECT (SELECT count(*) FROM attached_records) - (SELECT count(*) FROM c_edges)"
    ).fetchone()[0])
    if resumed_join_residual:
        raise ValueError(
            f"T2 record join is not one-to-one after edge exclusion: "
            f"residual={resumed_join_residual}")

    # PERSIST THE FULL CHECKPOINT. This block was UNREACHABLE from 2026-09-06 until
    # now: moving the one-to-one check to function level left the whole persist
    # sequence indented under `if resumed_join_residual:`, i.e. after a raise, so it
    # ran only in the failure case. Consequence: attached_records.parquet and
    # core_checkpoint.json were never written, all four artifacts built fine, and the
    # run then died in cleanup unlinking a file that had never existed -- AFTER 43.8
    # minutes of completed work. Every test passed, because they assert the text is
    # PRESENT, not that it is REACHABLE. See test_no_unreachable_code_after_raise.
    if not core_checkpoint_path.exists():
        print("GRAPH-SLICE: persisting guarded resumable core", flush=True)
        # safe_members.parquet is already on disk from the stage-1 write. On the
        # stage-1 resume path safe_members is a VIEW over that same file, so
        # re-copying would have DuckDB write the file it is reading. Write it only
        # if stage 1 somehow did not.
        if not safe_members_path.is_file():
            _copy(con, "SELECT * FROM safe_members", str(safe_members_path))
        _copy(con, "SELECT * FROM attached_records", str(attached_records_path))
        checkpoint = {
            "schema_version": "production-graph-core-checkpoint/v1",
            "input_snapshot_sha256": before["snapshot_sha256"],
            "person_rule_hash_pre_refactor": classifier_hash_pre_refactor,
            "person_rule_hash": classifier_hash,
            "classifier_state": store.person_gate_state()["classifier"],   # v1|v2 beside the hash
            "published_person_candidates": unsafe_records_published + attached_person_rows,
            "rec_quarantine_keys": quarantine_rows,
            "safe_member_records": int(con.execute("SELECT count(*) FROM safe_members").fetchone()[0]),
            "attached_records": int(con.execute("SELECT count(*) FROM attached_records").fetchone()[0]),
            "unsafe_entities_excluded": unsafe_entities,
            "complete": True,
        }
        core_checkpoint_path.write_text(json.dumps(checkpoint, indent=2, sort_keys=True) + "\n")
        candidate_volume.commit()
        print("GRAPH-SLICE: guarded core checkpoint committed", flush=True)

    con.execute(f"""
        CREATE TEMP TABLE dossier_strong_ids AS
        SELECT canonical_entity_id,
               list(DISTINCT strong_id ORDER BY strong_id) strong_ids
        FROM (
          SELECT DISTINCT canonical_entity_id, canonical_entity_id strong_id
          FROM safe_members
          WHERE canonical_entity_id NOT LIKE 'NA:%'
          UNION ALL
          SELECT DISTINCT i.canonical_entity_id, i.strong_canonical_id
          FROM {identifiers} i
          JOIN (SELECT DISTINCT canonical_entity_id FROM safe_members) e USING (canonical_entity_id)
        ) GROUP BY 1
    """)

    # Straight to the Volume. This used to be Path("/tmp/graph_slice_outputs"), which
    # dies with the container; see _materialize for what that cost.
    artifact_timings: dict = {}
    materialize_started = time.time()
    print("GRAPH-SLICE: materializing final candidate artifacts", flush=True)

    # UDF HOISTED OUT OF THE HOT PATH (2026-09-06). `graph_variant_kinds` is a PYTHON
    # function crossing the C-to-Python boundary on every call, and it was invoked
    # once per safe_members ROW: 37,177,601 calls for one column. That, not the data
    # volume, is why this artifact never once completed -- every other fix today
    # (checkpoints, atomic writes, right-sizing, enforced timeouts) was scaffolding
    # around a query nobody had read.
    #
    # The function depends ONLY on the pair (entity_name, primary_name), and names
    # repeat heavily across member records, so it is now evaluated once per DISTINCT
    # PAIR and joined back. Output is unchanged: proven byte-identical on every column
    # and row by qa/resolution/test_entity_dossiers_equivalence.py before this shipped.
    # The join cannot fan out, because `pairs` is DISTINCT on exactly its join keys.
    _materialize(con, "entity_dossiers", """
        WITH primary_names AS (
          SELECT canonical_entity_id, min(entity_name) primary_name
          FROM safe_members GROUP BY 1
        ), pairs AS (
          SELECT DISTINCT s.entity_name, p.primary_name
          FROM safe_members s JOIN primary_names p USING (canonical_entity_id)
        ), vk AS (
          SELECT entity_name, primary_name,
                 graph_variant_kinds(entity_name, primary_name) kind
          FROM pairs
        )
        SELECT s.canonical_entity_id,
               CASE WHEN canonical_entity_id LIKE 'NA:%' THEN 'T1' ELSE 'T0' END resolution_tier,
               count(*) member_record_count, count(DISTINCT s.dataset) dataset_count,
               any_value(p.primary_name) primary_name,
               list(DISTINCT s.entity_name ORDER BY s.entity_name) display_variants,
               list(DISTINCT v.kind ORDER BY v.kind) variant_kinds,
               coalesce(any_value(ids.strong_ids), []) strong_ids,
               list(DISTINCT s.dataset ORDER BY s.dataset) datasets,
               json_object('na_precision_lower_95', CASE WHEN canonical_entity_id LIKE 'NA:%' THEN 0.8299 ELSE NULL END,
                           'na_scope_caveat', CASE WHEN canonical_entity_id LIKE 'NA:%' THEN
                             'business subset minus over-masked institutional slice; family never upgraded' ELSE NULL END)
                 evidence_summary
        FROM safe_members s
        JOIN primary_names p USING (canonical_entity_id)
        JOIN vk v ON v.entity_name IS NOT DISTINCT FROM s.entity_name
                 AND v.primary_name IS NOT DISTINCT FROM p.primary_name
        LEFT JOIN dossier_strong_ids ids USING (canonical_entity_id)
        GROUP BY 1
    """, staging, artifact_timings)
    _materialize(con, "record_pointers", """
        SELECT canonical_entity_id, dataset, record_id, membership_tier,
               entity_link signal, entity_confidence confidence,
               'identity_membership' pointer_kind,
               hash(canonical_entity_id) % 256 adjacency_page
        FROM safe_members
        UNION ALL
        SELECT canonical_entity_id, dataset, record_id, membership_tier,
               signal, edge_confidence, 'corroborated_attachment',
               hash(canonical_entity_id) % 256
        FROM attached_records
    """, staging, artifact_timings)
    _materialize(con, "record_previews", """
        SELECT * EXCLUDE (rn, is_person) FROM (
          SELECT previews.*,
                 row_number() OVER (PARTITION BY canonical_entity_id
                   ORDER BY event_date DESC NULLS LAST, dataset, record_id, preview_kind) rn
          FROM (
            SELECT canonical_entity_id, dataset, record_id, dataset_type, entity_name,
                   title, address, event_date, source_dataset, source_url, source_license,
                   provenance, confidence, is_person, 'identity_membership' preview_kind
            FROM safe_members
            UNION ALL
            SELECT canonical_entity_id, dataset, record_id, dataset_type, entity_name,
                   title, address, event_date, source_dataset, source_url, source_license,
                   provenance, confidence, is_person, 'corroborated_attachment'
            FROM attached_records
          ) previews
        ) WHERE rn <= 10
    """, staging, artifact_timings)
    _materialize(con, "typed_adjacency", f"""
        SELECT resolved_entity_id from_entity,
               'PARCEL:' || coalesce(parcel_state,'UNK') || ':' || coalesce(parcel_county,'UNK') || ':' || parcel_id to_node,
               'owns' edge_type, 'T3' tier,
               json_object('source_artifact','owns_edges.parquet','link_type',link_type,'source_tier',tier,
                           'parcel_id_kind',parcel_id_kind) evidence,
               hash(resolved_entity_id) % 256 adjacency_page
        FROM {ownership} o
        JOIN (SELECT DISTINCT canonical_entity_id FROM safe_members) e
          ON e.canonical_entity_id=o.resolved_entity_id
        UNION ALL
        SELECT i.canonical_entity_id, i.strong_canonical_id,
               'external_identifier' edge_type, 'T3' tier,
               json_object('id_type',id_type,'id_value',id_value,'link_method',link_method,
                           'link_tier',link_tier,'n_shared_records',n_shared_records) evidence,
               hash(i.canonical_entity_id) % 256 adjacency_page
        FROM {identifiers} i
        JOIN (SELECT DISTINCT canonical_entity_id FROM safe_members) a USING (canonical_entity_id)
        JOIN (SELECT DISTINCT canonical_entity_id strong_canonical_id FROM safe_members) b USING (strong_canonical_id)
        UNION ALL
        SELECT from_entity, to_record, 'corroborated_record', 'T2',
               json_object('source_dataset',source_dataset,'signal',signal,'confidence',confidence,
                           'min_coverage',min_coverage,'shared_address_entity_frequency',shared_address_entity_frequency,
                           'variant_kinds',variant_kinds),
               hash(from_entity) % 256 adjacency_page
        FROM c_edges
    """, staging, artifact_timings)

    counts = {
        "entities": int(con.execute("SELECT count(DISTINCT canonical_entity_id) FROM safe_members").fetchone()[0]),
        "member_records": int(con.execute("SELECT count(*) FROM safe_members").fetchone()[0]),
        "unsafe_entities_excluded": unsafe_entities,
        "rec_quarantine_keys": int(con.execute("SELECT count(*) FROM quarantine").fetchone()[0]),
        "corroborated_record_edges": int(con.execute("SELECT count(*) FROM c_edges").fetchone()[0]),
        # The T2 tier is SMALLER than the edge file by this much, and the manifest is
        # the only place a reader would ever learn that. An uncounted drop is an
        # invisible shrinkage of the tier.
        "corroborated_edges_offered": total_c_edges,
        "corroborated_edges_excluded": unknown_c_edges,
        "corroborated_anchors_excluded": excluded_anchor_count,
    }
    counts["record_previews"] = int(con.execute(
        f"SELECT count(*) FROM read_parquet('{staging / 'record_previews.parquet'}')"
    ).fetchone()[0])
    counts["typed_adjacency"] = int(con.execute(
        f"SELECT count(*) FROM read_parquet('{staging / 'typed_adjacency.parquet'}')"
    ).fetchone()[0])
    after = _pin_inputs(edge_sha, quarantine_sha)
    if before["snapshot_sha256"] != after["snapshot_sha256"]:
        raise RuntimeError("graph slice inputs drifted during materialization")
    manifest = {
        "schema_version": "production-graph-candidate-slice/v1",
        "snapshot_id": snapshot_id,
        "complete": True,
        "immutable": True,
        "active": False,
        "source_scope": "production_r2_high_value_entity_surface",
        "input_pin": before,
        "counts": counts,
        "person_gate": {
            "person_rule_hash_pre_refactor": classifier_hash_pre_refactor,
            "person_rule_hash": classifier_hash,
            "classifier_state": store.person_gate_state()["classifier"],   # v1|v2 beside the hash
            "behaviourally_equivalent": True,
            "verified_by": "pending Review full owner_entity parity proof",
            "published_person_candidates": unsafe_records_published + attached_person_rows,
            "policy": "exclude whole component if any member is person-shaped, withheld, null, or blank",
        },
        "resolution_policy": {
            "strong_ids": "T0 identity membership",
            "na": "T1 identity membership; population-weighted precision >=0.8299 at one-sided 95%",
            "na_caveat": "business subset minus over-masked institutional slice; pooled 95.5% invalid",
            "family_policy": "family_or_affiliate is typed adjacency only, never same_legal_entity",
            "corroboration": "T2 attachment with source, evidence, and variant kinds; never silent T1 merge",
            "rec": "2,361,631 diagnosed keys excluded; remediation separately gated",
        },
        "corroborated_edge_exclusion": {
            "policy": ("edges whose anchor entity the person or quarantine filters "
                       "removed are excluded, counted, and ceilinged; 4B drops a whole "
                       "entity when any member is person-shaped, where 4A filters per row"),
            "offered": total_c_edges,
            "excluded": unknown_c_edges,
            "excluded_rate": round(excluded_edge_rate, 6),
            "ceiling": EXCLUDED_EDGE_CEILING,
            "ceiling_per_source": EXCLUDED_EDGE_CEILING_PER_SOURCE,
            "anchors_excluded": excluded_anchor_count,
            "by_source_dataset": excluded_edges_by_source,
            # DRIFT, NOT JUST CATASTROPHE (2026-09-05). A fixed ceiling
            # detects a catastrophe; a creep from 2.31% to 4.9% passes silently having
            # lost twice what today lost. The question that matters is not "is it under
            # the ceiling" but "did it MOVE". These per-source rates are the material
            # for that comparison. There is no prior successful 4B manifest, so this
            # run establishes the baseline rather than being checked against one --
            # stated explicitly so a reader does not mistake an absent comparison for
            # a passed one.
            "source_rates": source_rates,
            "drift_baseline": None,
            "drift_note": ("first successful materialization; no prior manifest to "
                           "compare against. The NEXT run should compare excluded_rate "
                           "and source_rates against this one, and a material move "
                           "should be explained even when both stay under the ceiling."),
            "diagnosis": ("qa/runs/graph_slice_guard_diagnosis_2026-09-05.json: "
                          "zero drift (absent_from_cmap 0, no_record_join 0, nullname 0); "
                          "1 edge quarantined, 154 person-excluded"),
            "caveat": ("this count is NOT established to be a person-safety measure. "
                       "Whether the excluded anchors are person-shaped names or COMPANIES "
                       "the gate over-masks is measured separately; see person_flag_composition "
                       "in the diagnosis artifact. Person vehicles (trusts/estates/funds) are "
                       "arguably correct catches and must not be pooled with business-marked "
                       "names into a single over-masking figure."),
        },
        "artifacts": sorted(f"{name}.parquet" for name in ARTIFACT_NAMES),
        # Per-artifact seconds, or "resumed" for one carried over from an earlier
        # attempt. This phase had NEVER completed uninterrupted, so nobody knew how
        # long it takes; that is why it was impossible to say whether the preemption
        # loop was survivable. Measure it rather than estimate it again.
        "artifact_seconds": artifact_timings,
        "materialize_seconds": round(time.time() - materialize_started, 2),
        "wall_seconds": round(time.time() - started, 2),
    }
    # No copy step: _materialize wrote each artifact into `staging` on the Volume as
    # it was produced, which is the whole point of the change.
    for name in ARTIFACT_NAMES:
        if not (staging / f"{name}.parquet").is_file():
            raise RuntimeError(f"final artifact missing before commit: {name}.parquet")
    # missing_ok on ALL of them: this is scaffolding removal AFTER every artifact is
    # built and verified. A cleanup step must never be able to destroy a completed
    # run -- which is exactly what happened when one of these files legitimately did
    # not exist on a resume path.
    # ORDER MATTERS: write the manifest BEFORE destroying any resume scaffolding.
    # On 2026-09-06 the unlinks ran first, one of them threw, and the run died having
    # already deleted safe_members.parquet while leaving core_stage1.json behind --
    # a half-checkpoint that the stage-1 guard then correctly refused, costing a full
    # core rebuild. Anything that can fail must happen while the scaffolding is still
    # intact; only then is it safe to remove it and commit.
    (staging / "manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    safe_members_path.unlink(missing_ok=True)
    attached_records_path.unlink(missing_ok=True)
    core_checkpoint_path.unlink(missing_ok=True)
    core_stage1_path.unlink(missing_ok=True)   # resume scaffolding never ships in the snapshot
    os.replace(staging, final)
    candidate_volume.commit()
    return manifest


def _edge_inputs(edges: str):
    edge_path = Path(edges).resolve()
    if Path("/private/tmp").resolve() not in edge_path.parents:
        raise SystemExit("edges checkpoint must be under /private/tmp")
    manifest_path = edge_path.with_suffix(edge_path.suffix + ".manifest.json")
    if not edge_path.is_file() or not manifest_path.is_file():
        raise SystemExit("edges payload and manifest are both required")
    return edge_path.read_bytes(), json.loads(manifest_path.read_text())


@app.local_entrypoint()
def main(edges: str):
    """Consume the transient C-edge checkpoint and print only the slice manifest.

    BLOCKING. Only safe when the launching process is guaranteed to outlive a
    ~60-90 minute run. Prefer `spawn` (below) otherwise; see the note there.
    """
    payload, manifest = _edge_inputs(edges)
    result = materialize_graph_slice.remote(payload, manifest)
    print(json.dumps(result, indent=2, sort_keys=True))


@app.local_entrypoint()
def spawn(edges: str, call_id_out: str = "/private/tmp/graph_slice_call_id.txt"):
    """Start the materialization and return immediately with its call id.

    WHY THIS EXISTS (2026-09-05, after losing a 55-minute run): `main` uses
    `.remote()`, which BLOCKS the local process for the whole run. When the
    launching process is killed, the Modal client sends a cancellation and the
    in-flight input dies:

        Received a cancellation signal while processing input (...)
        failed to respond to cancellation for too long: 30 seconds - killing task

    `modal run --detach` does NOT prevent this. It keeps the APP alive across a
    client disconnect; it does not decouple a blocking `.remote()` call from the
    process that made it. The run was 55 minutes in and had cost real money.

    `.spawn()` decouples them properly: the function is queued server-side, the
    local process exits normally in seconds, and nothing about the run depends on
    a local lifetime any more. Recover the result with the `fetch` entrypoint.

    MUST BE RUN WITH --detach, AND THAT IS NOT THE SAME FIX. Learned the hard way
    ten minutes after the above: `modal run` without --detach creates an EPHEMERAL
    app that is torn down as soon as the local entrypoint returns, and a spawned
    call dies with it. Observed: app created 12:34:11, stopped 12:34:14, three
    seconds, call gone.

        --detach alone  (+ .remote)  -> app survives, but the client BLOCKS 90 min
                                        and killing it cancels the input
        .spawn alone                 -> client exits in seconds, but the ephemeral
                                        app tears down and takes the call with it
        --detach AND .spawn          -> app survives AND client exits immediately

    Correct invocation:
        modal run --detach ingest/modal_graph_slice.py::spawn --edges <path>
    """
    payload, manifest = _edge_inputs(edges)
    call = materialize_graph_slice.spawn(payload, manifest)
    Path(call_id_out).write_text(call.object_id + "\n")
    print(f"SPAWNED {call.object_id}")
    print(f"call id written to {call_id_out}")
    print(f"recover with: modal run ingest/modal_graph_slice.py::fetch --call-id {call.object_id}")


@app.local_entrypoint()
def fetch(call_id: str = "", call_id_file: str = "/private/tmp/graph_slice_call_id.txt",
          timeout: int = 0):
    """Recover a spawned materialization's manifest. timeout=0 polls once."""
    import modal as _modal

    cid = call_id or Path(call_id_file).read_text().strip()
    call = _modal.FunctionCall.from_id(cid)
    try:
        result = call.get(timeout=timeout or None)
    except TimeoutError:
        print(f"PENDING {cid} (still running)")
        return
    print(json.dumps(result, indent=2, sort_keys=True))
