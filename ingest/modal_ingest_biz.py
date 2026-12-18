"""Modal batch for the two heavy BIZ-SAFE entity families: gleif_lei + sec.

These are the only entity-moat candidates too big to cut on the disk-constrained
laptop (gleif_lei 500MB zip / sec ~1.4GB bundle). Everything else (fdic, eo_bmf,
sam, cms) was cut locally. This runs the SAME adapters + runner with the
byte-identical store._mask_* import, on roomy Modal disk, and writes candidate
parquets back to R2 under staging/candidates/ (NOT the served store — publish stays
a separate the maintainer-gated step).

TWO ENTRYPOINTS:
  # cheap (~1 min, pennies): locate the staged files, print schemas + a sample,
  # so paths/format are confirmed BEFORE the full batch spends:
  MODAL_PROFILE=YOUR_MODAL_PROFILE modal run ingest/modal_ingest_biz.py::verify
  # full batch (~$5-10): cut both candidates, upload to R2 staging/candidates/:
  MODAL_PROFILE=YOUR_MODAL_PROFILE modal run ingest/modal_ingest_biz.py::run

R2 layout is parameterized (BASE env, default "staging/raw"); verify prints what it
finds so a wrong prefix fails loud and cheap, never mid-batch.
"""
import modal, os

app = modal.App("pq-ingest-biz")
HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)  # public-query/

img = (modal.Image.debian_slim(python_version="3.12")
       .apt_install("p7zip-full")   # IRS TEOS zips use Deflate64 — stdlib zipfile AND Info-ZIP unzip fail; 7z handles it
       .pip_install("pyarrow==17.0.0", "duckdb==1.1.3", "boto3==1.35.36")
       .add_local_dir(f"{HERE}/adapters", "/app/ingest/adapters", copy=True)
       .add_local_file(f"{HERE}/run.py", "/app/ingest/run.py", copy=True)
       .add_local_file(f"{ROOT}/server/store.py", "/app/server/store.py", copy=True))
R2 = modal.Secret.from_name("r2-credentials")

GLEIF_KEY = "gleif_lei/gleif-goldencopy-lei2-full.csv.zip"   # builder-2 confirmed member
SEC_KEY = "sec_companyfacts/companyfacts.zip"                # per-CIK CIK*.json bundle (verify confirms)
FMCSA_KEY = "fmcsa_census/company_census_20260818.csv"      # single 1.71GB CSV, 147 cols


def _s3():
    import boto3
    return boto3.client(
        "s3", endpoint_url=os.environ["R2_ENDPOINT"],
        aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])


def _base():
    return os.environ.get("BASE", "staging/raw").strip("/")


def _bucket():
    return os.environ.get("R2_BUCKET", "YOUR-R2-BUCKET")


def _setup_path():
    import sys
    sys.path.insert(0, "/app/ingest"); sys.path.insert(0, "/app/server")


@app.function(image=img, secrets=[R2], timeout=1800, cpu=4.0, memory=16384)
def verify():
    """Locate the two staged objects, print sizes + schemas + one sample each. Cheap."""
    import io, zipfile, json, csv
    s3, b, base = _s3(), _bucket(), _base()
    print(f"bucket={b} base={base}")
    # fixed single-object keys
    for key in (GLEIF_KEY, SEC_KEY, FMCSA_KEY):
        full = f"{base}/{key}"
        try:
            print(f"FOUND {full}  ({s3.head_object(Bucket=b, Key=full)['ContentLength']:,} bytes)")
        except Exception as e:
            print(f"MISSING {full}: {e}")
    # prefix-listed families: report the newest object under each
    def _peek(prefix, suffix):
        try:
            print(f"FOUND {_latest_key(s3, b, f'{base}/{prefix}', suffix)}")
        except Exception as e:
            print(f"MISSING {base}/{prefix} *{suffix}: {e}")
    _peek("uspto_assignments/patent_research_2023/", "assignor.csv.zip")
    _peek("uspto_assignments/trademark_research_2023/", "tm_assignor.csv.zip")
    _peek("irs_990_efile/", ".zip")
    _peek("la_active_businesses/", ".csv")
    _peek("ca_abc_licenses/", ".zip")
    _setup_path()
    from adapters import (gleif_lei, sec_companyfacts, fmcsa_census,          # noqa
                          uspto_patent_assignment, uspto_trademark_assignment,
                          irs_990_efile, la_active_businesses, ca_abc_licenses,
                          license_co_professional, license_ca_dre)
    import store  # noqa
    print("  all 10 adapters + store import OK on Modal")


def _cut_gleif(s3, b, base) -> dict:
    import zipfile, glob
    _setup_path()
    import store, run
    from adapters import gleif_lei
    local = "/tmp/gleif.zip"
    s3.download_file(b, f"{base}/{GLEIF_KEY}", local)
    with zipfile.ZipFile(local) as z:
        member = [m for m in z.namelist() if m.lower().endswith(".csv")][0]
        z.extract(member, "/tmp/gleif_x")          # roomy Modal disk, unlike the laptop
    res = run.run_csv_family("gleif_lei", gleif_lei, f"/tmp/gleif_x/{member}", store=store, store_raw=True)
    for f in glob.glob("ingest/candidates/gleif_lei/*.parquet"):
        s3.upload_file(f, b, f"{base.replace('raw','candidates')}/gleif_lei/{os.path.basename(f)}")
    return res


def _cut_sec(s3, b, base) -> dict:
    """SEC companyfacts bundle: a zip of per-CIK CIK##########.json files. Iterate,
    call process(doc), mask names (biz backstop), write records+edges+events."""
    import zipfile, json
    _setup_path()
    import store, run
    from adapters import sec_companyfacts as A
    local = "/tmp/sec.zip"
    s3.download_file(b, f"{base}/{SEC_KEY}", local)
    records, edges, events = [], [], []
    with zipfile.ZipFile(local) as z:
        for name in z.namelist():
            if not name.lower().endswith(".json"):
                continue
            try:
                doc = json.loads(z.read(name))
            except Exception:
                continue
            out = A.process(doc)
            for r in out["records"]:
                r["entity_name"] = store._mask_name(r["entity_name"])[0]
            for e in out["strong_edges"]:
                e["entity_name"] = store._mask_name(e["entity_name"])[0]
            for ev in out["events"]:
                ev["entity_name"] = store._mask_name(ev["entity_name"])[0]
            records += out["records"]; edges += out["strong_edges"]; events += out["events"]
    # reuse the runner spine for the mask/scan/write on records+edges; events written aside
    res = run._finalize("sec_companyfacts", records, edges, store, store_raw=True)
    for ev in events:
        if isinstance(ev.get("attributes"), (dict, list)):
            ev["attributes"] = json.dumps(ev["attributes"])
    run._write_parquet(events, "ingest/candidates/sec_companyfacts/events.parquet")
    res["events"] = len(events)
    for f in __import__("glob").glob("ingest/candidates/sec_companyfacts/*.parquet"):
        s3.upload_file(f, b, f"{base.replace('raw','candidates')}/sec_companyfacts/{os.path.basename(f)}")
    return res


def _read_zip_csv(s3, b, key):
    """Stream dict rows from a single-member <table>.csv.zip (each USPTO table)."""
    import zipfile, csv, io
    local = f"/tmp/{os.path.basename(key)}"
    s3.download_file(b, key, local)
    with zipfile.ZipFile(local) as z:
        member = [m for m in z.namelist() if m.lower().endswith(".csv")][0]
        with z.open(member) as raw:
            yield from csv.DictReader(io.TextIOWrapper(raw, "utf-8", errors="replace"))


def _finalize_edges(family, edges, store, run, name_fields, list_fields) -> dict:
    """Scan edge name fields (byte-identical authority), serialize list columns, write."""
    import json, glob
    leaks = sum(run._name_leak(store, e.get(nf)) for e in edges for nf in name_fields)
    assert leaks == 0, f"{family}: {leaks} person leaks in edges"
    for e in edges:
        for lf in list_fields:
            if isinstance(e.get(lf), (list, tuple)):
                e[lf] = json.dumps(e[lf])
    os.makedirs(f"ingest/candidates/{family}", exist_ok=True)
    run._write_parquet(edges, f"ingest/candidates/{family}/edges.parquet")
    return {"family": family, "edges": len(edges), "person_leaks": leaks}


def _cut_uspto_patent(s3, b, base) -> dict:
    from collections import defaultdict
    _setup_path()
    import store, run
    from adapters import uspto_patent_assignment as A
    d = f"{base}/uspto_assignments/patent_research_2023"
    # assignment header: read ONLY rf_id/convey_text/record_dt — NEVER cname/caddress (attorney)
    hdr = {r["rf_id"]: {"convey_text": r.get("convey_text"), "record_dt": r.get("record_dt")}
           for r in _read_zip_csv(s3, b, f"{d}/assignment.csv.zip")}
    conv = {r["rf_id"]: r for r in _read_zip_csv(s3, b, f"{d}/assignment_conveyance.csv.zip")}
    ors, ees, pats = defaultdict(list), defaultdict(list), defaultdict(list)
    for r in _read_zip_csv(s3, b, f"{d}/assignor.csv.zip"):
        ors[r["rf_id"]].append({"or_name": r.get("or_name"), "exec_dt": r.get("exec_dt")})
    for r in _read_zip_csv(s3, b, f"{d}/assignee.csv.zip"):
        ees[r["rf_id"]].append({k: r.get(k) for k in ("ee_name", "ee_city", "ee_state", "ee_country")})
    for r in _read_zip_csv(s3, b, f"{d}/documentid.csv.zip"):
        pats[r["rf_id"]].append({k: r.get(k) for k in ("grant_doc_num", "appno_doc_num", "grant_date")})
    edges = []
    for rf_id in ors:                              # an assignment without an assignor has no edge
        edges += A.assignment_edges({
            "rf_id": rf_id, "convey_ty": conv.get(rf_id, {}).get("convey_ty"),
            "employer_assign": conv.get(rf_id, {}).get("employer_assign"),
            "convey_text": hdr.get(rf_id, {}).get("convey_text"),
            "record_dt": hdr.get(rf_id, {}).get("record_dt"),
            "assignors": ors[rf_id], "assignees": ees.get(rf_id, []),
            "patents": pats.get(rf_id, []),
        }, store)
    res = _finalize_edges("uspto_patent_assignment", edges, store, run,
                          ("from_assignor_name", "to_assignee_name"), ("patent_ids",))
    for f in __import__("glob").glob("ingest/candidates/uspto_patent_assignment/*.parquet"):
        s3.upload_file(f, b, f"{base.replace('raw','candidates')}/uspto_patent_assignment/{os.path.basename(f)}")
    return res


def _cut_uspto_trademark(s3, b, base) -> dict:
    from collections import defaultdict
    _setup_path()
    import store, run
    from adapters import uspto_trademark_assignment as A
    d = f"{base}/uspto_assignments/trademark_research_2023"
    hdr = {r["rf_id"]: {"record_dt": r.get("record_dt")}   # NEVER cname/caddress
           for r in _read_zip_csv(s3, b, f"{d}/tm_assignment.csv.zip")}
    conv = {r["rf_id"]: r for r in _read_zip_csv(s3, b, f"{d}/tm_convey.csv.zip")}
    ors, ees, marks = defaultdict(list), defaultdict(list), defaultdict(list)
    for r in _read_zip_csv(s3, b, f"{d}/tm_assignor.csv.zip"):
        ors[r["rf_id"]].append({"or_name": r.get("or_name"),
                                "or_legal_entity_text": r.get("or_legal_entity_text"),
                                "entity_code": r.get("entity_code"), "exec_dt": r.get("exec_dt")})
    for r in _read_zip_csv(s3, b, f"{d}/tm_assignee.csv.zip"):
        ees[r["rf_id"]].append({"ee_name": r.get("ee_name"),
                                "ee_legal_entity_text": r.get("ee_legal_entity_text"),
                                "entity_code": r.get("entity_code"),
                                "ee_state": r.get("ee_state"), "ee_country": r.get("ee_country")})
    for r in _read_zip_csv(s3, b, f"{d}/tm_docid.csv.zip"):
        marks[r["rf_id"]].append({k: r.get(k) for k in ("serial", "reg_no", "intl_reg_no")})
    # tm_subparty + tm_cf_no deliberately NOT read (person-decomposition + repair tables)
    edges = []
    for rf_id in ors:
        edges += A.assignment_edges({
            "rf_id": rf_id, "conv_group": conv.get(rf_id, {}).get("conv_group"),
            "record_dt": hdr.get(rf_id, {}).get("record_dt"),
            "assignors": ors[rf_id], "assignees": ees.get(rf_id, []),
            "marks": marks.get(rf_id, []),
        }, store)
    res = _finalize_edges("uspto_trademark_assignment", edges, store, run,
                          ("from_assignor_name", "to_assignee_name"), ("mark_ids",))
    for f in __import__("glob").glob("ingest/candidates/uspto_trademark_assignment/*.parquet"):
        s3.upload_file(f, b, f"{base.replace('raw','candidates')}/uspto_trademark_assignment/{os.path.basename(f)}")
    return res


def _cut_990(s3, b, base) -> dict:
    """68 TEOS zips -> filer org records (EIN-keyed, deduped across years) + EIN
    rail + org-to-org grant edges. Names masked, edges scanned. Person elements
    are never parsed (allowlist in the adapter)."""
    import glob, subprocess
    _setup_path()
    import store, run
    from adapters import irs_990_efile as A
    prefix = f"{base}/irs_990_efile/"
    keys = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=b, Prefix=prefix):
        keys += [o["Key"] for o in page.get("Contents", []) if o["Key"].lower().endswith(".zip")]
    # PQ_990_YEAR_MIN scopes the run to recent years so it survives a spot-preemption
    # window (the full 68-zip pass is longer than a spot lifetime -> restart loop).
    ymin = os.environ.get("PQ_990_YEAR_MIN")
    if ymin:
        keys = [k for k in keys if os.path.basename(k)[:4] >= ymin]
    filers, ein_edges, seen_g, grants = {}, {}, set(), []
    exdir = "/tmp/990x"
    skipped_zips, ok_zips = [], 0
    for key in sorted(keys):
        local = f"/tmp/{os.path.basename(key)}"
        s3.download_file(b, key, local)
        subprocess.run(["rm", "-rf", exdir], check=False)
        os.makedirs(exdir, exist_ok=True)
        # 7z handles Deflate64 + every method; per-zip fault tolerance so one bad
        # zip logs+skips instead of failing the whole 68-zip family.
        try:
            subprocess.run(["7z", "x", "-y", f"-o{exdir}", local],
                           check=True, capture_output=True)
            ok_zips += 1
        except Exception as e:
            skipped_zips.append(os.path.basename(key))
            os.remove(local)
            continue
        for xmlpath in glob.glob(f"{exdir}/**/*.xml", recursive=True):
            with open(xmlpath, "rb") as fh:
                out = A.parse_return(fh.read(), store)
            fr = out["filer_record"]
            if not fr:
                continue
            fr["entity_name"] = store._mask_name(fr["entity_name"])[0]
            filers[fr["record_id"]] = fr
            e = out["ein_edge"]; ein_edges[e["from_record"]] = e
            for g in out["grant_edges"]:
                g["from_name"] = store._mask_name(g["from_name"])[0]
                g["to_grantee_name"] = store._mask_name(g["to_grantee_name"])[0]
                k = (g["from_ein"], g.get("to_grantee_ein") or g["to_grantee_name"],
                     g.get("amount"), g.get("purpose"))
                if k in seen_g:
                    continue
                seen_g.add(k); grants.append(g)
        os.remove(local)
        subprocess.run(["rm", "-rf", exdir], check=False)
    if skipped_zips:
        print(f"990 SKIPPED {len(skipped_zips)} unreadable zips: {skipped_zips}")
    res = run._finalize("irs_990_filer", list(filers.values()), list(ein_edges.values()), store, store_raw=True)
    for f in glob.glob("ingest/candidates/irs_990_filer/*.parquet"):
        s3.upload_file(f, b, f"{base.replace('raw','candidates')}/irs_990_filer/{os.path.basename(f)}")
    gres = _finalize_edges("irs_990_grant", grants, store, run,
                           ("from_name", "to_grantee_name"), ())
    for f in glob.glob("ingest/candidates/irs_990_grant/*.parquet"):
        s3.upload_file(f, b, f"{base.replace('raw','candidates')}/irs_990_grant/{os.path.basename(f)}")
    res["grant_edges"] = gres["edges"]
    res["zips_ok"] = ok_zips
    res["zips_skipped"] = skipped_zips
    return res


def _latest_key(s3, b, prefix, suffix):
    """Newest object under prefix ending in suffix (files are YYYYMMDD-stamped;
    prefix-list instead of hardcoding the date so a restage doesn't break the run)."""
    keys = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=b, Prefix=prefix):
        keys += [o["Key"] for o in page.get("Contents", []) if o["Key"].lower().endswith(suffix)]
    if not keys:
        raise FileNotFoundError(f"no {suffix} under {prefix}")
    return sorted(keys)[-1]


@app.function(image=img, secrets=[R2], timeout=900, cpu=4.0, memory=8192)
def debug_la():
    """Cheap: read LA, report which (field,value) pairs trip the person-shape scan."""
    from collections import Counter
    s3, b, base = _s3(), _bucket(), _base()
    _setup_path()
    import store, run, csv
    from adapters import la_active_businesses as A
    key = _latest_key(s3, b, f"{base}/la_active_businesses/", ".csv")
    local = "/tmp/la.csv"; s3.download_file(b, key, local)
    byfield = Counter(); samples = {}
    with open(local, encoding="utf-8-sig", errors="replace", newline="") as f:
        reader = csv.reader(f); header = next(reader, None)
        print("HEADER:", header)
        for fields in reader:
            r = A.normalize(fields)
            if not r:
                continue
            # name fields via _name_leak, attributes via person-shape
            for nf in ("entity_name", "dba_name"):
                if run._name_leak(store, r.get(nf)):
                    byfield[nf] += 1; samples.setdefault(nf, []).append(r.get(nf))
            attrs = r.get("attributes") or {}
            for k, v in attrs.items():
                if isinstance(v, str) and run._person_hits(store, v, k):
                    byfield[f"attr:{k}"] += 1
                    if len(samples.get(f"attr:{k}", [])) < 8:
                        samples.setdefault(f"attr:{k}", []).append(v)
    print("LEAKS BY FIELD:", dict(byfield))
    for k, vs in samples.items():
        print(f"--- {k} ---")
        for v in vs[:8]:
            print("   ", repr(v))


def _cut_la_business(s3, b, base) -> dict:
    """LA active businesses: plain CSV (header line 1), positional adapter."""
    import glob
    _setup_path()
    import store, run
    from adapters import la_active_businesses
    key = _latest_key(s3, b, f"{base}/la_active_businesses/", ".csv")
    local = "/tmp/la_business.csv"
    s3.download_file(b, key, local)
    res = run.run_csv_positional("la_active_business", la_active_businesses, local,
                                 store=store, skip_lines=0, has_header=True, store_raw=True)
    for f in glob.glob("ingest/candidates/la_active_business/*.parquet"):
        s3.upload_file(f, b, f"{base.replace('raw','candidates')}/la_active_business/{os.path.basename(f)}")
    return res


@app.function(image=img, secrets=[R2], timeout=600, cpu=2.0, memory=4096)
def debug_ca_abc():
    """Exact drop accounting: total data rows -> no-name drops -> dedup drops -> final."""
    import zipfile, csv
    _setup_path()
    from adapters import ca_abc_licenses as A
    s3, b, base = _s3(), _bucket(), _base()
    key = _latest_key(s3, b, f"{base}/ca_abc_licenses/", ".zip")
    local = "/tmp/ca_abc.zip"; s3.download_file(b, key, local)
    with zipfile.ZipFile(local) as z:
        member = [m for m in z.namelist() if m.lower().endswith(".csv")][0]
        z.extract(member, "/tmp/ca_abc_x")
    total = no_name = 0
    seen, dedup_dropped = set(), 0
    with open(f"/tmp/ca_abc_x/{member}", encoding="utf-8-sig", errors="replace", newline="") as f:
        next(f)  # banner
        reader = csv.reader(f); next(reader, None)  # header
        for fields in reader:
            total += 1
            r = A.normalize(fields)
            if r is None:
                no_name += 1
                continue
            if r["record_id"] in seen:
                dedup_dropped += 1
                continue
            seen.add(r["record_id"])
    final = len(seen)
    print(f"CA_ABC DROP SPLIT: total_data_rows={total} | no_name_drops={no_name} | "
          f"dedup_drops={dedup_dropped} | final_records={final} | "
          f"total_dropped={no_name + dedup_dropped}")


def _cut_ca_abc(s3, b, base) -> dict:
    """CA ABC: zip -> ABC-DailyDataExport.csv (banner line 1, real header line 2, BOM)."""
    import zipfile, glob
    _setup_path()
    import store, run
    from adapters import ca_abc_licenses
    key = _latest_key(s3, b, f"{base}/ca_abc_licenses/", ".zip")
    local = "/tmp/ca_abc.zip"
    s3.download_file(b, key, local)
    with zipfile.ZipFile(local) as z:
        member = [m for m in z.namelist() if m.lower().endswith(".csv")][0]
        z.extract(member, "/tmp/ca_abc_x")
    res = run.run_csv_positional("ca_abc_license", ca_abc_licenses, f"/tmp/ca_abc_x/{member}",
                                 store=store, skip_lines=1, has_header=True, dedup=True, store_raw=True)
    for f in glob.glob("ingest/candidates/ca_abc_license/*.parquet"):
        s3.upload_file(f, b, f"{base.replace('raw','candidates')}/ca_abc_license/{os.path.basename(f)}")
    return res


def _cut_fmcsa(s3, b, base) -> dict:
    """FMCSA census: single 1.71GB CSV with header -> run_csv_family straight."""
    import glob
    _setup_path()
    import store, run
    from adapters import fmcsa_census
    local = "/tmp/fmcsa.csv"
    s3.download_file(b, f"{base}/{FMCSA_KEY}", local)
    res = run.run_csv_family("fmcsa_census", fmcsa_census, local, store=store, store_raw=True)
    for f in glob.glob("ingest/candidates/fmcsa_census/*.parquet"):
        s3.upload_file(f, b, f"{base.replace('raw','candidates')}/fmcsa_census/{os.path.basename(f)}")
    return res


def _cut_openaddresses_region(s3, b, base, region: str, zkey: str) -> dict:
    """Cut ONE OpenAddresses collection region using DuckDB to read GeoJSONSeq
    natively (no Python dict overhead). Downloads the zip, extracts only address
    GeoJSON files (skips parcels and .meta), then DuckDB projects into candidate
    parquet and uploads to R2 per-region. Each region is self-contained so a
    failure only loses that region."""
    import os, sys, duckdb, zipfile, json, glob, shutil
    sys.path.insert(0, "/app/ingest")
    from adapters import openaddresses as oa
    r2_key = f"{base}/openaddresses/{zkey}"
    local_zip = f"/tmp/{zkey}"
    extract_dir = f"/tmp/oa_{region}"
    print(f"  [{region}] downloading {zkey}...", flush=True)
    s3.download_file(b, r2_key, local_zip)
    zip_mb = os.path.getsize(local_zip) / 1e6
    print(f"  [{region}] downloaded ({zip_mb:.0f} MB), extracting address files...", flush=True)
    os.makedirs(extract_dir, exist_ok=True)
    n_files = 0
    with zipfile.ZipFile(local_zip) as zf:
        entries = sorted([n for n in zf.namelist()
                         if 'address' in n and n.endswith('.geojson')])
        for entry in entries:
            with zf.open(entry) as src:
                dest_path = os.path.join(extract_dir, os.path.basename(entry))
                with open(dest_path, 'wb') as dst:
                    dst.write(src.read())
            n_files += 1
    print(f"  [{region}] extracted {n_files} address GeoJSON files ({zip_mb:.0f} MB zip)", flush=True)
    con = duckdb.connect()
    con.execute("SET memory_limit='32GB';")
    # DuckDB can read GeoJSONSeq natively with read_json_auto + lines=true
    # The JSON structure: {"type":"Feature","properties":{...},"geometry":{"type":"Point","coordinates":[lon,lat]}}
    # We flatten the nested properties and geometry inline
    sql = oa.duckdb_read_sql(extract_dir, region)
    out_path = f"/tmp/{region}.parquet"
    n = con.execute(f"COPY ({sql}) TO '{out_path}' (FORMAT PARQUET, ROW_GROUP_SIZE 500000)").fetchone()
    rows = n[0] if n else 0
    size_mb = os.path.getsize(out_path) / 1e6 if os.path.exists(out_path) else 0
    print(f"  [{region}] DuckDB wrote {rows:,} rows -> {out_path} ({size_mb:.0f} MB)", flush=True)
    # Upload per-region so partial progress survives
    target_prefix = base.replace("raw", "candidates")
    s3.upload_file(out_path, b, f"{target_prefix}/openaddresses/{region}.parquet")
    print(f"  [{region}] uploaded to R2 {target_prefix}/openaddresses/{region}.parquet", flush=True)
    # Cleanup
    os.remove(local_zip)
    import shutil
    shutil.rmtree(extract_dir, ignore_errors=True)
    os.remove(out_path)
    return {"region": region, "rows": rows, "size_mb": round(size_mb, 1)}


def _cut_openaddresses(s3, b, base) -> dict:
    """Cut all 4 OpenAddresses collections sequentially via DuckDB.
    Each region uploads its candidate independently before the next starts,
    so any failure only loses one region. Already-completed regions are
    skipped by checking R2 for existing candidate files."""
    import sys, os
    sys.path.insert(0, "/app/ingest")
    from adapters import openaddresses as oa
    target_prefix = base.replace("raw", "candidates")
    results = {}
    total = 0
    for region, zkey in oa.COLLECTIONS:
        # Check if already completed
        key = f"{target_prefix}/openaddresses/{region}.parquet"
        try:
            s3.head_object(Bucket=b, Key=key)
            size = s3.head_object(Bucket=b, Key=key)['ContentLength']
            print(f"  {region}: already uploaded ({size/1e6:.0f} MB), skipping", flush=True)
            import pyarrow.parquet as pq, tempfile
            tmp = f"/tmp/skip_{region}.parquet"
            s3.download_file(b, key, tmp)
            rows = pq.read_metadata(tmp).num_rows
            os.remove(tmp)
            results[region] = {"region": region, "rows": rows, "size_mb": round(size/1e6, 1), "skipped": True}
            total += rows
            continue
        except Exception:
            pass
        try:
            res = _cut_openaddresses_region(s3, b, base, region, zkey)
            results[region] = res
            total += res.get("rows", 0)
            print(f"  {region}: {res.get('rows',0):,} rows OK", flush=True)
        except Exception as e:
            results[region] = {"error": repr(e)}
            print(f"  {region} FAILED: {e}", flush=True)
    # Merge per-region candidates into one records.parquet (the publish pipeline expects)
    if total == 0:
        return {"family": "openaddresses", "rows": 0, "regions": results, "error": "no data"}
    target_prefix = base.replace("raw", "candidates")
    import pyarrow.parquet as pq
    os.makedirs("ingest/candidates/openaddresses", exist_ok=True)
    first = True
    try:
        for region, _ in oa.COLLECTIONS:
            local_path = f"/tmp/{region}.parquet"
            s3.download_file(b, f"{target_prefix}/openaddresses/{region}.parquet", local_path)
            t = pq.read_table(local_path)
            if first:
                merged = t
                first = False
            else:
                import pyarrow as pa
                merged = pa.concat_tables([merged, t])
            os.remove(local_path)
        merged_path = "ingest/candidates/openaddresses/records.parquet"
        pq.write_table(merged, merged_path)
        merged_mb = os.path.getsize(merged_path) / 1e6
        print(f"  merged: {total:,} rows -> {merged_path} ({merged_mb:.0f} MB)", flush=True)
        s3.upload_file(merged_path, b,
                       f"{target_prefix}/openaddresses/records.parquet")
        print(f"  uploaded merged to R2", flush=True)
        return {"family": "openaddresses", "rows": total, "size_mb": round(merged_mb, 1), "regions": results}
    except Exception as e:
        print(f"  merge failed: {e}", flush=True)
        return {"family": "openaddresses", "partial": True, "rows": total, "regions": results,
                "error": f"merge failed: {e}"}


def _cut_json_family(s3, b, base, family, adapter, r2_raw_key) -> dict:
    """Generic cutter for families staged as a JSON array in R2.
    Downloads the JSON, parses with json.load(), runs through adapter.normalize(),
    writes candidate parquet, uploads to staging/candidates/."""
    import json, glob
    _setup_path()
    import store, run
    local = f"/tmp/{family}.json"
    # r2_raw_key is a FULL key ("staging/raw/<family>/records.json") — do NOT prepend base
    # (base is already "staging/raw", which doubled the prefix -> 404, silently failing the cut).
    s3.download_file(b, r2_raw_key, local)
    # store_raw=False so declared-person rows (adapter _force_withhold={"entity_name"}) are
    # BAKED to the sentinel at cut, not left raw leaning on the serve view. dedup=True fixes the
    # CO/SODA multi-row-per-license dup that would otherwise fail _finalize's dup-id assert.
    res = run.run_json_array(family, adapter, local, store=store, store_raw=False, dedup=True)
    for f in glob.glob(f"ingest/candidates/{family}/*.parquet"):
        s3.upload_file(f, b, f"{base.replace('raw','candidates')}/{family}/{os.path.basename(f)}")
    return res


def _cut_license_co_professional(s3, b, base) -> dict:
    _setup_path()
    from adapters import license_co_professional as A
    return _cut_json_family(s3, b, base, "license_co_professional", A,
                            "staging/raw/license_co_professional/records.json")


def _cut_license_ca_dre(s3, b, base) -> dict:
    _setup_path()
    from adapters import license_ca_dre as A
    return _cut_json_family(s3, b, base, "license_ca_dre", A,
                            "staging/raw/license_ca_dre/records.json")


@app.function(image=img, secrets=[R2], timeout=10800, cpu=8.0, memory=65536)
def run(families: str = "gleif_lei,sec_companyfacts,fmcsa_census,"
                        "uspto_patent_assignment,uspto_trademark_assignment,irs_990_efile,"
                        "la_active_business,ca_abc_license,openaddresses,"
                        "license_co_professional,license_ca_dre",
        year_min: str = ""):
    """Cut the requested families (comma-separated). Each is fault-isolated so one
    failure doesn't lose the others; candidates upload to R2 staging/candidates/.
    year_min (e.g. '2024') scopes irs_990_efile to recent-year zips."""
    if year_min:
        os.environ["PQ_990_YEAR_MIN"] = year_min   # read by _cut_990 (same process)
    s3, b, base = _s3(), _bucket(), _base()
    cutters = {"gleif_lei": _cut_gleif, "sec_companyfacts": _cut_sec,
               "fmcsa_census": _cut_fmcsa,
               "uspto_patent_assignment": _cut_uspto_patent,
               "uspto_trademark_assignment": _cut_uspto_trademark,
               "irs_990_efile": _cut_990,
               "la_active_business": _cut_la_business,
               "ca_abc_license": _cut_ca_abc,
               "openaddresses": _cut_openaddresses,
               "license_co_professional": _cut_license_co_professional,
               "license_ca_dre": _cut_license_ca_dre}
    out = {}
    for fam in [f.strip() for f in families.split(",") if f.strip()]:
        fn = cutters.get(fam)
        if not fn:
            out[fam] = {"error": "unknown family"}; continue
        try:
            out[fam] = fn(s3, b, base)
            print(fam, ":", out[fam])
        except Exception as e:
            out[fam] = {"error": repr(e)}
            print(fam, "FAILED:", repr(e))
    print("DONE", out)
    return out
