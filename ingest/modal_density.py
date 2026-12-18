"""
Cross-source DENSITY over the FULL staged store, ON MODAL. The full-depth mid-layer
lives on the Modal volume (the local store is disk-bounded); this computes the
canonical resolution + density metrics over the WHOLE store there, so the numbers
are honest over full data, not a local subset.

Full store = uploaded records.parquet (MINUS the sample SoS states we now have full)
UNION the full-depth volume parquets (soc_<state>_sos.parquet [+ fl_sos]). Runs the
SAME resolver logic as ingest/resolver.py (UEI crosswalk + strong IDs + name+address),
then counts entities spanning 2+/3+/4+ sources.

Run: modal run ingest/modal_density.py::density --states ny,pa,or
"""
import modal
app = modal.App("pq-density")
img = modal.Image.debian_slim().pip_install("duckdb==1.1.3")
vol = modal.Volume.from_name("pq-federal-bulk", create_if_missing=True)

# resolver CANON_ID (r.* = store record; x.uei = SAM crosswalk hit) — mirrors ingest/resolver.py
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

@app.function(image=img, volumes={"/out": vol}, timeout=3600, cpu=8.0, memory=32768)
def density(states: str = "ny,pa,or"):
    import duckdb, os, glob
    con = duckdb.connect(); con.execute("PRAGMA threads=8")
    con.execute("SET preserve_insertion_order=false")
    con.execute("PRAGMA temp_directory='/out/_dtmp'")
    st_list = [s.strip().upper() for s in states.split(",") if s.strip()]
    excl = ",".join(f"'state_sos:{s}'" for s in st_list)
    full = [f"/out/soc_{s.lower()}_sos.parquet" for s in st_list]
    full += [p for p in ["/out/fl_sos.parquet"] if os.path.exists(p)]
    full = [p for p in full if os.path.exists(p)]
    cols = "record_id, dataset, attributes, entity_key, address_base, source_dataset"
    parts = [f"SELECT {cols} FROM read_parquet('/out/records.parquet') WHERE dataset NOT IN ({excl})"]
    for p in full:
        parts.append(f"SELECT {cols} FROM read_parquet('{p}')")
    con.execute("CREATE OR REPLACE VIEW store AS " + " UNION ALL BY NAME ".join(parts))
    tot = con.execute("SELECT count(*) FROM store").fetchone()[0]
    print(f"full store rows: {tot:,} (full states: {st_list}, files: {[os.path.basename(p) for p in full]})", flush=True)
    # SAM UEI crosswalk: unambiguous (name,address)->one UEI
    con.execute("""CREATE OR REPLACE TABLE sam_xwalk AS
      SELECT entity_key ek, address_base ab, any_value(json_extract_string(attributes,'$.uei')) uei
      FROM store WHERE dataset='federal:sam_entity' AND entity_key<>'' AND entity_key IS NOT NULL
        AND address_base<>'' AND address_base IS NOT NULL
      GROUP BY 1,2 HAVING count(DISTINCT json_extract_string(attributes,'$.uei'))=1""")
    con.execute(f"""CREATE OR REPLACE TABLE cmap AS
      SELECT r.record_id, r.dataset, {CANON_ID} cid
      FROM store r LEFT JOIN sam_xwalk x ON x.ek=r.entity_key AND x.ab=r.address_base""")
    d = con.execute("""WITH e AS (SELECT cid, count(DISTINCT dataset) nds FROM cmap WHERE cid NOT LIKE 'REC:%' GROUP BY 1)
      SELECT count(*) FILTER(WHERE nds>=2), count(*) FILTER(WHERE nds>=3), count(*) FILTER(WHERE nds>=4),
             count(*) FILTER(WHERE nds>=5) FROM e""").fetchone()
    # deepest entities (walk-a-business candidates)
    demo = con.execute("""WITH j AS (SELECT cid, dataset FROM cmap WHERE cid LIKE 'UEI:%'),
      e AS (SELECT cid, count(DISTINCT dataset) nds, list(DISTINCT dataset) dss FROM j GROUP BY 1)
      SELECT cid, nds, dss FROM e ORDER BY nds DESC LIMIT 5""").fetchall()
    print(f"DENSITY over full store: 2+={d[0]:,}  3+={d[1]:,}  4+={d[2]:,}  5+={d[3]:,}", flush=True)
    for cid, nds, dss in demo:
        print(f"  deep entity {cid} [{nds} sources]: {sorted(dss)}", flush=True)
    return {"rows": tot, "two": d[0], "three": d[1], "four": d[2], "five": d[3],
            "deepest": [{"cid": c, "nds": n, "sources": sorted(s)} for c, n, s in demo]}

@app.function(image=img, volumes={"/out": vol}, timeout=1800, cpu=8.0, memory=32768)
def lookup(uei: str, states: str = "ny,pa,or,fl"):
    """Resolve one UEI to its name + per-source records over the full staged store."""
    import duckdb, os
    con = duckdb.connect(); con.execute("PRAGMA threads=8"); con.execute("SET preserve_insertion_order=false")
    con.execute("PRAGMA temp_directory='/out/_dtmp'")
    st_list = [s.strip().upper() for s in states.split(",") if s.strip()]
    excl = ",".join(f"'state_sos:{s}'" for s in st_list)
    full = [f"/out/soc_{s.lower()}_sos.parquet" for s in st_list if os.path.exists(f"/out/soc_{s.lower()}_sos.parquet")]
    cols = "record_id, dataset, dataset_type, entity_name, address, attributes, entity_key, address_base"
    parts = [f"SELECT {cols} FROM read_parquet('/out/records.parquet') WHERE dataset NOT IN ({excl})"]
    parts += [f"SELECT {cols} FROM read_parquet('{p}')" for p in full]
    con.execute("CREATE OR REPLACE VIEW store AS " + " UNION ALL BY NAME ".join(parts))
    rows = con.execute(f"""SELECT dataset, dataset_type, any_value(entity_name), any_value(address), count(*)
      FROM store r WHERE json_extract_string(r.attributes,'$.uei')='{uei}'
      GROUP BY 1,2 ORDER BY 1""").fetchall()
    return {"uei": uei, "records": [{"dataset": d, "type": t, "name": n, "addr": a, "n": c} for d, t, n, a, c in rows]}

@app.local_entrypoint()
def main(states: str = "ny,pa,or", lookup_uei: str = ""):
    import json
    if lookup_uei:
        print(json.dumps(lookup.remote(uei=lookup_uei, states=states), indent=1, default=str))
    else:
        print(json.dumps(density.remote(states=states), indent=1))
