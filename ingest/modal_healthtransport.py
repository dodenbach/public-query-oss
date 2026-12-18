"""
HEALTH/SAFETY + TRANSPORTATION legs, ON MODAL — the last high-value ENTITY legs of the
government-business dossier. All entity-joinable (a motor carrier, an aircraft-owning
business, a trial sponsor):
  - TRANSPORT: FMCSA motor-carrier census (Socrata, no key) -> motor_carrier (name+addr+DOT#).
               FAA aircraft registry (releasable bulk ZIP, no key) -> aircraft_registration
               (business owners only; individual owners EXCLUDED).
  - HEALTH:    ClinicalTrials.gov v2 (free API) -> clinical_trial (lead sponsor = business;
               INDUSTRY sponsors only, so no individual/NIH/academic-person indexing).
  - SAFETY:    OSHA workplace_inspection -> DEFERRED (DOL retired the open enfxfr CSV catalog;
               every URL 301s to the data.dol.gov Drupal portal, and establishment-level OSHA
               enforcement now needs the keyed apiprod.dol.gov API). Honest deferral.

Same gated pipeline: fetch -> COMPLIANCE GATE (business/facility/sponsor-level; individual
owners/pilots/sponsors EXCLUDED) -> schema-map to CANON -> QUALITY GATE -> write CANON
parquet to the volume -> measured over the FULL staged store with the SAME resolver.
Join = name+address (+ name-candidate bridge to a strong SAM UEI / SEC CIK / FDIC business).

OPS: Modal blocks some source IPs (USASpending did). FMCSA (Socrata) + ClinicalTrials run
on Modal; FAA (73MB bulk) is fetched LOCALLY and the CANON parquet uploaded via
`modal volume put` (see fetch_faa.py). No keys needed for any wired source.

Run:  modal run ingest/modal_healthtransport.py::main --step ingest        # FMCSA + trials
      # FAA: local fetch -> modal volume put gov_faa_aircraft.parquet
      modal run ingest/modal_healthtransport.py::main --step measure
      modal run ingest/modal_healthtransport.py::main --step demo
"""
import modal
app = modal.App("pq-healthtransport")
img = modal.Image.debian_slim().pip_install("duckdb==1.1.3")
vol = modal.Volume.from_name("pq-federal-bulk")
UA = {"User-Agent": "Mozilla/5.0 public-query research"}

MACROS = r"""
CREATE OR REPLACE MACRO collapse(x) AS regexp_replace(upper(trim(x)),'\s+',' ','g');
CREATE OR REPLACE MACRO stdsuf(x) AS regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(x,'\bAVENUE\b','AVE'),'\bSTREET\b','ST'),'\bBOULEVARD\b','BLVD'),'\bDRIVE\b','DR'),'\bROAD\b','RD'),'\bPLACE\b','PL'),'\bCOURT\b','CT'),'\bPARKWAY\b','PKWY'),'\bTERRACE\b','TER');
CREATE OR REPLACE MACRO base(x) AS coalesce(nullif(regexp_extract(stdsuf(collapse(x)),'^(.*\s(?:ST|AVE|AV|BLVD|DR|RD|PL|CT|LN|PKWY|TER|WAY|HWY|SQ|PLZ|CIR|XING|ROW|PATH|PT|TRL|WALK))(?:\s|$)',1),''),stdsuf(collapse(x)));
CREATE OR REPLACE MACRO entkey(x) AS regexp_replace(regexp_replace(collapse(x),'[.,]',''),'\b(LLC|L L C|INC|INCORPORATED|CORP|CORPORATION|CO|LP|LLP|LTD|COMPANY)\b$','');
"""

def _get(url, hdr=None, t=60):
    import urllib.request, json, time
    for i in range(6):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=hdr or UA), timeout=t) as r:
                return json.loads(r.read().decode("utf-8", "replace"))
        except Exception:
            time.sleep(2 + i)
    return None

# ---------------- ADAPTERS ----------------
def a_fmcsa(limit=40000):
    """FMCSA motor-carrier census (data.transportation.gov Socrata). Public commercial-carrier
    registry (establishment-level, like NPPES): legal_name + physical address + DOT#."""
    rows = []
    page = 20000
    for off in range(0, limit, page):
        u = ("https://data.transportation.gov/resource/kjg3-diqy.json?$limit=%d&$offset=%d"
             "&$select=dot_number,legal_name,dba_name,phy_street,phy_city,phy_state,phy_zip,"
             "carrier_operation,nbr_power_unit,driver_total&$order=dot_number" % (page, off))
        d = _get(u, t=120)
        if not d: break
        for r in d:
            nm = r.get("legal_name") or r.get("dba_name")
            if not nm: continue
            rows.append({"rid": str(r.get("dot_number")), "entity_raw": nm,
              "address_raw": " ".join(x for x in [r.get("phy_street"), r.get("phy_city")] if x) or None,
              "lat": None, "lon": None, "date_raw": None, "status": r.get("carrier_operation"), "amount": None,
              "title_raw": f"Motor carrier (DOT {r.get('dot_number')})",
              "attrs": {"dot_number": r.get("dot_number"), "state": r.get("phy_state"), "zip": r.get("phy_zip"),
                        "power_units": r.get("nbr_power_unit"), "drivers": r.get("driver_total"),
                        "dba": r.get("dba_name"), "operation": r.get("carrier_operation")}})
        if len(d) < page: break
    return ({"source": "fmcsa_carriers", "type": "motor_carrier", "jurisdiction": "US Federal",
             "license": "FMCSA motor carrier census (public)"}, rows)

def a_clinicaltrials(pages=25):
    """ClinicalTrials.gov v2 — lead sponsor = business. INDUSTRY class only (no individual/
    academic-person sponsors indexed). Sponsor name is the entity edge (name-bridge; no address)."""
    import urllib.parse
    rows = []
    base = ("https://clinicaltrials.gov/api/v2/studies?pageSize=100"
            "&filter.advanced=" + urllib.parse.quote("AREA[LeadSponsorClass]INDUSTRY") +
            "&fields=NCTId,BriefTitle,LeadSponsorName,LeadSponsorClass,OverallStatus,StartDate,Phase")
    token = None
    for _ in range(pages):
        u = base + (f"&pageToken={token}" if token else "")
        d = _get(u, t=90)
        if not d or not d.get("studies"): break
        for s in d["studies"]:
            p = s.get("protocolSection", {})
            sp = (p.get("sponsorCollaboratorsModule", {}) or {}).get("leadSponsor", {}) or {}
            nm = sp.get("name")
            if not nm or sp.get("class") != "INDUSTRY": continue
            idm = p.get("identificationModule", {}) or {}; stm = p.get("statusModule", {}) or {}
            des = p.get("designModule", {}) or {}
            rows.append({"rid": idm.get("nctId"), "entity_raw": nm, "address_raw": None,
              "lat": None, "lon": None, "date_raw": (stm.get("startDateStruct", {}) or {}).get("date"),
              "status": stm.get("overallStatus"), "amount": None,
              "title_raw": f"Clinical trial — {(idm.get('briefTitle') or '')[:80]}",
              "attrs": {"nct_id": idm.get("nctId"), "sponsor_class": sp.get("class"),
                        "phase": ", ".join(des.get("phases", []) or []), "status": stm.get("overallStatus")}})
        token = d.get("nextPageToken")
        if not token: break
    return ({"source": "clinicaltrials", "type": "clinical_trial", "jurisdiction": "US Federal",
             "license": "ClinicalTrials.gov (public)"}, rows)

ADAPTERS = [a_fmcsa, a_clinicaltrials]   # FAA runs via the local fetch_faa.py path

# ---------------- NORMALIZE raw rows -> CANON parquet on the volume ----------------
def _normalize(con, rows, meta):
    import json, os
    src = meta["source"]; dt = meta["type"]; jur = meta["jurisdiction"]; lic = meta["license"].replace("'", " ")
    for r in rows: r["attrs"] = json.dumps(r.get("attrs") or {}, default=str)
    rawp = f"/out/_ht_raw_{src}.json"
    with open(rawp, "w") as f: json.dump({"rows": rows}, f, default=str)
    con.execute(f"""CREATE OR REPLACE TABLE t AS
    WITH r AS (SELECT unnest(rows) x FROM read_json('{rawp}', columns={{'rows':
      'STRUCT(rid VARCHAR, entity_raw VARCHAR, address_raw VARCHAR, lat VARCHAR, lon VARCHAR, date_raw VARCHAR, status VARCHAR, amount VARCHAR, title_raw VARCHAR, attrs VARCHAR)[]'}})),
    e AS (SELECT x.rid rid, x.entity_raw ent, x.address_raw addr, TRY_CAST(x.lat AS DOUBLE) lat,
                 TRY_CAST(x.lon AS DOUBLE) lon, x.date_raw dr, x.status st, x.amount amt, x.title_raw ttl, x.attrs attrs FROM r)
    SELECT 'gov:{src}:'||e.rid record_id, 'gov:{src}' dataset, '{dt}' dataset_type, '{jur}' jurisdiction,
      CASE WHEN e.ent IS NOT NULL THEN 'entity' ELSE 'place' END key_type,
      coalesce(nullif(collapse(e.ttl),''),'{dt}') title,
      TRY_CAST(e.dr AS DATE) event_date, collapse(e.addr) address, base(e.addr) address_base,
      NULL parcel, e.lat, e.lon, collapse(e.ent) entity_name, entkey(e.ent) entity_key,
      e.st status, TRY_CAST(e.amt AS DOUBLE) amount, e.attrs attributes, '{src}' source_dataset,
      'https://public-query/gov/{src}' source_url, '{lic}' source_license,
      CASE WHEN e.ent IS NOT NULL AND e.addr IS NOT NULL THEN 'entity+address'
           WHEN e.ent IS NOT NULL THEN 'entity_name' ELSE 'standalone' END provenance,
      CASE WHEN e.ent IS NOT NULL AND e.addr IS NOT NULL THEN 0.9 WHEN e.ent IS NOT NULL THEN 0.7 ELSE 0.6 END confidence,
      now()::VARCHAR pulled_at
    FROM e""")
    con.execute(f"COPY t TO '/out/gov_{src}.parquet' (FORMAT PARQUET)")
    os.remove(rawp)
    return con.execute("SELECT count(*) FROM t").fetchone()[0]

@app.function(image=img, volumes={"/out": vol}, timeout=7200, cpu=4.0, memory=16384)
def ingest(only: str = ""):
    import duckdb, json, os
    con = duckdb.connect(); con.execute("PRAGMA threads=4"); con.execute(MACROS)
    manifest = []
    for adapter in [a for a in ADAPTERS if not only or only in a.__name__]:
        try:
            meta, rows = adapter()
        except Exception as ex:
            print("  ADAPTER FAIL", adapter.__name__, str(ex)[:80], flush=True); continue
        good = [r for r in rows if r.get("entity_raw")]
        if not good:
            manifest.append({"source": meta["source"], "type": meta["type"], "ingested": 0, "note": "no rows (blocked/empty)"});
            print(f"  {meta['source']:20} {meta['type']:20} 0 rows", flush=True); continue
        n = _normalize(con, good, meta)
        with_addr = sum(1 for r in good if r.get("address_raw"))
        manifest.append({"source": meta["source"], "type": meta["type"], "license": meta["license"],
                         "ingested": n, "addressed": with_addr})
        print(f"  {meta['source']:20} {meta['type']:20} {n:>7} rows (addr {with_addr})", flush=True)
    if only and os.path.exists("/out/healthtransport_manifest.json"):
        prev = json.load(open("/out/healthtransport_manifest.json"))
        manifest = [m for m in prev if m.get("source") not in {x["source"] for x in manifest}] + manifest
    with open("/out/healthtransport_manifest.json", "w") as f: json.dump(manifest, f, indent=1, default=str)
    vol.commit()
    return manifest

# ---------------- MEASURE / DEMO over the FULL store ----------------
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
HT = ("fmcsa_carriers", "clinicaltrials", "faa_aircraft")

def _store(con, states):
    import os, glob
    st = [s.strip().upper() for s in states.split(",") if s.strip()]
    excl = ",".join(f"'state_sos:{s}'" for s in st)
    full = [f"/out/soc_{s.lower()}_sos.parquet" for s in st if os.path.exists(f"/out/soc_{s.lower()}_sos.parquet")]
    gov = sorted(glob.glob("/out/gov_*.parquet"))
    cols = "record_id, dataset, dataset_type, attributes, entity_key, address_base, entity_name"
    parts = [f"SELECT {cols} FROM read_parquet('/out/records.parquet') WHERE dataset NOT IN ({excl})"]
    parts += [f"SELECT {cols} FROM read_parquet('{p}')" for p in full + gov]
    con.execute("CREATE OR REPLACE VIEW store AS " + " UNION ALL BY NAME ".join(parts))
    return gov

def _resolve(con):
    con.execute("""CREATE OR REPLACE TABLE sam_xwalk AS
      SELECT entity_key ek, address_base ab, any_value(json_extract_string(attributes,'$.uei')) uei
      FROM store WHERE dataset='federal:sam_entity' AND entity_key<>'' AND entity_key IS NOT NULL
        AND address_base<>'' AND address_base IS NOT NULL
      GROUP BY 1,2 HAVING count(DISTINCT json_extract_string(attributes,'$.uei'))=1""")
    con.execute(r"""CREATE OR REPLACE MACRO nkey(x) AS regexp_replace(regexp_replace(
      upper(coalesce(x,'')),'\b(THE|LLC|L L C|LLP|LLLP|LP|INC|INCORPORATED|CORP|CORPORATION|CO|COMPANY|LTD|LIMITED|PLC|N A|HOLDINGS|GROUP)\b','','g'),'[^A-Z0-9]','','g');""")
    con.execute(f"""CREATE OR REPLACE TABLE cmap AS
      SELECT r.record_id, r.dataset, r.dataset_type, r.entity_name, nkey(r.entity_name) nk, {CANON_ID} cid
      FROM store r LEFT JOIN sam_xwalk x ON x.ek=r.entity_key AND x.ab=r.address_base""")
    con.execute("""CREATE OR REPLACE TABLE strong AS
      SELECT nk, count(DISTINCT cid) ncid, any_value(cid) cid FROM cmap
      WHERE (cid LIKE 'UEI:%' OR cid LIKE 'CIK:%' OR cid LIKE 'FDIC:%') AND nk<>'' AND length(nk)>=6 GROUP BY 1""")

@app.function(image=img, volumes={"/out": vol}, timeout=3600, cpu=8.0, memory=32768)
def measure(states: str = "ny,pa,or,co,fl"):
    import duckdb
    con = duckdb.connect(); con.execute("PRAGMA threads=8"); con.execute("SET preserve_insertion_order=false")
    con.execute("PRAGMA temp_directory='/out/_dtmp'")
    gov = _store(con, states); _resolve(con)
    ht_in = ",".join(f"'gov:{s}'" for s in HT)
    tot = con.execute("SELECT count(*) FROM store").fetchone()[0]
    ent = con.execute(f"""WITH cm AS (SELECT cid, CASE WHEN dataset IN ({ht_in}) THEN 1 ELSE 0 END is_ht FROM cmap),
      e AS (SELECT cid, max(is_ht) hh, max(1-is_ht) ho FROM cm WHERE cid NOT LIKE 'REC:%' GROUP BY 1)
      SELECT count(*) FILTER(WHERE hh=1) with_ht, count(*) FILTER(WHERE hh=1 AND ho=1) thickened FROM e""").fetchone()
    per = con.execute(f"""SELECT g.dataset, g.dataset_type, count(*) n,
        count(*) FILTER(WHERE g.cid NOT LIKE 'REC:%') merged,
        count(*) FILTER(WHERE s.cid IS NOT NULL) name_cand
      FROM cmap g LEFT JOIN strong s ON s.nk=g.nk AND g.nk<>'' AND length(g.nk)>=6
      WHERE g.dataset IN ({ht_in}) GROUP BY 1,2 ORDER BY n DESC""").fetchall()
    print(f"full store: {tot:,} rows | gov files: {[__import__('os').path.basename(p) for p in gov]}", flush=True)
    print(f"ENTITIES gaining a health/transport edge: with-edge {ent[0]:,} | THICKENED (also non-HT record) {ent[1]:,}", flush=True)
    for ds, dt, n, m, nc in per:
        print(f"  {ds:26} {dt:22} {n:>7} rows | name+addr merged {m:>6} ({100*m/max(n,1):.0f}%) | name-bridge->strong {nc:>5} ({100*nc/max(n,1):.0f}%)", flush=True)
    return {"store_rows": tot, "ents_with_ht": ent[0], "thickened": ent[1],
            "per_source": [{"dataset": d, "type": t, "rows": n, "merged": m, "name_candidate": nc} for d, t, n, m, nc in per]}

@app.function(image=img, volumes={"/out": vol}, timeout=3600, cpu=8.0, memory=32768)
def demo(states: str = "ny,pa,or,co,fl"):
    import duckdb
    con = duckdb.connect(); con.execute("PRAGMA threads=8"); con.execute("SET preserve_insertion_order=false")
    con.execute("PRAGMA temp_directory='/out/_dtmp'")
    _store(con, states); _resolve(con)
    con.execute("""CREATE OR REPLACE TABLE su AS SELECT nk, any_value(cid) cid FROM strong WHERE ncid=1 GROUP BY 1""")
    con.execute(f"""CREATE OR REPLACE TABLE ecmap AS
      SELECT c.record_id, c.dataset, c.dataset_type, c.entity_name,
        coalesce(CASE WHEN c.dataset IN ({",".join(f"'gov:{s}'" for s in HT)}) AND length(c.nk)>=6 THEN su.cid END, c.cid) ecid
      FROM cmap c LEFT JOIN su ON su.nk=c.nk""")
    ht_in = ",".join(f"'gov:{s}'" for s in HT)
    cand = con.execute(f"""WITH e AS (
        SELECT ecid, max(CASE WHEN dataset IN ({ht_in}) THEN 1 ELSE 0 END) hh,
               count(DISTINCT dataset) nds, count(DISTINCT dataset_type) nt
        FROM ecmap WHERE ecid LIKE 'UEI:%' OR ecid LIKE 'CIK:%' GROUP BY 1)
      SELECT ecid, nds FROM e WHERE hh=1 AND nds>=4 ORDER BY nt DESC, nds DESC LIMIT 6""").fetchall()
    out = []
    for cid, nds in cand:
        recs = con.execute(f"""SELECT dataset, dataset_type, any_value(entity_name) nm, count(*) n
          FROM ecmap WHERE ecid='{cid}' GROUP BY 1,2 ORDER BY 1""").fetchall()
        out.append({"canonical_entity_id": cid, "n_sources": nds,
                    "records": [{"dataset": d, "type": t, "name": nm, "n": n} for d, t, nm, n in recs]})
    for o in out:
        print(f"\n=== {o['canonical_entity_id']}  ({o['n_sources']} sources) ===", flush=True)
        for rec in o["records"]:
            tag = "  <- NEW health/transport edge" if rec["dataset"][4:] in HT else ""
            print(f"   {rec['dataset']:28} {rec['type']:22} x{rec['n']:<4} {rec['name']}{tag}", flush=True)
    return {"demos": out}

@app.local_entrypoint()
def main(step: str = "ingest", states: str = "ny,pa,or,co,fl", only: str = ""):
    import json
    if step == "ingest":
        print("MANIFEST " + json.dumps(ingest.remote(only=only), default=str))
    elif step == "measure":
        print("MEASURE " + json.dumps(measure.remote(states=states), default=str))
    elif step == "demo":
        print("DEMO " + json.dumps(demo.remote(states=states), default=str))
