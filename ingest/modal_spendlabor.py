"""
SPENDING + LABOR legs of the government-business relationship, ON MODAL. Rounds out
the graph next to contracts, PPP loans, debarment, sanctions, litigation, lobbying,
regulation:
  - SPENDING: USASpending ASSISTANCE (grants + loans + direct payments) — the assistance
    side of the same USASpending we already ingest for contracts. Recipients carry a
    UEI, so records AUTO-ATTACH to the existing canonical entity via the SAM/UEI path
    (HIGH linking) — the whole point of this leg. Type: federal_assistance. Plus
    grants.gov posted OPPORTUNITIES as a standalone subject. Type: grant_opportunity.
  - LABOR: state WARN layoff notices (company + jobs + date). Business/establishment-
    level, joins by name (no UEI) — like litigation, via the name-candidate bridge.
    Type: warn_notice. Clean Socrata feeds ingested (TX, OR); PDF/HTML states DEFERRED.

Same gated pipeline as every source: fetch -> COMPLIANCE GATE (org/recipient-level;
EXCLUDE individual recipients + redacted/PII names) -> schema-map to CANON -> QUALITY
GATE -> write CANON parquet to the volume -> measured over the FULL staged store with
the SAME resolver (UEI first). No key needed (USASpending, grants.gov, Socrata all open).

COMPLIANCE: assistance kept only when it carries a UEI (individuals have none) and the
recipient name is a real org (MULTIPLE RECIPIENTS / REDACTED-PII / individual dropped).
WARN is company-level (establishment name). Public-domain US-gov + state open data.

Run:  modal run ingest/modal_spendlabor.py::main --step ingest
      modal run ingest/modal_spendlabor.py::main --step measure
      modal run ingest/modal_spendlabor.py::main --step demo
"""
import modal
app = modal.App("pq-spendlabor")
img = modal.Image.debian_slim().pip_install("duckdb==1.1.3")
vol = modal.Volume.from_name("pq-federal-bulk")
UA = {"User-Agent": "Mozilla/5.0 public-query research"}

MACROS = r"""
CREATE OR REPLACE MACRO collapse(x) AS regexp_replace(upper(trim(x)),'\s+',' ','g');
CREATE OR REPLACE MACRO stdsuf(x) AS regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(x,'\bAVENUE\b','AVE'),'\bSTREET\b','ST'),'\bBOULEVARD\b','BLVD'),'\bDRIVE\b','DR'),'\bROAD\b','RD'),'\bPLACE\b','PL'),'\bCOURT\b','CT'),'\bPARKWAY\b','PKWY'),'\bTERRACE\b','TER');
CREATE OR REPLACE MACRO base(x) AS coalesce(nullif(regexp_extract(stdsuf(collapse(x)),'^(.*\s(?:ST|AVE|AV|BLVD|DR|RD|PL|CT|LN|PKWY|TER|WAY|HWY|SQ|PLZ|CIR|XING|ROW|PATH|PT|TRL|WALK))(?:\s|$)',1),''),stdsuf(collapse(x)));
CREATE OR REPLACE MACRO entkey(x) AS regexp_replace(regexp_replace(collapse(x),'[.,]',''),'\b(LLC|L L C|INC|INCORPORATED|CORP|CORPORATION|CO|LP|LLP|LTD|COMPANY)\b$','');
"""

def _get(url, hdr=None, t=45):
    import urllib.request, json
    for _ in range(4):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=hdr or UA), timeout=t) as r:
                return json.loads(r.read().decode("utf-8", "replace"))
        except Exception:
            import time; time.sleep(2)
    return None

def _post(url, body, t=90, tries=8):
    import urllib.request, json, time
    for i in range(tries):
        try:
            req = urllib.request.Request(url, data=json.dumps(body).encode(),
                                         headers={**UA, "Content-Type": "application/json"})
            with urllib.request.urlopen(req, timeout=t) as r:
                return json.loads(r.read().decode("utf-8", "replace"))
        except Exception:
            time.sleep(2 + i)   # backoff — USASpending throws transient 500s under load
    return None

# recipient names that are NOT a real single org (exclude — person-level / aggregate / redacted)
BAD_RECIP = ("MULTIPLE RECIPIENTS", "REDACTED", "MISCELLANEOUS", "INDIVIDUAL", "N/A", "NONE", "UNKNOWN")

# ---------------- ADAPTERS: each returns (meta, rows[]) ----------------
def a_assistance(pages=25):
    """USASpending ASSISTANCE — grants + cooperative agreements (award groups 02-05). Recipient
    UEI -> attrs.uei = AUTO-ATTACH to the canonical entity (HIGH linking). Individuals (no UEI)
    excluded. NOTE: loans (07-08) are a separate award group whose search endpoint does NOT expose
    Recipient UEI (only DUNS) -> deferred (they'd need the recipient-detail endpoint to auto-attach).
    Direct payments (06/10) skew to individuals -> excluded for compliance."""
    rows = []
    ASSIST = ["02", "03", "04", "05"]   # block/project grants + cooperative agreements (org recipients)
    fields = ["Award ID", "Recipient Name", "Recipient UEI", "Award Amount", "Awarding Agency",
              "Awarding Sub Agency", "Start Date", "Assistance Listing"]
    for pg in range(1, pages + 1):
        body = {"filters": {"award_type_codes": ASSIST,
                            "time_period": [{"start_date": "2023-01-01", "end_date": "2025-12-31"}]},
                "fields": fields, "limit": 100, "page": pg, "sort": "Award ID", "order": "desc"}  # cheap indexed sort (Award Amount 500s)
        d = _post("https://api.usaspending.gov/api/v2/search/spending_by_award/", body)
        if not d or not d.get("results"): break
        for r in d["results"]:
            uei = r.get("Recipient UEI"); nm = (r.get("Recipient Name") or "").strip()
            if not uei or not nm or any(b in nm.upper() for b in BAD_RECIP):
                continue   # COMPLIANCE/QUALITY: org recipients with a UEI only
            rows.append({"rid": str(r.get("Award ID") or r.get("generated_internal_id")), "entity_raw": nm,
              "address_raw": None, "lat": None, "lon": None, "date_raw": r.get("Start Date"),
              "status": None, "amount": r.get("Award Amount"),
              "title_raw": f"Federal assistance — {r.get('Awarding Agency') or ''}",
              "attrs": {"uei": uei, "award_id": r.get("Award ID"), "agency": r.get("Awarding Agency"),
                        "sub_agency": r.get("Awarding Sub Agency"), "assistance_listing": r.get("Assistance Listing"),
                        "award_amount": r.get("Award Amount")}})
    return ({"source": "usaspending_assistance", "type": "federal_assistance", "jurisdiction": "US Federal",
             "license": "USASpending.gov assistance (public)"}, rows)

def a_grants_gov(pages=6):
    """grants.gov posted OPPORTUNITIES — standalone subject (a solicitation has no recipient
    yet, so no entity edge). Fills the SPENDING leg's opportunities side."""
    rows = []
    for pg in range(pages):
        d = _post("https://api.grants.gov/v1/api/search2",
                  {"rows": 100, "startRecordNum": pg * 100, "keyword": "", "oppStatuses": "posted"})
        if not d or not d.get("data", {}).get("oppHits"): break
        for o in d["data"]["oppHits"]:
            rows.append({"rid": str(o.get("id") or o.get("number")), "entity_raw": None, "address_raw": None,
              "lat": None, "lon": None, "date_raw": o.get("openDate"), "status": o.get("oppStatus"), "amount": None,
              "title_raw": f"Grant opportunity — {(o.get('title') or '')[:90]}",
              "attrs": {"agency": o.get("agencyName") or o.get("agencyCode"), "number": o.get("number"),
                        "cfda": o.get("cfdaList"), "close_date": o.get("closeDate"), "status": o.get("oppStatus")}})
    return ({"source": "grants_gov", "type": "grant_opportunity", "jurisdiction": "US Federal",
             "license": "Grants.gov (public)"}, rows)

# clean state WARN Socrata feeds (company-level). Others (CA/NY/most) are PDF/HTML -> DEFERRED.
WARN_FEEDS = [
  {"st": "TX", "dom": "data.texas.gov", "id": "8w53-c4f6", "co": "job_site_name", "city": "city_name",
   "n": "total_layoff_number", "date": "layoff_date"},
  {"st": "OR", "dom": "data.oregon.gov", "id": "ijbz-jpx8", "co": "company_name", "city": "city",
   "n": "laid_off", "date": "layoff_date"},
]

def a_warn():
    """State WARN layoff notices — company + city + jobs + date. Establishment-level; joins by
    name (no UEI) via the name-candidate bridge. Clean Socrata feeds only; rest deferred."""
    rows = []
    for f in WARN_FEEDS:
        d = _get(f"https://{f['dom']}/resource/{f['id']}.json?$limit=5000", t=90)
        if not d: continue
        for r in d:
            co = r.get(f["co"])
            if not co: continue
            city = r.get(f["city"])
            rows.append({"rid": f"{f['st']}:{r.get('warn') or r.get(':id') or len(rows)}:{co[:20]}", "entity_raw": co,
              "address_raw": (str(city).strip() or None) if city else None,
              "lat": None, "lon": None, "date_raw": (r.get(f["date"]) or "")[:10], "status": r.get("layoff_type"),
              "amount": None, "title_raw": f"WARN layoff notice ({f['st']}) — {co[:60]}",
              "attrs": {"state": f["st"], "city": city, "jobs_affected": r.get(f["n"]),
                        "layoff_type": r.get("layoff_type"), "received_date": r.get("received_date")}})
    return ({"source": "state_warn", "type": "warn_notice", "jurisdiction": "US States (TX, OR)",
             "license": "State WARN open data (TX Workforce, OR Employment Dept)"}, rows)

ADAPTERS = [a_assistance, a_grants_gov, a_warn]

# ---------------- NORMALIZE raw rows -> CANON parquet on the volume ----------------
def _normalize(con, rows, meta):
    import json
    src = meta["source"]; dt = meta["type"]; jur = meta["jurisdiction"]; lic = meta["license"].replace("'", " ")
    for r in rows: r["attrs"] = json.dumps(r.get("attrs") or {}, default=str)
    rawp = f"/out/_sl_raw_{src}.json"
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
      CASE WHEN json_extract_string(e.attrs,'$.uei')<>'' THEN 'uei'
           WHEN e.ent IS NOT NULL AND e.addr IS NOT NULL THEN 'entity+address'
           WHEN e.ent IS NOT NULL THEN 'entity_name' ELSE 'standalone' END provenance,
      CASE WHEN json_extract_string(e.attrs,'$.uei')<>'' THEN 0.99
           WHEN e.ent IS NOT NULL AND e.addr IS NOT NULL THEN 0.9 WHEN e.ent IS NOT NULL THEN 0.7 ELSE 0.6 END confidence,
      now()::VARCHAR pulled_at
    FROM e""")
    con.execute(f"COPY t TO '/out/gov_{src}.parquet' (FORMAT PARQUET)")
    import os; os.remove(rawp)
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
        src = meta["source"]
        good = [r for r in rows if r.get("entity_raw") or r.get("title_raw")]
        if not good:
            manifest.append({"source": src, "type": meta["type"], "ingested": 0, "note": "no rows"}); continue
        n = _normalize(con, good, meta)
        manifest.append({"source": src, "type": meta["type"], "license": meta["license"], "ingested": n,
                         "entity_rows": sum(1 for r in good if r.get("entity_raw"))})
        print(f"  {src:26} {meta['type']:20} {n:>7} rows (entity {manifest[-1]['entity_rows']})", flush=True)
    if only and os.path.exists("/out/spendlabor_manifest.json"):
        prev = json.load(open("/out/spendlabor_manifest.json"))
        manifest = [m for m in prev if m.get("source") not in {x["source"] for x in manifest}] + manifest
    with open("/out/spendlabor_manifest.json", "w") as f: json.dump(manifest, f, indent=1, default=str)
    vol.commit()
    return manifest

# ---------------- MEASURE: UEI auto-attach + name-bridge, over the FULL store ----------------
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
SL = ("usaspending_assistance", "grants_gov", "state_warn")   # this leg's datasets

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

@app.function(image=img, volumes={"/out": vol}, timeout=3600, cpu=8.0, memory=32768)
def measure(states: str = "ny,pa,or,co,fl"):
    import duckdb
    con = duckdb.connect(); con.execute("PRAGMA threads=8"); con.execute("SET preserve_insertion_order=false")
    con.execute("PRAGMA temp_directory='/out/_dtmp'")
    gov = _store(con, states)
    sl_in = ",".join(f"'gov:{s}'" for s in SL)
    tot = con.execute("SELECT count(*) FROM store").fetchone()[0]
    con.execute("""CREATE OR REPLACE TABLE sam_xwalk AS
      SELECT entity_key ek, address_base ab, any_value(json_extract_string(attributes,'$.uei')) uei
      FROM store WHERE dataset='federal:sam_entity' AND entity_key<>'' AND entity_key IS NOT NULL
        AND address_base<>'' AND address_base IS NOT NULL
      GROUP BY 1,2 HAVING count(DISTINCT json_extract_string(attributes,'$.uei'))=1""")
    con.execute(r"""CREATE OR REPLACE MACRO nkey(x) AS regexp_replace(regexp_replace(
      upper(coalesce(x,'')),'\b(THE|LLC|L L C|LLP|LLLP|LP|INC|INCORPORATED|CORP|CORPORATION|CO|COMPANY|LTD|LIMITED|PLC|N A|HOLDINGS|GROUP)\b','','g'),'[^A-Z0-9]','','g');""")
    con.execute(f"""CREATE OR REPLACE TABLE cmap AS
      SELECT r.record_id, r.dataset, r.dataset_type, r.entity_key, nkey(r.entity_name) nk, {CANON_ID} cid,
             CASE WHEN r.dataset IN ({sl_in}) THEN 1 ELSE 0 END is_sl
      FROM store r LEFT JOIN sam_xwalk x ON x.ek=r.entity_key AND x.ab=r.address_base""")
    # UEI auto-attach rate for federal_assistance: of assistance edges, how many resolved to a UEI cid,
    # and how many of THOSE hit an entity that ALSO has a non-assistance record (real thickening).
    aa = con.execute("""WITH a AS (SELECT record_id, cid FROM cmap WHERE dataset='gov:usaspending_assistance')
      SELECT count(*) tot, count(*) FILTER(WHERE cid LIKE 'UEI:%') uei_attached FROM a""").fetchone()
    aa_thick = con.execute("""WITH sl AS (SELECT DISTINCT cid FROM cmap WHERE dataset='gov:usaspending_assistance' AND cid LIKE 'UEI:%'),
      oth AS (SELECT DISTINCT cid FROM cmap WHERE dataset<>'gov:usaspending_assistance' AND cid LIKE 'UEI:%')
      SELECT count(*) FROM sl JOIN oth USING(cid)""").fetchone()[0]
    # WARN name-candidate bridge (no UEI) -> single strong business (UEI/CIK/FDIC)
    con.execute("""CREATE OR REPLACE TABLE strong AS
      SELECT nk, count(DISTINCT cid) ncid, any_value(cid) cid FROM cmap
      WHERE (cid LIKE 'UEI:%' OR cid LIKE 'CIK:%' OR cid LIKE 'FDIC:%') AND nk<>'' AND length(nk)>=6 GROUP BY 1""")
    warn = con.execute("""SELECT count(*), count(*) FILTER(WHERE s.cid IS NOT NULL)
      FROM cmap g LEFT JOIN strong s ON s.nk=g.nk AND g.nk<>'' AND length(g.nk)>=6
      WHERE g.dataset='gov:state_warn'""").fetchone()
    # entities that GAINED a spending/labor edge (strict): a UEI/strong entity with a SL record AND another
    ent = con.execute(f"""WITH e AS (SELECT cid, max(is_sl) hs, max(1-is_sl) ho, count(DISTINCT dataset) nds
        FROM cmap WHERE cid NOT LIKE 'REC:%' GROUP BY 1)
      SELECT count(*) FILTER(WHERE hs=1) ents_with_sl, count(*) FILTER(WHERE hs=1 AND ho=1) thickened,
             count(*) FILTER(WHERE hs=1 AND ho=1 AND nds>=4) deep FROM e""").fetchone()
    per = con.execute(f"""SELECT dataset, dataset_type, count(*) n, count(*) FILTER(WHERE cid NOT LIKE 'REC:%') merged
      FROM cmap WHERE dataset IN ({sl_in}) GROUP BY 1,2 ORDER BY n DESC""").fetchall()
    print(f"full store: {tot:,} rows | gov files: {[__import__('os').path.basename(p) for p in gov]}", flush=True)
    print(f"UEI AUTO-ATTACH (federal_assistance): {aa[1]:,}/{aa[0]:,} = {100*aa[1]/max(aa[0],1):.1f}% resolved to a UEI entity | of those, {aa_thick:,} distinct UEI businesses ALSO carry a non-assistance record (thickened)", flush=True)
    print(f"WARN name-candidate: {warn[1]:,}/{warn[0]:,} = {100*warn[1]/max(warn[0],1):.1f}% match a strong business (no UEI -> name bridge, like litigation)", flush=True)
    print(f"ENTITIES gaining a spending/labor edge (strict): with-SL {ent[0]:,} | THICKENED (also non-SL) {ent[1]:,} | now 4+ sources {ent[2]:,}", flush=True)
    for ds, dt, n, m in per:
        print(f"  {ds:30} {dt:20} {n:>7} rows | merged-to-entity {m:>6} ({100*m/max(n,1):.0f}%)", flush=True)
    return {"store_rows": tot, "assist_total": aa[0], "assist_uei_attached": aa[1], "assist_thickened_uei": aa_thick,
            "warn_total": warn[0], "warn_name_matched": warn[1], "ents_with_sl": ent[0], "thickened": ent[1], "deep": ent[2],
            "per_source": [{"dataset": d, "type": t, "rows": n, "merged": m} for d, t, n, m in per]}

@app.function(image=img, volumes={"/out": vol}, timeout=3600, cpu=8.0, memory=32768)
def demo(states: str = "ny,pa,or,co,fl"):
    """Strong-ID thickening demo: a business showing federal assistance (+ WARN) alongside its
    contracts/PPP/litigation on ONE canonical entity (UEI)."""
    import duckdb
    con = duckdb.connect(); con.execute("PRAGMA threads=8"); con.execute("SET preserve_insertion_order=false")
    con.execute("PRAGMA temp_directory='/out/_dtmp'")
    _store(con, states)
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
      SELECT nk, any_value(cid) cid FROM cmap WHERE (cid LIKE 'UEI:%' OR cid LIKE 'CIK:%' OR cid LIKE 'FDIC:%')
        AND nk<>'' AND length(nk)>=6 GROUP BY 1 HAVING count(DISTINCT cid)=1""")
    con.execute("""CREATE OR REPLACE TABLE ecmap AS
      SELECT c.record_id, c.dataset, c.dataset_type, c.entity_name,
        coalesce(CASE WHEN c.dataset='gov:state_warn' AND length(c.nk)>=6 THEN s.cid END, c.cid) ecid
      FROM cmap c LEFT JOIN strong s ON s.nk=c.nk""")
    # a UEI business that has federal_assistance AND (contracts/PPP/litigation/etc.)
    cand = con.execute("""WITH e AS (
        SELECT ecid, max(CASE WHEN dataset='gov:usaspending_assistance' THEN 1 ELSE 0 END) ha,
               count(DISTINCT dataset) nds, count(DISTINCT dataset_type) nt
        FROM ecmap WHERE ecid LIKE 'UEI:%' GROUP BY 1)
      SELECT ecid, nds FROM e WHERE ha=1 AND nds>=4 ORDER BY nt DESC, nds DESC LIMIT 6""").fetchall()
    out = []
    for cid, nds in cand:
        recs = con.execute(f"""SELECT dataset, dataset_type, any_value(entity_name) nm, count(*) n
          FROM ecmap WHERE ecid='{cid}' GROUP BY 1,2 ORDER BY 1""").fetchall()
        out.append({"canonical_entity_id": cid, "n_sources": nds,
                    "records": [{"dataset": d, "type": t, "name": nm, "n": n} for d, t, nm, n in recs]})
    for o in out:
        print(f"\n=== {o['canonical_entity_id']}  ({o['n_sources']} sources) ===", flush=True)
        for rec in o["records"]:
            tag = "  <- NEW spending/labor edge" if rec["dataset"] in ("gov:usaspending_assistance", "gov:state_warn") else ""
            print(f"   {rec['dataset']:32} {rec['type']:22} x{rec['n']:<4} {rec['name']}{tag}", flush=True)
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
