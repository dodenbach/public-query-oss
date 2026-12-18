"""
KEY-GATED entity gaps to COMPLETE the business subject, ON MODAL. All keys read BY NAME
from the Modal Secret `pubquery-keys` (never hardcoded/logged):
  - USPTO_API_KEY  -> USPTO Open Data Portal (api.uspto.gov): PATENT applicants (assignee =
                     business) -> new type patent_trademark. Individual inventors EXCLUDED
                     (business-token filter on the applicant; inventorBag never indexed).
                     Trademarks: the ODP trademark search is NOT on api.uspto.gov (403 route);
                     it needs TSDR -> deferred sub-gap.
  - LDA_API_KEY    -> Senate LDA with Authorization: Token -> DEEPEN lobbying_disclosure past
                     the anonymous rate-limit (was 50; now full paging).
  - FMCSA_WEBKEY   -> QCMobile -> ENRICH existing motor_carrier records with safetyRating /
                     allowedToOperate (not a new type; bounded sample of DOT#s).
  - DOL_API_KEY    -> OSHA workplace_inspection: key is VALID (v4/datasets catalog works) but
                     the v4/get/agencies/{agency}/{endpoint} data route returns a universal 500
                     ("ensure the agency name in the URL path is correct") for EVERY agency incl.
                     the documented WHD/whisard example -> endpoint malfunctioning this pass ->
                     DEFERRED (key-valid, endpoint-erroring), reported honestly.

Same gated pipeline; CANON parquet to the volume; measured over the FULL staged store.
Person-level excluded at the adapter. Keys via `pubquery-keys`.

Run: modal run ingest/modal_keyed.py::main --step patents
     modal run ingest/modal_keyed.py::main --step lobbying
     modal run ingest/modal_keyed.py::main --step fmcsa_enrich
     modal run ingest/modal_keyed.py::main --step measure
     modal run ingest/modal_keyed.py::main --step demo
"""
import modal
app = modal.App("pq-keyed")
img = (modal.Image.debian_slim().pip_install("duckdb==1.1.3")
       .add_local_dir(os.environ.get("PQ_SERVER_DIR", "server"),
                      remote_path="/root/server", ignore=["__pycache__", "*.pyc"]))
vol = modal.Volume.from_name("pq-federal-bulk")
SEC = modal.Secret.from_name("pubquery-keys")
UA = {"User-Agent": "Mozilla/5.0 public-query research"}

MACROS = r"""
CREATE OR REPLACE MACRO collapse(x) AS regexp_replace(upper(trim(x)),'\s+',' ','g');
CREATE OR REPLACE MACRO stdsuf(x) AS regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(x,'\bAVENUE\b','AVE'),'\bSTREET\b','ST'),'\bBOULEVARD\b','BLVD'),'\bDRIVE\b','DR'),'\bROAD\b','RD'),'\bPLACE\b','PL'),'\bCOURT\b','CT'),'\bPARKWAY\b','PKWY'),'\bTERRACE\b','TER');
CREATE OR REPLACE MACRO base(x) AS coalesce(nullif(regexp_extract(stdsuf(collapse(x)),'^(.*\s(?:ST|AVE|AV|BLVD|DR|RD|PL|CT|LN|PKWY|TER|WAY|HWY|SQ|PLZ|CIR|XING|ROW|PATH|PT|TRL|WALK))(?:\s|$)',1),''),stdsuf(collapse(x)));
CREATE OR REPLACE MACRO entkey(x) AS regexp_replace(regexp_replace(collapse(x),'[.,]',''),'\b(LLC|L L C|INC|INCORPORATED|CORP|CORPORATION|CO|LP|LLP|LTD|COMPANY)\b$','');
"""
BIZ = (r"\b(LLC|L\.?L\.?C\.?|INC|INCORPORATED|CORP|CORPORATION|COMPANY|CO\b|LP|LLP|LTD|LIMITED|"
       r"PLC|GMBH|AG|SA\b|NV|BV|KK|LTDA|PTY|TRUST|BANK|HOLDINGS?|GROUP|PARTNERS?|LABORATORIES|"
       r"TECHNOLOGIES|TECH|SYSTEMS|PHARMACEUTICALS?|PHARMA|BIOSCIENCES?|THERAPEUTICS|SEMICONDUCTOR|"
       r"ELECTRONICS|INDUSTRIES|MANUFACTURING|MEDICAL|DEVICES?|MOTORS?|ENERGY|SOLUTIONS|"
       r"UNIVERSITY|INSTITUTE|FOUNDATION|RESEARCH|SCIENCES?|WINDOWARE|MATERIALS|NETWORKS?)\b")

def _is_biz(name):
    import re
    return bool(name) and bool(re.search(BIZ, name.upper()))

def _getj(url, headers=None, t=60, tries=5):
    import urllib.request, json, time
    for i in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={**UA, **(headers or {})}), timeout=t) as r:
                return json.loads(r.read().decode("utf-8", "replace"))
        except Exception:
            time.sleep(2 + i)
    return None

# ---------------- ADAPTERS ----------------
def a_patents(pages=70):
    """USPTO ODP patent applicants (assignee-applicants = businesses). Individual inventors
    are in inventorBag and are NEVER indexed; only BUSINESS applicants are kept as edges."""
    import os, urllib.parse
    key = os.environ.get("USPTO_API_KEY")
    if not key: return ({"source": "uspto_patents", "type": "patent_trademark", "jurisdiction": "US Federal",
                         "license": "USPTO Open Data Portal (public)"}, [])
    rows = []; seen = set()
    q = urllib.parse.quote("applicationMetaData.applicationTypeCode:UTL")
    for pg in range(pages):
        d = _getj(f"https://api.uspto.gov/api/v1/patent/applications/search?q={q}&rows=100&offset={pg*100}",
                  headers={"X-API-KEY": key})
        if not d or not d.get("patentFileWrapperDataBag"): break
        for w in d["patentFileWrapperDataBag"]:
            meta = w.get("applicationMetaData", {}) or {}
            for ap in (meta.get("applicantBag") or []):
                nm = ap.get("applicantNameText")
                if not _is_biz(nm): continue     # BUSINESS applicants only; individuals dropped
                addr = (ap.get("correspondenceAddressBag") or [{}])[0]
                city = addr.get("cityName"); st = addr.get("geographicRegionCode") or addr.get("geographicRegionName")
                aid = w.get("applicationNumberText")
                rk = (nm, aid)
                if rk in seen: continue
                seen.add(rk)
                rows.append({"rid": f"{aid}:{len(rows)}", "entity_raw": nm,
                  "address_raw": " ".join(x for x in [city] if x) or None,
                  "lat": None, "lon": None, "date_raw": meta.get("filingDate"), "status": meta.get("applicationStatusDescriptionText"),
                  "amount": None, "title_raw": f"Patent — {(meta.get('inventionTitle') or '')[:80]}",
                  "attrs": {"application_number": aid, "state": st, "country": addr.get("countryCode"),
                            "filing_date": meta.get("filingDate"), "status": meta.get("applicationStatusDescriptionText"),
                            "ip_kind": "patent"}})
    return ({"source": "uspto_patents", "type": "patent_trademark", "jurisdiction": "US Federal",
             "license": "USPTO Open Data Portal (public)"}, rows)

def a_lobbying_deep(pages=80):
    """Senate LDA WITH key (Authorization: Token) -> page past the anonymous rate-limit.
    registrant (name+address) + client (name). Lobbyist persons never indexed."""
    import os, re, time
    key = os.environ.get("LDA_API_KEY")
    if not key: return ({"source": "senate_lda", "type": "lobbying_disclosure", "jurisdiction": "US Federal",
                         "license": "US Senate LDA disclosures (public)"}, [])
    hdr = {"Authorization": "Token " + key}
    rows = []
    # LDA requires a FILTER param for deep paging (ordering/page alone -> 400). Page each recent year.
    for fy in (2026, 2025, 2024):
        url = f"https://lda.senate.gov/api/v1/filings/?filing_year={fy}&page_size=25&ordering=-dt_posted"
        for _ in range(pages):
            d = _getj(url, headers=hdr, t=60)
            if not d: break
            for f in d.get("results", []):
                uid = f.get("filing_uuid"); yr = f.get("filing_year")
                reg = f.get("registrant") or {}; cli = f.get("client") or {}
                rn = reg.get("name")
                if rn:
                    a = " ".join(x for x in [f.get("registrant_address_1"), f.get("registrant_city")] if x)
                    a = re.sub(r"[,.]", " ", a); a = re.sub(r"\s+", " ", a).strip() or None
                    rows.append({"rid": f"{uid}:reg", "entity_raw": rn, "address_raw": a, "lat": None, "lon": None,
                      "date_raw": (f.get("dt_posted") or "")[:10], "status": f.get("filing_type_display"),
                      "amount": f.get("income") or f.get("expenses"),
                      "title_raw": f"Lobbying disclosure (registrant) — {f.get('filing_type_display') or ''}",
                      "attrs": {"role": "registrant", "client": cli.get("name"), "filing_year": yr,
                                "state": f.get("registrant_state"), "filing_type": f.get("filing_type_display")}})
                cn = cli.get("name")
                if cn:
                    rows.append({"rid": f"{uid}:cli", "entity_raw": cn, "address_raw": None, "lat": None, "lon": None,
                      "date_raw": (f.get("dt_posted") or "")[:10], "status": f.get("filing_type_display"),
                      "amount": f.get("income") or f.get("expenses"),
                      "title_raw": f"Lobbying disclosure (client) — {f.get('filing_type_display') or ''}",
                      "attrs": {"role": "client", "registrant": rn, "filing_year": yr, "state": cli.get("state")}})
            url = d.get("next")
            if not url: break
            time.sleep(0.25)   # authenticated: higher rate limit, light throttle only
    return ({"source": "senate_lda", "type": "lobbying_disclosure", "jurisdiction": "US Federal",
             "license": "US Senate LDA disclosures (public)"}, rows)

# ---------------- NORMALIZE ----------------
def _normalize(con, rows, meta):
    import json, os
    src = meta["source"]; dt = meta["type"]; jur = meta["jurisdiction"]; lic = meta["license"].replace("'", " ")
    for r in rows: r["attrs"] = json.dumps(r.get("attrs") or {}, default=str)
    rawp = f"/out/_kw_raw_{src}.json"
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

def _run(adapter, manifest_key):
    import duckdb, json, os
    con = duckdb.connect(); con.execute("PRAGMA threads=4"); con.execute(MACROS)
    meta, rows = adapter()
    good = [r for r in rows if r.get("entity_raw")]
    if not good:
        return {"source": meta["source"], "type": meta["type"], "ingested": 0, "note": "no rows (no key or empty)"}
    n = _normalize(con, good, meta)
    with_addr = sum(1 for r in good if r.get("address_raw"))
    m = {"source": meta["source"], "type": meta["type"], "ingested": n, "addressed": with_addr}
    print(f"  {meta['source']:20} {meta['type']:20} {n:>7} rows (addr {with_addr})", flush=True)
    # merge into keyed manifest
    path = "/out/keyed_manifest.json"
    prev = json.load(open(path)) if os.path.exists(path) else []
    prev = [x for x in prev if x.get("source") != m["source"]] + [m]
    json.dump(prev, open(path, "w"), indent=1)
    vol.commit()
    return m

@app.function(image=img, volumes={"/out": vol}, timeout=7200, cpu=4.0, memory=16384, secrets=[SEC])
def patents(): return _run(a_patents, "patents")

@app.function(image=img, volumes={"/out": vol}, timeout=10800, cpu=4.0, memory=16384, secrets=[SEC])
def lobbying(): return _run(a_lobbying_deep, "lobbying")

@app.function(image=img, volumes={"/out": vol}, timeout=10800, cpu=4.0, memory=16384, secrets=[SEC])
def fmcsa_enrich(sample: int = 3000):
    """ENRICH existing motor_carrier records: sample DOT#s, query QCMobile for safetyRating /
    allowedToOperate, rewrite gov_fmcsa_carriers.parquet with the ratings merged into attrs."""
    import duckdb, os, json, urllib.request, urllib.parse
    key = os.environ.get("FMCSA_WEBKEY")
    con = duckdb.connect(); con.execute("PRAGMA threads=4")
    src = "/out/gov_fmcsa_carriers.parquet"
    if not key or not os.path.exists(src):
        return {"source": "fmcsa_carriers", "note": "no key or no base carriers"}
    dots = con.execute(f"""SELECT DISTINCT json_extract_string(attributes,'$.dot_number') dot
      FROM read_parquet('{src}') WHERE json_extract_string(attributes,'$.dot_number') IS NOT NULL
      ORDER BY random() LIMIT {sample}""").fetchall()
    ratings = {}
    for i, (dot,) in enumerate(dots):
        d = _getj(f"https://mobile.fmcsa.dot.gov/qc/services/carriers/{dot}?webKey=" + urllib.parse.quote(key), t=30, tries=2)
        c = ((d or {}).get("content") or {}).get("carrier") or {} if d else {}
        if c:
            ratings[str(dot)] = {"safety_rating": c.get("safetyRating"), "allowed_to_operate": c.get("allowedToOperate"),
                                 "rating_date": c.get("safetyRatingDate")}
        if (i+1) % 500 == 0: print(f"  ...{i+1}/{len(dots)} DOTs, {len(ratings)} responded", flush=True)
    jl = "/out/_fmcsa_ratings.jsonl"
    with open(jl, "w") as fh:
        for dot, v in ratings.items():
            fh.write(json.dumps({"dot": str(dot), "sr": v.get("safety_rating"),
                                 "ato": v.get("allowed_to_operate"), "rd": v.get("rating_date")}) + "\n")
    rated = sum(1 for v in ratings.values() if v.get("safety_rating"))
    # merge ratings into attrs for the sampled DOTs, rewrite the parquet
    con.execute(f"""CREATE OR REPLACE TABLE rt AS
      SELECT json_extract_string(line,'$.dot') dot, json_extract_string(line,'$.sr') sr,
             json_extract_string(line,'$.ato') ato, json_extract_string(line,'$.rd') rd
      FROM read_csv('{jl}', delim=chr(31), header=false, quote='', columns={{'line':'VARCHAR'}})""")
    con.execute(f"""COPY (
      SELECT c.* REPLACE (
        CASE WHEN rt.dot IS NOT NULL THEN json_merge_patch(c.attributes,
             json_object('safety_rating', rt.sr, 'allowed_to_operate', rt.ato, 'safety_rating_date', rt.rd))
             ELSE c.attributes END AS attributes)
      FROM read_parquet('{src}') c LEFT JOIN rt ON rt.dot=json_extract_string(c.attributes,'$.dot_number')
    ) TO '{src}' (FORMAT PARQUET)""")
    os.remove(jl); vol.commit()
    print(f"FMCSA enrich: queried {len(dots)} DOTs, {len(ratings)} responded, {rated} have a formal safety rating", flush=True)
    return {"source": "fmcsa_carriers", "queried": len(dots), "responded": len(ratings), "rated": rated}

# ---------------- MEASURE / DEMO ----------------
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

def _resolve(con, states):
    import os, glob, sys
    sys.path.insert(0, "/root/server")
    import store as _st
    con.execute(_st._MACROS)          # is_biz_safe / last_comma_first for the both-side gate
    st = [s.strip().upper() for s in states.split(",") if s.strip()]
    excl = ",".join(f"'state_sos:{s}'" for s in st)
    full = [f"/out/soc_{s.lower()}_sos.parquet" for s in st if os.path.exists(f"/out/soc_{s.lower()}_sos.parquet")]
    gov = sorted(glob.glob("/out/gov_*.parquet"))
    cols = "record_id, dataset, dataset_type, attributes, entity_key, address_base, entity_name"
    parts = [f"SELECT {cols} FROM read_parquet('/out/records.parquet') WHERE dataset NOT IN ({excl})"]
    parts += [f"SELECT {cols} FROM read_parquet('{p}')" for p in full + gov]
    con.execute("CREATE OR REPLACE VIEW store AS " + " UNION ALL BY NAME ".join(parts))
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
    # BOTH-SIDE PERSON GATE. This previously gated only the SOURCE name, so an edge
    # could anchor onto a person-shaped ANCHOR name. An edge is only as clean as its
    # dirtier end. is_biz_safe() now runs on the anchor side too, and LASTNAME,
    # FIRSTNAME shapes are excluded outright. Matches ingest/modal_nue.py.
    con.execute("""CREATE OR REPLACE TABLE strong AS
      SELECT nk, count(DISTINCT cid) ncid, any_value(cid) cid FROM cmap
      WHERE (cid LIKE 'UEI:%' OR cid LIKE 'CIK:%' OR cid LIKE 'FDIC:%')
        AND nk<>'' AND length(nk)>=6
        AND is_biz_safe(entity_name) AND NOT last_comma_first(entity_name)
      GROUP BY 1""")
    return gov

@app.function(image=img, volumes={"/out": vol}, timeout=3600, cpu=8.0, memory=32768)
def measure(states: str = "ny,pa,or,co,fl"):
    import duckdb
    con = duckdb.connect(); con.execute("PRAGMA threads=8"); con.execute("SET preserve_insertion_order=false")
    con.execute("PRAGMA temp_directory='/out/_dtmp'")
    gov = _resolve(con, states)
    tot = con.execute("SELECT count(*) FROM store").fetchone()[0]
    # new IP edges + deepened lobbying: link rate per source
    per = con.execute("""SELECT g.dataset, g.dataset_type, count(*) n,
        count(*) FILTER(WHERE g.cid NOT LIKE 'REC:%') merged,
        count(*) FILTER(WHERE s.cid IS NOT NULL) name_cand
      FROM cmap g LEFT JOIN strong s ON s.nk=g.nk AND g.nk<>'' AND length(g.nk)>=6
      WHERE g.dataset IN ('gov:uspto_patents','gov:senate_lda') GROUP BY 1,2 ORDER BY n DESC""").fetchall()
    ip = con.execute("""WITH e AS (SELECT cid, max(CASE WHEN dataset='gov:uspto_patents' THEN 1 ELSE 0 END) hp,
        max(CASE WHEN dataset<>'gov:uspto_patents' THEN 1 ELSE 0 END) ho FROM cmap WHERE cid NOT LIKE 'REC:%' GROUP BY 1)
      SELECT count(*) FILTER(WHERE hp=1) with_ip, count(*) FILTER(WHERE hp=1 AND ho=1) thickened FROM e""").fetchone()
    fr = con.execute("""SELECT count(*) FILTER(WHERE json_extract_string(attributes,'$.safety_rating') NOT IN ('','null') AND json_extract_string(attributes,'$.safety_rating') IS NOT NULL) rated,
        count(*) FILTER(WHERE json_extract_string(attributes,'$.allowed_to_operate') IS NOT NULL) enriched
      FROM read_parquet('/out/gov_fmcsa_carriers.parquet')""").fetchone()
    ntot = con.execute("SELECT count(*) FROM read_parquet('/out/gov_senate_lda.parquet')").fetchone()[0]
    print(f"full store: {tot:,} rows", flush=True)
    print(f"PATENTS: {ip[0]:,} canonical entities carry a patent edge | {ip[1]:,} thickened (also non-patent record)", flush=True)
    print(f"FMCSA enrichment: {fr[1]:,} carriers enriched, {fr[0]:,} with a formal safety rating", flush=True)
    print(f"LOBBYING deepened: gov_senate_lda now {ntot:,} rows (was 50 anonymous)", flush=True)
    for ds, dt, n, m, nc in per:
        print(f"  {ds:22} {dt:20} {n:>7} rows | name+addr merged {m:>6} ({100*m/max(n,1):.0f}%) | name-bridge->strong {nc:>5} ({100*nc/max(n,1):.0f}%)", flush=True)
    return {"store_rows": tot, "patent_entities": ip[0], "patent_thickened": ip[1],
            "fmcsa_enriched": fr[1], "fmcsa_rated": fr[0], "lda_rows": ntot,
            "per_source": [{"dataset": d, "type": t, "rows": n, "merged": m, "name_candidate": nc} for d, t, n, m, nc in per]}

@app.function(image=img, volumes={"/out": vol}, timeout=3600, cpu=8.0, memory=32768)
def demo(states: str = "ny,pa,or,co,fl"):
    import duckdb
    con = duckdb.connect(); con.execute("PRAGMA threads=8"); con.execute("SET preserve_insertion_order=false")
    con.execute("PRAGMA temp_directory='/out/_dtmp'")
    _resolve(con, states)
    con.execute("""CREATE OR REPLACE TABLE su AS SELECT nk, any_value(cid) cid FROM strong WHERE ncid=1 GROUP BY 1""")
    con.execute("""CREATE OR REPLACE TABLE ecmap AS
      SELECT c.record_id, c.dataset, c.dataset_type, c.entity_name,
        coalesce(CASE WHEN c.dataset IN ('gov:uspto_patents','gov:senate_lda','gov:fmcsa_carriers','gov:faa_aircraft','gov:state_warn','gov:courtlistener_litigation') AND length(c.nk)>=6 THEN su.cid END, c.cid) ecid
      FROM cmap c LEFT JOIN su ON su.nk=c.nk""")
    cand = con.execute("""WITH e AS (
        SELECT ecid, max(CASE WHEN dataset='gov:uspto_patents' THEN 1 ELSE 0 END) hp,
               count(DISTINCT dataset) nds, count(DISTINCT dataset_type) nt
        FROM ecmap WHERE ecid LIKE 'UEI:%' OR ecid LIKE 'CIK:%' GROUP BY 1)
      SELECT ecid, nds FROM e WHERE hp=1 AND nds>=4 ORDER BY nt DESC, nds DESC LIMIT 6""").fetchall()
    out = []
    for cid, nds in cand:
        recs = con.execute(f"""SELECT dataset, dataset_type, any_value(entity_name) nm, count(*) n
          FROM ecmap WHERE ecid='{cid}' GROUP BY 1,2 ORDER BY 1""").fetchall()
        out.append({"canonical_entity_id": cid, "n_sources": nds,
                    "records": [{"dataset": d, "type": t, "name": nm, "n": n} for d, t, nm, n in recs]})
    for o in out:
        print(f"\n=== {o['canonical_entity_id']}  ({o['n_sources']} sources) ===", flush=True)
        for rec in o["records"]:
            tag = "  <- NEW patent edge" if rec["dataset"] == "gov:uspto_patents" else ""
            print(f"   {rec['dataset']:28} {rec['type']:20} x{rec['n']:<4} {rec['name']}{tag}", flush=True)
    return {"demos": out}

@app.local_entrypoint()
def main(step: str = "patents", states: str = "ny,pa,or,co,fl", sample: int = 3000):
    import json
    if step == "patents": print("MANIFEST " + json.dumps(patents.remote(), default=str))
    elif step == "lobbying": print("MANIFEST " + json.dumps(lobbying.remote(), default=str))
    elif step == "fmcsa_enrich": print("FMCSA " + json.dumps(fmcsa_enrich.remote(sample=sample), default=str))
    elif step == "measure": print("MEASURE " + json.dumps(measure.remote(states=states), default=str))
    elif step == "demo": print("DEMO " + json.dumps(demo.remote(states=states), default=str))
