"""
GOVERNMENT / LEGAL quadrant, ON MODAL — the clean, business-level, entity-joinable
pieces of what the government DOES: courts (business litigation + business bankruptcy),
legislation, regulation, and lobbying. Fills a new subject AND thickens the entity graph
(a business's lobbying / litigation become new edges on its canonical entity).

Same gated pipeline as every other source: fetch -> COMPLIANCE GATE (business/case-level
ONLY; HARD-EXCLUDE person-level) -> schema-map to CANON -> QUALITY GATE -> write CANON
parquet to the volume -> measured against the FULL staged store (records.parquet + full
SoS) with the SAME resolver (UEI / EIN / name+address; name alone never merges).

VERIFIED-LIVE sources (2026-07-28):
  - COURTS       CourtListener v4 (free, no key): business_litigation (nature-of-suit
                 WHITELIST = commercial only) + business_bankruptcy (chapter 11 + business
                 debtor). Person parties DROPPED (business-token filter) -> no person index.
  - LEGISLATION  Congress.gov v3 (api.data.gov key): federal bills. Standalone subject.
  - REGULATION   Federal Register v1 (free, no key): final rules. Standalone + agency.
  - LOBBYING     Senate LDA v1 (free, no key): registrant (name+address) + client. The
                 strongest graph-thickener (registrant name+address -> merges to SAM/SoS).
DEFERRED (honest): USPTO patents/trademarks (PatentsView now requires an X-Api-Key; the
  S3 bulk returns 403) -> keyed/bulk, a later pass. Regulations.gov (empty result; Federal
  Register covers rulemaking, free). GovInfo (redundant with Congress for legislation).
  case_opinion (published opinions carry person-level criminal matter -> err to exclusion).

COMPLIANCE (this quadrant is where the landmines are -> err to EXCLUSION):
  - Litigation: NOS WHITELIST (contract/IP/antitrust/securities/banking/RICO/franchise).
    HARD-EXCLUDE civil-rights, prisoner, immigration, habeas, personal-injury, family,
    criminal, social-security, student-loan. Only BUSINESS-token parties kept as edges;
    person party names are DROPPED (never indexed as a person).
  - Bankruptcy: chapter 11 (reorganization = business) only + business-token debtor;
    chapters 7/12/13 (personal/farmer/wage-earner) EXCLUDED.
  - Legislation/regulation: bill/rule level; sponsor/official PERSON names never indexed.
  - Lobbying: registrant + client are ORGS; lobbyist person names never indexed.
  - Public-domain US-gov data (redistribution OK). Keys from env by NAME (api.data.gov).

Run:  modal run ingest/modal_govlegal.py::main --step ingest
      modal run ingest/modal_govlegal.py::main --step measure
"""
import modal
app = modal.App("pq-govlegal")
img = modal.Image.debian_slim().pip_install("duckdb==1.1.3")
vol = modal.Volume.from_name("pq-federal-bulk")
UA = {"User-Agent": "Mozilla/5.0 public-query research"}

MACROS = r"""
CREATE OR REPLACE MACRO collapse(x) AS regexp_replace(upper(trim(x)),'\s+',' ','g');
CREATE OR REPLACE MACRO stdsuf(x) AS regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(x,'\bAVENUE\b','AVE'),'\bSTREET\b','ST'),'\bBOULEVARD\b','BLVD'),'\bDRIVE\b','DR'),'\bROAD\b','RD'),'\bPLACE\b','PL'),'\bCOURT\b','CT'),'\bPARKWAY\b','PKWY'),'\bTERRACE\b','TER');
CREATE OR REPLACE MACRO base(x) AS coalesce(nullif(regexp_extract(stdsuf(collapse(x)),'^(.*\s(?:ST|AVE|AV|BLVD|DR|RD|PL|CT|LN|PKWY|TER|WAY|HWY|SQ|PLZ|CIR|XING|ROW|PATH|PT|TRL|WALK))(?:\s|$)',1),''),stdsuf(collapse(x)));
CREATE OR REPLACE MACRO entkey(x) AS regexp_replace(regexp_replace(collapse(x),'[.,]',''),'\b(LLC|L L C|INC|INCORPORATED|CORP|CORPORATION|CO|LP|LLP|LTD|COMPANY)\b$','');
"""
CANON = ["record_id","dataset","dataset_type","jurisdiction","key_type","title","event_date","address",
 "address_base","parcel","lat","lon","entity_name","entity_key","status","amount","attributes",
 "source_dataset","source_url","source_license","provenance","confidence","pulled_at"]

# a name is a BUSINESS (keep as an entity edge) vs a person (drop, never index)
BIZ = (r"\b(LLC|L\.?L\.?C\.?|INC|INCORPORATED|CORP|CORPORATION|COMPANY|CO\b|LP|LLP|LLLP|"
       r"LTD|LIMITED|PLC|N\.?A\.?|TRUST|BANK|BANCORP|HOLDINGS?|GROUP|PARTNERS?|ENTERPRISES?|"
       r"INDUSTRIES|SYSTEMS|TECHNOLOGIES|TECH|SERVICES|SOLUTIONS|ASSOCIATES|VENTURES|CAPITAL|"
       r"PROPERTIES|REALTY|INSURANCE|FINANCIAL|MOTORS|FOODS|PHARMA|LABORATORIES|LABS|MEDICAL|"
       r"HEALTH|HOSPITAL|UNIVERSITY|FOUNDATION|INSTITUTE|AIRLINES|RAILROAD|ENERGY|PETROLEUM|"
       r"MANUFACTURING|MFG|CONSTRUCTION|LOGISTICS|LEASE|LEASING|BREWING|ELECTRIC|GAS|TELECOM)\b")

def _is_biz(name):
    import re
    return bool(name) and bool(re.search(BIZ, name.upper()))

def _get(url, hdr=None, t=45):
    import urllib.request, json
    for _ in range(4):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=hdr or UA), timeout=t) as r:
                return json.loads(r.read().decode("utf-8", "replace"))
        except Exception:
            import time; time.sleep(2)
    return None

def _adg_key():
    import os
    k = os.environ.get("API_DATA_GOV_KEY")
    if k: return k
    for p in ("/out/.env.local",):
        if os.path.exists(p):
            for line in open(p):
                if line.startswith("API_DATA_GOV_KEY="): return line.split("=", 1)[1].strip()
    return None

# ---------------- ADAPTERS: each returns (meta, rows[]) ----------------
def a_lobbying(pages=120):
    """Senate LDA disclosures. registrant = name + FULL address (the merge vehicle);
    client = name + state (weaker). Both ORGS. Lobbyist person names NOT indexed.
    LDA caps page_size at 25 and rate-limits anonymous pagination -> throttle between pages."""
    import time
    rows = []
    url = "https://lda.senate.gov/api/v1/filings/?ordering=-dt_posted&page_size=25"
    for _ in range(pages):
        d = _get(url, t=60)
        if not d: break
        for f in d.get("results", []):
            uid = f.get("filing_uuid"); yr = f.get("filing_year")
            reg = f.get("registrant") or {}; cli = f.get("client") or {}
            rn = reg.get("name") or f.get("registrant")  # registrant name
            if rn:
                import re as _re
                # strip commas/periods so base() aligns with SAM/SoS's comma-free situs format
                _addr = " ".join(x for x in [f.get("registrant_address_1"), f.get("registrant_city")] if x)
                _addr = _re.sub(r"[,.]", " ", _addr); _addr = _re.sub(r"\s+", " ", _addr).strip() or None
                rows.append({"rid": f"{uid}:reg", "entity_raw": rn, "address_raw": _addr,
                  "lat": None, "lon": None, "date_raw": (f.get("dt_posted") or "")[:10],
                  "status": f.get("filing_type_display"), "amount": f.get("income") or f.get("expenses"),
                  "title_raw": f"Lobbying disclosure (registrant) — {f.get('filing_type_display') or ''}",
                  "attrs": {"role": "registrant", "client": cli.get("name"), "filing_year": yr,
                            "state": f.get("registrant_state"), "filing_type": f.get("filing_type_display")}})
            cn = cli.get("name")
            if cn:
                rows.append({"rid": f"{uid}:cli", "entity_raw": cn, "address_raw": None,
                  "lat": None, "lon": None, "date_raw": (f.get("dt_posted") or "")[:10],
                  "status": f.get("filing_type_display"), "amount": f.get("income") or f.get("expenses"),
                  "title_raw": f"Lobbying disclosure (client) — {f.get('filing_type_display') or ''}",
                  "attrs": {"role": "client", "registrant": rn, "filing_year": yr,
                            "state": cli.get("state"), "description": cli.get("general_description")}})
        nxt = d.get("next")
        if not nxt: break
        url = nxt
        time.sleep(1.3)   # LDA anonymous rate-limit
    return ({"source": "senate_lda", "type": "lobbying_disclosure", "jurisdiction": "US Federal",
             "license": "US Senate LDA disclosures (public)"}, rows)

# nature-of-suit WHITELIST — commercial only. Person-level NOS never queried.
NOS_BIZ = {"110": "Insurance", "120": "Marine", "130": "Miller Act", "140": "Negotiable Instrument",
  "150": "Recovery/Enforcement", "160": "Stockholders Suits", "190": "Contract: Other",
  "195": "Contract Product Liability", "196": "Franchise", "410": "Antitrust", "430": "Banks and Banking",
  "450": "Commerce", "470": "Racketeer (RICO)", "480": "Consumer Credit", "820": "Copyright",
  "830": "Patent", "835": "Patent - ANDA", "840": "Trademark", "850": "Securities/Commodities",
  "890": "Other Statutory Actions"}

def a_litigation(pages_per_nos=25):   # widened 3->25 for the post-launch court expansion (2026-08-12); gate unchanged
    """CourtListener RECAP dockets, commercial nature-of-suit only. One entity edge per
    BUSINESS-token party (person parties dropped). No party addresses in search -> name-key."""
    rows = []
    for nos, label in NOS_BIZ.items():
        url = f"https://www.courtlistener.com/api/rest/v4/search/?type=r&nature_of_suit={nos}&order_by=dateFiled+desc"
        for _ in range(pages_per_nos):
            d = _get(url, t=60)
            if not d: break
            for r in d.get("results", []):
                did = r.get("docket_id"); parties = r.get("party") or []
                for i, p in enumerate(parties):
                    if not _is_biz(p): continue    # DROP person parties (never indexed)
                    rows.append({"rid": f"{did}:{i}", "entity_raw": p, "address_raw": None,
                      "lat": None, "lon": None, "date_raw": r.get("dateFiled"), "status": None, "amount": None,
                      "title_raw": f"Business litigation ({r.get('suitNature') or label}) — {(r.get('caseName') or '')[:80]}",
                      "attrs": {"court": r.get("court_id"), "nature_of_suit": r.get("suitNature") or label,
                                "docket": r.get("docketNumber"), "cause": r.get("cause"),
                                "case_name": r.get("caseName")}})
            nxt = d.get("next")
            if not nxt: break
            url = nxt
    return ({"source": "courtlistener_litigation", "type": "business_litigation", "jurisdiction": "US Federal",
             "license": "CourtListener / RECAP (public court records)"}, rows)

# major business bankruptcy courts (Delaware, SDNY, S/N Texas, C Calif, N Illinois, New Jersey, E Virginia)
BK_COURTS = ["deb", "nysb", "txsb", "txnb", "cacb", "ilnb", "njb", "vaeb", "flsb", "gasb"]

def a_bankruptcy(pages_per_court=12):   # widened 2->12 for the post-launch court expansion (2026-08-12); ch11+biz-debtor gate unchanged
    """CourtListener bankruptcy dockets — chapter 11 (reorganization = business) ONLY, and a
    business-token debtor. Chapters 7/12/13 (personal/farmer/wage-earner) EXCLUDED."""
    rows = []
    for court in BK_COURTS:
        url = f"https://www.courtlistener.com/api/rest/v4/search/?type=r&court={court}&order_by=dateFiled+desc"
        for _ in range(pages_per_court):
            d = _get(url, t=60)
            if not d: break
            for r in d.get("results", []):
                ch = str(r.get("chapter") or "")
                debtor = r.get("caseName") or ""
                if ch != "11" or not _is_biz(debtor):    # ch11 business debtor only
                    continue
                rows.append({"rid": str(r.get("docket_id")), "entity_raw": debtor, "address_raw": None,
                  "lat": None, "lon": None, "date_raw": r.get("dateFiled"), "status": "Chapter 11", "amount": None,
                  "title_raw": f"Business bankruptcy (Chapter 11) — {debtor[:80]}",
                  "attrs": {"court": r.get("court_id"), "chapter": "11", "docket": r.get("docketNumber"),
                            "trustee": r.get("trustee_str")}})
            nxt = d.get("next")
            if not nxt: break
            url = nxt
    return ({"source": "courtlistener_bankruptcy", "type": "business_bankruptcy", "jurisdiction": "US Federal",
             "license": "CourtListener / RECAP (public court records)"}, rows)

def a_legislation(pages=8):
    """Congress.gov federal bills — STANDALONE subject (no entity/person indexed)."""
    key = _adg_key()
    if not key:
        return ({"source": "congress_bills", "type": "legislation", "jurisdiction": "US Federal",
                 "license": "Congress.gov via api.data.gov (public)"}, [])
    rows = []
    for pg in range(pages):
        d = _get(f"https://api.congress.gov/v3/bill?api_key={key}&limit=250&offset={pg*250}&sort=updateDate+desc&format=json")
        if not d or not d.get("bills"): break
        for b in d["bills"]:
            rows.append({"rid": f"{b.get('congress')}-{b.get('type')}-{b.get('number')}", "entity_raw": None,
              "address_raw": None, "lat": None, "lon": None,
              "date_raw": (b.get("latestAction") or {}).get("actionDate"), "status": None, "amount": None,
              "title_raw": f"{b.get('type')} {b.get('number')} — {(b.get('title') or '')[:90]}",
              "attrs": {"congress": b.get("congress"), "bill_type": b.get("type"), "number": b.get("number"),
                        "policy_area": b.get("policyArea"), "chamber": b.get("originChamber"),
                        "latest_action": (b.get("latestAction") or {}).get("text")}})
    return ({"source": "congress_bills", "type": "legislation", "jurisdiction": "US Federal",
             "license": "Congress.gov via api.data.gov (public)"}, rows)

def a_regulation(pages=4):
    """Federal Register final RULES — STANDALONE + agency. No persons."""
    import urllib.parse
    rows = []
    for pg in range(1, pages + 1):
        q = urllib.parse.urlencode({"per_page": 200, "page": pg, "order": "newest",
                                    "conditions[type][]": "RULE"}, doseq=True).replace("conditions%5Btype%5D%5B%5D", "conditions[type][]")
        d = _get(f"https://www.federalregister.gov/api/v1/documents.json?{q}", t=60)
        if not d or not d.get("results"): break
        for r in d["results"]:
            ags = ", ".join(a.get("name", "") for a in (r.get("agencies") or []) if a.get("name"))
            rows.append({"rid": r.get("document_number"), "entity_raw": None, "address_raw": None,
              "lat": None, "lon": None, "date_raw": r.get("publication_date"), "status": r.get("type"), "amount": None,
              "title_raw": f"Federal rule — {(r.get('title') or '')[:90]}",
              "attrs": {"agencies": ags, "docket_id": r.get("docket_id"), "action": r.get("action"),
                        "document_number": r.get("document_number")}})
    return ({"source": "federal_register", "type": "regulation", "jurisdiction": "US Federal",
             "license": "US Federal Register (public)"}, rows)

ADAPTERS = [a_lobbying, a_litigation, a_bankruptcy, a_legislation, a_regulation]

# ---------------- NORMALIZE raw rows -> CANON parquet on the volume ----------------
def _normalize(con, rows, meta):
    import json, os
    src = meta["source"]; dt = meta["type"]; jur = meta["jurisdiction"]; lic = meta["license"].replace("'", " ")
    for r in rows: r["attrs"] = json.dumps(r.get("attrs") or {}, default=str)
    rawp = f"/out/_gov_raw_{src}.json"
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

@app.function(image=img, volumes={"/out": vol}, timeout=7200, cpu=4.0, memory=16384,
              secrets=[modal.Secret.from_name("pubquery-keys")])
def ingest(adg_key: str = "", only: str = ""):
    import duckdb, json, os
    if adg_key: os.environ["API_DATA_GOV_KEY"] = adg_key   # api.data.gov key, passed by NAME from local .env.local
    con = duckdb.connect(); con.execute("PRAGMA threads=4"); con.execute(MACROS)
    manifest = []
    picked = [a for a in ADAPTERS if not only or only in a.__name__]
    for adapter in picked:
        try:
            meta, rows = adapter()
        except Exception as ex:
            print("  ADAPTER FAIL", adapter.__name__, str(ex)[:80], flush=True)
            manifest.append({"source": adapter.__name__, "ingested": 0, "note": f"fail: {str(ex)[:60]}"}); continue
        src = meta["source"]
        good = [r for r in rows if r.get("entity_raw") or r.get("title_raw")]
        if not good:
            manifest.append({"source": src, "type": meta["type"], "ingested": 0, "note": "no rows (deferred/empty)"});
            print(f"  {src:26} {meta['type']:22} 0 rows", flush=True); continue
        n = _normalize(con, good, meta)
        with_ent = sum(1 for r in good if r.get("entity_raw"))
        with_addr = sum(1 for r in good if r.get("address_raw"))
        manifest.append({"source": src, "type": meta["type"], "license": meta["license"],
                         "ingested": n, "entity_rows": with_ent, "addressed_rows": with_addr})
        print(f"  {src:26} {meta['type']:22} {n:>7} rows (entity {with_ent}, addr {with_addr})", flush=True)
    if only and os.path.exists("/out/govlegal_manifest.json"):   # merge into the existing manifest
        prev = json.load(open("/out/govlegal_manifest.json"))
        keep = [m for m in prev if m.get("source") not in {x["source"] for x in manifest}]
        manifest = keep + manifest
    with open("/out/govlegal_manifest.json", "w") as f: json.dump(manifest, f, indent=1, default=str)
    vol.commit()
    return manifest

# ---------------- MEASURE over the FULL staged store ----------------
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
def measure(states: str = "ny,pa,or,co,fl"):
    import duckdb, os, glob
    con = duckdb.connect(); con.execute("PRAGMA threads=8"); con.execute("SET preserve_insertion_order=false")
    con.execute("PRAGMA temp_directory='/out/_dtmp'")
    st = [s.strip().upper() for s in states.split(",") if s.strip()]
    excl = ",".join(f"'state_sos:{s}'" for s in st)
    full = [f"/out/soc_{s.lower()}_sos.parquet" for s in st if os.path.exists(f"/out/soc_{s.lower()}_sos.parquet")]
    gov = sorted(glob.glob("/out/gov_*.parquet"))
    cols = "record_id, dataset, dataset_type, attributes, entity_key, address_base, source_dataset, entity_name"
    parts = [f"SELECT {cols} FROM read_parquet('/out/records.parquet') WHERE dataset NOT IN ({excl})"]
    parts += [f"SELECT {cols} FROM read_parquet('{p}')" for p in full + gov]
    con.execute("CREATE OR REPLACE VIEW store AS " + " UNION ALL BY NAME ".join(parts))
    tot = con.execute("SELECT count(*) FROM store").fetchone()[0]
    govn = con.execute("SELECT count(*) FROM store WHERE dataset LIKE 'gov:%'").fetchone()[0]
    print(f"full store: {tot:,} rows ({govn:,} gov/legal). gov files: {[os.path.basename(p) for p in gov]}", flush=True)
    con.execute("""CREATE OR REPLACE TABLE sam_xwalk AS
      SELECT entity_key ek, address_base ab, any_value(json_extract_string(attributes,'$.uei')) uei
      FROM store WHERE dataset='federal:sam_entity' AND entity_key<>'' AND entity_key IS NOT NULL
        AND address_base<>'' AND address_base IS NOT NULL
      GROUP BY 1,2 HAVING count(DISTINCT json_extract_string(attributes,'$.uei'))=1""")
    # nkey = aggressive name canonicalization (strip corporate suffixes + ALL non-alphanumerics)
    # so 'KIMBERLY-CLARK CORPORATION' == 'KIMBERLY CLARK CORP'. Used ONLY for the candidate bridge.
    con.execute(r"""CREATE OR REPLACE MACRO nkey(x) AS regexp_replace(regexp_replace(
      upper(coalesce(x,'')),'\b(THE|LLC|L L C|LLP|LLLP|LP|INC|INCORPORATED|CORP|CORPORATION|CO|COMPANY|LTD|LIMITED|PLC|N A|HOLDINGS|GROUP)\b','','g'),'[^A-Z0-9]','','g');""")
    con.execute(f"""CREATE OR REPLACE TABLE cmap AS
      SELECT r.record_id, r.dataset, r.dataset_type, r.entity_key, nkey(r.entity_name) nk, {CANON_ID} cid,
             CASE WHEN r.dataset LIKE 'gov:%' THEN 1 ELSE 0 END is_gov
      FROM store r LEFT JOIN sam_xwalk x ON x.ek=r.entity_key AND x.ab=r.address_base""")
    # (A) STRICT thickening — a gov/legal record MERGES to an existing entity via the resolver's
    # own rules (UEI / strong ID / name+address). name alone never merges (invariant preserved).
    g = con.execute("""WITH e AS (
        SELECT cid, max(is_gov) has_gov, max(1-is_gov) has_other, count(DISTINCT dataset) all_srcs
        FROM cmap WHERE cid NOT LIKE 'REC:%' GROUP BY 1)
      SELECT count(*) FILTER(WHERE has_gov=1) ents_with_gov,
             count(*) FILTER(WHERE has_gov=1 AND has_other=1) ents_gained_edge,
             count(*) FILTER(WHERE has_gov=1 AND has_other=1 AND all_srcs>=3) gov_plus_deep
      FROM e""").fetchone()
    # (B) NAME-CANDIDATE bridge — precision-GATED, NOT auto-merged: a gov/legal business name whose
    # aggressive nkey matches EXACTLY ONE existing BUSINESS entity carrying a strong ID (UEI/CIK/FDIC
    # — the business identifiers; NPI providers + EIN nonprofits EXCLUDED to avoid cross-domain false
    # hits). Distinct-name -> single strong business = a high-confidence CANDIDATE link, shown but not
    # fused (a common nkey mapping to >1 strong entity, or <6 chars, stays unlinked).
    con.execute("""CREATE OR REPLACE TABLE strong AS
      SELECT nk, count(DISTINCT cid) ncid, any_value(cid) cid FROM cmap
      WHERE (cid LIKE 'UEI:%' OR cid LIKE 'CIK:%' OR cid LIKE 'FDIC:%') AND nk<>'' AND length(nk)>=6
      GROUP BY 1""")   # ncid=1 => the name maps to a single strong business (unambiguous)
    nb = con.execute("""SELECT count(*) gov_edges, count(DISTINCT s.cid) strong_entities,
        count(*) FILTER(WHERE s.ncid=1) unambiguous_edges
      FROM cmap g JOIN strong s ON s.nk=g.nk
      WHERE g.is_gov=1 AND g.nk<>'' AND length(g.nk)>=6""").fetchone()
    per = con.execute("""SELECT g.dataset, g.dataset_type, count(*) n,
        count(*) FILTER(WHERE g.cid NOT LIKE 'REC:%') merged,
        count(*) FILTER(WHERE s.cid IS NOT NULL) name_cand,
        count(*) FILTER(WHERE s.ncid=1) unamb
      FROM cmap g LEFT JOIN strong s ON s.nk=g.nk AND g.nk<>'' AND length(g.nk)>=6
      WHERE g.is_gov=1 GROUP BY 1,2 ORDER BY n DESC""").fetchall()
    print(f"(A) STRICT (UEI/ID/name+address merge; name alone NEVER merges): entities touching a gov edge {g[0]:,} | that ALSO have a non-gov record = GRAPH THICKENED {g[1]:,} | now 3+ sources {g[2]:,}", flush=True)
    print(f"(B) NAME-CANDIDATE (aggressive-name match to a strong BUSINESS entity UEI/CIK/FDIC; NOT auto-merged): {nb[0]:,} gov edges -> {nb[1]:,} strong businesses | of which {nb[2]:,} edges hit an UNAMBIGUOUS single-business name", flush=True)
    for ds, dt, n, merged, nc, unamb in per:
        print(f"  {ds:32} {dt:20} {n:>7} rows | merged {merged:>5} | name-candidate {nc:>6} (unambiguous {unamb})", flush=True)
    return {"store_rows": tot, "gov_rows": govn, "strict_ents_with_gov": g[0], "strict_thickened": g[1],
            "strict_gov_plus_deep": g[2], "name_cand_edges": nb[0], "name_cand_entities": nb[1], "name_cand_unambiguous": nb[2],
            "per_source": [{"dataset": d, "type": t, "rows": n, "merged": m, "name_candidate": nc, "unambiguous": u} for d, t, n, m, nc, u in per]}

@app.function(image=img, volumes={"/out": vol}, timeout=3600, cpu=8.0, memory=32768)
def demo(states: str = "ny,pa,or,co,fl"):
    """Thickened-business demo: a canonical entity that spans SAM/PPP/SoS AND a new gov/legal
    edge, on the SAME canonical_entity_id."""
    import duckdb, os, glob
    con = duckdb.connect(); con.execute("PRAGMA threads=8"); con.execute("SET preserve_insertion_order=false")
    con.execute("PRAGMA temp_directory='/out/_dtmp'")
    st = [s.strip().upper() for s in states.split(",") if s.strip()]
    excl = ",".join(f"'state_sos:{s}'" for s in st)
    full = [f"/out/soc_{s.lower()}_sos.parquet" for s in st if os.path.exists(f"/out/soc_{s.lower()}_sos.parquet")]
    gov = sorted(glob.glob("/out/gov_*.parquet"))
    cols = "record_id, dataset, dataset_type, attributes, entity_key, address_base, entity_name, address"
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
      SELECT r.record_id, r.dataset, r.dataset_type, r.entity_name, nkey(r.entity_name) nk, {CANON_ID} cid,
             CASE WHEN r.dataset LIKE 'gov:%' THEN 1 ELSE 0 END is_gov
      FROM store r LEFT JOIN sam_xwalk x ON x.ek=r.entity_key AND x.ab=r.address_base""")
    # strong BUSINESS entities (UEI/CIK/FDIC) keyed by unambiguous aggressive name; attach gov edges
    con.execute("""CREATE OR REPLACE TABLE strong AS
      SELECT nk, any_value(cid) cid, any_value(entity_name) nm FROM cmap
      WHERE (cid LIKE 'UEI:%' OR cid LIKE 'CIK:%' OR cid LIKE 'FDIC:%') AND nk<>'' AND length(nk)>=6
      GROUP BY 1 HAVING count(DISTINCT cid)=1""")
    # unified edge id: a record's own strict cid, OR the strong business its gov/legal name maps to
    con.execute("""CREATE OR REPLACE TABLE ecmap AS
      SELECT c.record_id, c.dataset, c.dataset_type, c.entity_name, c.is_gov,
             coalesce(CASE WHEN c.is_gov=1 AND length(c.nk)>=6 THEN s.cid END, c.cid) ecid
      FROM cmap c LEFT JOIN strong s ON s.nk=c.nk""")
    # best demo: a strongly-identified business that gains gov/legal edges AND has non-gov sources
    cand = con.execute("""WITH e AS (
        SELECT ecid, max(is_gov) hg, max(1-is_gov) ho, count(DISTINCT dataset) nds,
               count(DISTINCT CASE WHEN is_gov=1 THEN dataset_type END) ngt
        FROM ecmap WHERE (ecid LIKE 'UEI:%' OR ecid LIKE 'CIK:%' OR ecid LIKE 'FDIC:%') GROUP BY 1)
      SELECT ecid, nds FROM e WHERE hg=1 AND ho=1 ORDER BY ngt DESC, nds DESC LIMIT 6""").fetchall()
    out = []
    for cid, nds in cand:
        recs = con.execute(f"""SELECT dataset, dataset_type, any_value(entity_name) nm, count(*) n
          FROM ecmap WHERE ecid='{cid.replace(chr(39),chr(39)+chr(39))}' GROUP BY 1,2 ORDER BY is_gov, dataset""".replace("is_gov,","max(is_gov),")).fetchall()
        out.append({"canonical_entity_id": cid, "n_sources": nds,
                    "records": [{"dataset": d, "type": t, "name": nm, "n": n} for d, t, nm, n in recs]})
    for o in out:
        print(f"\n=== {o['canonical_entity_id']}  ({o['n_sources']} sources) ===", flush=True)
        for rec in o["records"]:
            tag = "  <- NEW gov/legal edge" if rec["dataset"].startswith("gov:") else ""
            print(f"   {rec['dataset']:34} {rec['type']:22} x{rec['n']:<4} {rec['name']}{tag}", flush=True)
    return {"demos": out}

def _local_adg_key():
    import os
    p = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", ".env.local")
    if os.path.exists(p):
        for line in open(p):
            if line.startswith("API_DATA_GOV_KEY="): return line.split("=", 1)[1].strip()
    return ""

@app.local_entrypoint()
def main(step: str = "ingest", states: str = "ny,pa,or,co,fl", only: str = ""):
    import json
    if step == "ingest":
        print("MANIFEST " + json.dumps(ingest.remote(adg_key=_local_adg_key(), only=only), default=str))
    elif step == "measure":
        print("MEASURE " + json.dumps(measure.remote(states=states), default=str))
    elif step == "demo":
        print("DEMO " + json.dumps(demo.remote(states=states), default=str))
