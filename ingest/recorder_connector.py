#!/usr/bin/env python3
"""
RECORDER + CLEAN-COURT connector — build #3 off SOURCE_MAP.md. Adds PLACE-keyed
property + legal records (deeds/sales, liens/UCC) to the unified store, joined to
the parcel spine (the DENSE axis, per the place-axis finding). New canonical types:
property_transaction (deeds/mortgages/sales), lien (liens/UCC), business_litigation
(clean business court — DEFERRED this pass, see below).

COMPLIANCE (this is where the landmines are — strict, err toward exclusion):
  RECORDER = public property records -> CLEAN at property/business level. Individual
  grantor/grantee names are public PROPERTY-RECORD metadata, kept in attrs, NEVER a
  person index; only a clearly-BUSINESS party becomes a searchable entity.
  COURT = mostly landmines -> HARD-EXCLUDE person-level court, personal bankruptcy,
  criminal, person eviction, sealed/juvenile, PACER person-level/ToS-scraping. Only
  the clean BUSINESS slice would qualify, openly available. None surfaced cleanly
  open this pass -> business_litigation DEFERRED (documented), not faked.

SOURCE-AUTHORITY: official recorder / assessor / Secretary-of-State only. Vendor
search portals (GovOS/Tyler/Fidlar) are search-only/ToS -> DEFERRED. No resellers.

Pipeline (same gates, none bypassed): adapter fetch -> COMPLIANCE gate ->
SOURCE-AUTHORITY gate -> schema-map -> QUALITY gate -> normalize (+lineage). Canon
resolution + parcel-spine join run after via resolver.py + spine.py. Bounded LABELED
samples; full depth = a later Modal pass. Lake READ-ONLY. Isolated from production.

Usage: python recorder_connector.py [ingest]
"""
import os, sys, json, re, urllib.request, urllib.parse
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import socrata_connector as S
import duckdb

RAW = os.path.join(S.ROOT, "data", "raw_recorder"); os.makedirs(RAW, exist_ok=True)
LAKE = os.environ.get("PQ_LAKE_DIR", "data/lake/parcels")
BIZ = re.compile(r"\b(LLC|L\.?L\.?C|INC|INCORPORATED|CORP|CORPORATION|CO|COMPANY|LP|LLP|LTD|TRUST|BANK|N\.?A|ASSOC|PARTNERS|HOLDINGS|GROUP|ENTERPRISES|PROPERTIES|REALTY|CAPITAL|FUND)\b", re.I)

def _biz(name):
    """Return the name only if it's clearly a BUSINESS party (keeps persons out of
    the entity index — property-record person names stay as attrs metadata only)."""
    return name if (name and BIZ.search(name)) else None

def _soda(dom, ds, cap, where=None, order=None):
    rows = []; off = 0; page = min(cap, 5000)
    while len(rows) < cap:
        p = {"$limit": page, "$offset": off}
        if where: p["$where"] = where
        if order: p["$order"] = order
        u = f"https://{dom}/resource/{ds}.json?" + urllib.parse.urlencode(p)
        try:
            with urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "public-query research"}), timeout=60) as r:
                d = json.load(r)
        except Exception as e:
            print("  soda err", ds, str(e)[:60]); break
        rows += d
        if len(d) < page: break
        off += page
    return rows[:cap]

# ---------------- ADAPTERS: each returns (meta, rows[]) ----------------
def a_cook_sales():
    rows = _soda("datacatalog.cookcountyil.gov", "wvhk-k5uv", 5000,
                 where="sale_price > 10000", order="sale_date DESC")
    # enrich address from the READ-ONLY lake by PIN (pin == assessor parcel)
    pins = list({r.get("pin") for r in rows if r.get("pin")})
    addr = {}
    if pins:
        con = duckdb.connect()
        con.execute("CREATE TEMP TABLE p(pin VARCHAR)")
        con.executemany("INSERT INTO p VALUES (?)", [(x,) for x in pins])
        for pin, a, c in con.execute(f"""SELECT l.parcel, any_value(l.situs_addr), any_value(l.situs_city)
            FROM read_parquet('{LAKE}/IL/Cook.parquet') l JOIN p ON l.parcel=p.pin
            WHERE l.situs_addr IS NOT NULL GROUP BY 1""").fetchall():
            addr[pin] = (a, c)
    out = []
    for r in rows:
        a, c = addr.get(r.get("pin"), (None, None))
        party = _biz(r.get("buyer_name")) or _biz(r.get("seller_name"))
        out.append({"rid": r.get("row_id") or r.get("doc_no"), "entity_raw": party,
            "address_raw": (f"{a} {c}" if a else None), "lat": None, "lon": None,   # street+city only (base() strips at street suffix; state from jurisdiction)
            "date_raw": (r.get("sale_date") or "")[:10], "status": r.get("deed_type"),
            "amount": r.get("sale_price"), "title_raw": "Recorded property sale",
            "attrs": {"pin": r.get("pin"), "doc_no": r.get("doc_no"), "deed_type": r.get("deed_type") or r.get("mydec_deed_type"),
                      "buyer": r.get("buyer_name"), "seller": r.get("seller_name"), "sale_price": r.get("sale_price")}})
    return ({"source": "cook_sales", "type": "property_transaction", "jur": "Cook County, IL",
             "license": "Cook County Assessor's Office (public property records)"}, out)

def a_ct_sales():
    rows = _soda("data.ct.gov", "5mzw-sjtu", 5000, where="saleamount > 1000", order="daterecorded DESC")
    out = []
    for r in rows:
        out.append({"rid": r.get("serialnumber"), "entity_raw": None,
            "address_raw": " ".join(x for x in [r.get("address"), r.get("town")] if x) or None,  # NB: NOT ' CT' — the state code collides with street-suffix CT (Court); state comes from jurisdiction
            "lat": None, "lon": None, "date_raw": (r.get("daterecorded") or "")[:10],
            "status": r.get("propertytype"), "amount": r.get("saleamount"), "title_raw": "Recorded real estate sale",
            "attrs": {"town": r.get("town"), "sale_amount": r.get("saleamount"), "assessed_value": r.get("assessedvalue"),
                      "property_type": r.get("propertytype"), "residential_type": r.get("residentialtype"), "list_year": r.get("listyear")}})
    return ({"source": "ct_sales", "type": "property_transaction", "jur": "Connecticut (statewide)",
             "license": "Connecticut Office of Policy and Management (public real estate sales)"}, out)

def a_co_ucc():
    rows = _soda("data.colorado.gov", "8upq-58vz", 5000, where="recordstatuscode='A'")
    out = []
    for r in rows:
        nm = r.get("organizationname")
        out.append({"rid": (r.get("fileid") or "") + "-" + (r.get("debtorid") or ""), "entity_raw": _biz(nm) or nm,
            "address_raw": " ".join(x for x in [r.get("address1"), r.get("city")] if x) or None,  # street+city; state from jurisdiction
            "lat": None, "lon": None, "date_raw": None, "status": r.get("recordstatus"), "amount": None,
            "title_raw": "UCC lien — debtor", "attrs": {"debtor": nm, "action": r.get("actiontype"),
                      "record_status": r.get("recordstatus"), "file_id": r.get("fileid")}})
    return ({"source": "co_ucc", "type": "lien", "jur": "Colorado (statewide)",
             "license": "Colorado Department of State / CDOS (public UCC filings)"}, out)

def a_ct_ucc():
    rows = _soda("data.ct.gov", "xfev-8smz", 5000, order="dt_accept DESC")
    out = []
    for r in rows:
        nm = r.get("debtor_nm_bus")
        out.append({"rid": r.get("id_lien_flng_nbr") or r.get("id_ucc_flng_nbr"), "entity_raw": _biz(nm) or nm,
            "address_raw": " ".join(x for x in [r.get("debtor_ad_str1"), r.get("debtor_ad_city")] if x) or None,  # street+city (avoid CT/Court collision); state from jurisdiction
            "lat": None, "lon": None, "date_raw": (r.get("dt_accept") or "")[:10], "status": r.get("lien_status"),
            "amount": None, "title_raw": "UCC lien filing — " + (r.get("cd_flng_type") or ""),
            "attrs": {"debtor": nm, "secured_party": r.get("sec_party_nm_bus"), "filing_type": r.get("cd_flng_type"),
                      "lien_status": r.get("lien_status"), "filing_number": r.get("id_ucc_flng_nbr")}})
    return ({"source": "ct_ucc", "type": "lien", "jur": "Connecticut (statewide)",
             "license": "Connecticut Secretary of the State (public UCC lien filings)"}, out)

ADAPTERS = [a_cook_sales, a_ct_sales, a_co_ucc, a_ct_ucc]

# DEFERRED (honest coverage accounting)
DEFERRED = [
  {"source": "NYC ACRIS (deeds/mortgages/liens)", "reason": "Official & open (Socrata), and the lake taps it on Modal — but ACRIS documents are keyed by BBL with NO street address in Master/Legals. Address enrichment needs NYC-borough parcels (BBL->situs), which are NOT in this serving lake extract (the lake's NY files are upstate DEEP-build counties with null parcel ids). ACRIS is a Modal bulk candidate, not a bounded live-address adapter this pass."},
  {"source": "County recorder vendor portals (GovOS/kofile, Tyler/Eagle, Fidlar/Landmark)", "reason": "The dominant recorder access pattern (see data/ref/recorder-catalog.json): search-only web portals, no open bulk/API, ToS-restrict scraping. Not ingestable cleanly. Deferred."},
  {"source": "FL county Official Records (deeds/mortgages/liens)", "reason": "Mostly vendor portals; FL DOR assessment is already in the lake. Statewide official-records bulk is a Modal candidate, not a live adapter this pass."},
  {"source": "business_litigation / business bankruptcy (court)", "reason": "COURT = landmines. Business bankruptcy/litigation live in PACER (paid, ToS-restricts scraping, and dockets are person-level-mixed). No clean OPEN business-ONLY court dataset surfaced via the open-data catalogs this pass. HARD-EXCLUDE all person-level court/criminal/eviction/personal-bankruptcy; DEFER business court until a clean official open source is verified. Zero ingested (not faked)."},
]

def normalize(rawp, source, dtype, jur, lic):
    con = S._con()
    con.execute(f"""CREATE OR REPLACE TABLE t AS
    WITH r AS (SELECT unnest(rows) x FROM read_json('{rawp}', columns={{'rows':
      'STRUCT(rid VARCHAR, entity_raw VARCHAR, address_raw VARCHAR, lat VARCHAR, lon VARCHAR, date_raw VARCHAR, status VARCHAR, amount VARCHAR, title_raw VARCHAR, attrs VARCHAR)[]'}})),
    e AS (SELECT x.rid rid, x.entity_raw ent, x.address_raw addr, TRY_CAST(x.lat AS DOUBLE) lat,
                 TRY_CAST(x.lon AS DOUBLE) lon, x.date_raw dr, x.status stt, x.amount amt, x.title_raw ttl, x.attrs attrs FROM r
          WHERE x.address_raw IS NOT NULL OR x.entity_raw IS NOT NULL)
    SELECT 'recorder:{source}:'||e.rid record_id, 'recorder:{source}' dataset, '{dtype}' dataset_type,
      '{jur}' jurisdiction,
      CASE WHEN e.addr IS NOT NULL THEN 'place' ELSE 'entity' END key_type,
      collapse(coalesce(nullif(e.ttl,''),'{dtype}'))||CASE WHEN e.ent IS NOT NULL THEN ' — '||collapse(e.ent)
        WHEN e.addr IS NOT NULL THEN ' — '||collapse(e.addr) ELSE '' END title,
      TRY_CAST(e.dr AS DATE) event_date, collapse(e.addr) address, base(e.addr) address_base,
      NULL parcel, e.lat, e.lon, collapse(e.ent) entity_name, entkey(e.ent) entity_key,
      collapse(e.stt) status, TRY_CAST(e.amt AS DOUBLE) amount, e.attrs attributes,
      '{source}' source_dataset, 'https://public-query/recorder/{source}' source_url,
      '{lic.replace(chr(39),chr(32))}' source_license,
      CASE WHEN e.addr IS NOT NULL AND e.ent IS NOT NULL THEN 'property+business_party'
           WHEN e.addr IS NOT NULL THEN 'property_record' ELSE 'business_party' END provenance,
      CASE WHEN e.addr IS NOT NULL THEN 0.9 ELSE 0.8 END confidence, '{S.NOW}' pulled_at
    FROM e""")
    con.execute(f"COPY t TO '{S.OUT}/rec_{source}.parquet' (FORMAT PARQUET)")
    return con.execute("SELECT count(*) FROM t").fetchone()[0]

# hard person-level exclusion for THIS connector (be strict)
PERSON_COURT = re.compile(r"\b(criminal|arrest|inmate|booking|eviction|personal bankruptcy|individual debtor|juvenile|sealed|divorce|custody|protective order|traffic|dui|small claims)\b", re.I)

def run():
    manifest = []
    for adapter in ADAPTERS:
        meta, rows = adapter()
        src, dtype, jur, lic = meta["source"], meta["type"], meta["jur"], meta["license"]
        # COMPLIANCE GATE (strict): standard gate + hard person-level court check
        v, why = S.compliance(f"{src} {dtype}", dtype, [], list((rows[0]["attrs"].keys() if rows else [])))
        if v != "accept" or PERSON_COURT.search(f"{src} {lic}"):
            manifest.append({"source": src, "ingested": 0, "note": f"compliance REJECT/DEFER: {why}"}); print(f"  GATED {src}"); continue
        # SOURCE-AUTHORITY GATE: official recorder/assessor/SoS only
        if not any(k in lic.lower() for k in ["assessor", "recorder", "secretary of state", "secretary of the state", "department of state", "policy and management", "cdos", "clerk"]):
            manifest.append({"source": src, "ingested": 0, "note": f"source-authority REJECT: '{lic}'"}); continue
        # QUALITY GATE: must carry a place (address) or a business entity
        good = [r for r in rows if r.get("address_raw") or r.get("entity_raw")]
        if len(good) < 0.30 * max(len(rows), 1):
            manifest.append({"source": src, "ingested": 0, "note": f"QUALITY REJECT: {len(good)}/{len(rows)} keyed"}); continue
        for i, r in enumerate(good):
            r["rid"] = f"{r.get('rid') or 'na'}-{i}"   # unique: serial/filing numbers repeat across parties
            r["attrs"] = json.dumps({k: v for k, v in (r.get("attrs") or {}).items() if v}, default=str)
        rawp = f"{RAW}/{src}.json"; json.dump({"rows": good}, open(rawp, "w"))
        n = normalize(rawp, src, dtype, jur, lic)
        with_addr = sum(1 for r in good if r.get("address_raw"))
        with_biz = sum(1 for r in good if r.get("entity_raw"))
        manifest.append({"source": src, "dataset": f"recorder:{src}", "type": dtype, "jurisdiction": jur,
                         "license": lic, "ingested": n, "pulled": len(rows),
                         "with_address": with_addr, "with_business_party": with_biz, "sample": True})
        print(f"  {src:12} {dtype:20} {jur:22} kept {n}/{len(rows)} (addr {with_addr}, biz {with_biz})")
    out = {"generated": S.NOW,
           "ingested": [m for m in manifest if m.get("ingested", 0) > 0],
           "gated": [m for m in manifest if m.get("ingested", 0) == 0],
           "deferred": DEFERRED,
           "coverage_note": f"{sum(1 for m in manifest if m.get('ingested',0)>0)} official recorder/lien sources ingested (bounded samples); court DEFERRED (landmines); vendor portals + ACRIS-bulk deferred. NOT national."}
    json.dump(out, open(f"{S.MAN}/recorder_manifest.json", "w"), indent=1)
    print(f"\nCOVERAGE: {out['coverage_note']}")
    S.rebuild_store()

if __name__ == "__main__":
    run()
