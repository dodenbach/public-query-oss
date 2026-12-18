"""SEC EDGAR companyfacts adapter — CIK-keyed public-company entity + financials.

Role: ID-CARRIER / entity (+ EVENT layer). One companyfacts JSON per filer
(data.sec.gov/api/xbrl/companyfacts/CIK##########.json), ~15K reporting companies
in the staged bundle (~1.4GB) -> MODAL BATCH. BIZ-SAFE (entityName is the
registrant company; companyfacts carries no natural persons).

Nested JSON, NOT CSV -> this adapter exposes process(doc) (not normalize(row));
the Modal batch script iterates the bundle and calls process() per file.

Emits three streams:
  1. records      -> ONE entity row per CIK (headline latest-annual financials in
                     a SAFE coded/numeric attributes allowlist).
  2. strong_edges -> record --cik--> CIK (10-digit), the rail into external_ids /
                     EDGAR / gleif_lei bridges.
  3. events        -> curated annual (10-K / FY) financial facts as event records
                     (dataset federal:sec_financials): the revenue/assets-over-time
                     event layer. Deduped by (concept,end) preferring latest filing.

Structure CONFIRMED against the live Apple facts JSON (CIK 320193, 2026-08-20):
  {cik, entityName, facts: {"us-gaap": {Concept: {label, units: {USD:[{start,end,
   val,accn,fy,fp,form,filed,frame}]}}}}}
"""
from __future__ import annotations

DATASET = "federal:sec_companyfacts"
EVENT_DATASET = "federal:sec_financials"
DATASET_TYPE = "public_company"
PERSON_SAFETY = "BIZ"

# Headline concepts for the entity row + the event stream. Revenue has two common
# tags across the taxonomy generations; we take whichever the filer used.
_REVENUE = ("RevenueFromContractWithCustomerExcludingAssessedTax", "Revenues",
            "SalesRevenueNet")
_EVENT_CONCEPTS = {
    "Assets": "assets",
    "Liabilities": "liabilities",
    "StockholdersEquity": "stockholders_equity",
    "NetIncomeLoss": "net_income",
    "CashAndCashEquivalentsAtCarryingValue": "cash",
}


def _days(start: str, end: str):
    """Whole days between two ISO dates, or None if unparseable."""
    try:
        import datetime as _dt
        a = _dt.date.fromisoformat(start)
        b = _dt.date.fromisoformat(end)
        return (b - a).days
    except Exception:
        return None


def _annual_usd(gaap: dict, concept: str):
    """Deduped annual (10-K / FY) USD facts for one concept, latest filing wins.

    A 10-K's XBRL carries sub-annual comparatives tagged fp=FY, so fp alone is not
    enough. Flow concepts (have a `start`) must span ~a full year (350-380 days);
    instant balance-sheet concepts (no `start`) are kept as-of their period end.
    """
    node = gaap.get(concept)
    if not node:
        return {}
    usd = (node.get("units") or {}).get("USD")
    if not usd:
        return {}
    best: dict = {}
    for f in usd:
        if not (f.get("form") or "").startswith("10-K") or f.get("fp") != "FY":
            continue
        end, val, start = f.get("end"), f.get("val"), f.get("start")
        if not end or val is None:
            continue
        if start is not None:                      # flow concept -> require ~annual span
            n = _days(start, end)
            if n is None or not (350 <= n <= 380):
                continue
        prev = best.get(end)
        if prev is None or (f.get("filed") or "") > (prev.get("filed") or ""):
            best[end] = f
    return best


def _latest(best: dict):
    if not best:
        return None
    end = max(best)
    return best[end]


def process(doc: dict) -> dict:
    """One companyfacts document -> {records, strong_edges, events}."""
    cik_raw = doc.get("cik")
    name = (doc.get("entityName") or "").strip()
    if cik_raw is None or not name:
        return {"records": [], "strong_edges": [], "events": []}
    cik10 = str(cik_raw).zfill(10)
    rid = f"{DATASET}:{cik10}"
    gaap = (doc.get("facts") or {}).get("us-gaap") or {}

    # headline revenue (first tag the filer actually used)
    rev_best = {}
    for tag in _REVENUE:
        rev_best = _annual_usd(gaap, tag)
        if rev_best:
            break
    rev_latest = _latest(rev_best)
    assets_latest = _latest(_annual_usd(gaap, "Assets"))

    record = {
        "record_id": rid,
        "dataset": DATASET,
        "dataset_type": DATASET_TYPE,
        "entity_name": name,
        "jurisdiction": None,
        "address": None,
        "address_base": None,
        "parcel": None,
        "event_date": rev_latest.get("filed") if rev_latest else None,
        "amount": rev_latest.get("val") if rev_latest else None,   # latest annual revenue
        "geometry": None,
        "attributes": {                                            # SAFE: coded/numeric only
            "cik": cik10,
            "latest_fy": rev_latest.get("fy") if rev_latest else None,
            "latest_revenue": rev_latest.get("val") if rev_latest else None,
            "latest_assets": assets_latest.get("val") if assets_latest else None,
            "revenue_period_end": rev_latest.get("end") if rev_latest else None,
        },
    }

    edge = {
        "from_record": rid,
        "id_type": "cik",
        "id_value": cik10,
        "entity_name": name,
    }

    # event layer: curated annual financials over time
    events = []
    concepts = {"Revenues": "revenue", **_EVENT_CONCEPTS}
    for concept, slug in concepts.items():
        best = _annual_usd(gaap, concept) if concept != "Revenues" else rev_best
        for end, f in best.items():
            events.append({
                "record_id": f"{EVENT_DATASET}:{cik10}:{slug}:{end}",
                "dataset": EVENT_DATASET,
                "dataset_type": "financial_metric",
                "entity_name": name,
                "jurisdiction": None,
                "address": None,
                "address_base": None,
                "parcel": None,
                "event_date": end,
                "amount": f.get("val"),
                "geometry": None,
                "attributes": {
                    "cik": cik10,
                    "metric": slug,
                    "fy": f.get("fy"),
                    "fp": f.get("fp"),
                    "form": f.get("form"),
                    "accn": f.get("accn"),
                },
            })
    return {"records": [record], "strong_edges": [edge], "events": events}
