"""FDIC branch-locations adapter (first proof of the reusable ingest pattern).

Role: ID-CARRIER / facility. ~80K bank BRANCHES (institution-level federal:fdic is
already served; this is the net-new branch layer). BIZ-SAFE (bank names are
institutional) -> no individual mask, but goes through the same normalize+publish spine.

Emits two streams, per the identifier-edge-first rule:
  1. records      -> one served row per branch (a Place/facility)
  2. strong_edges -> branch UNINUM  --cert-->  FDIC institution (CERT), for canonical_map

normalize(row) is the ONLY family-specific code; the spine (read/mask/resolve/publish)
is shared. Dry-run here: no write to the served store.
"""
from __future__ import annotations

DATASET = "federal:fdic_branch"
DATASET_TYPE = "financial_institution"
PERSON_SAFETY = "BIZ"  # biz-safe by construction; skip individual mask (still title-exempt aware)


def _addr(row: dict) -> str:
    parts = [row.get("ADDRESS"), row.get("ADDRESS2"), row.get("CITY"),
             row.get("STALP"), row.get("ZIP")]
    return ", ".join(p.strip() for p in parts if p and p.strip())


def _iso(md: str) -> str | None:
    # ESTYMD is mm/dd/yyyy
    if not md or "/" not in md:
        return None
    try:
        m, d, y = md.split("/")
        return f"{int(y):04d}-{int(m):02d}-{int(d):02d}"
    except Exception:
        return None


def normalize(row: dict) -> dict | None:
    uninum = (row.get("UNINUM") or "").strip()
    name = (row.get("NAME") or "").strip()
    if not uninum or not name:
        return None  # a branch with no unique id / no institution name is unusable
    lat, lon = (row.get("LATITUDE") or "").strip(), (row.get("LONGITUDE") or "").strip()
    geometry = None
    try:
        if lat and lon:
            geometry = f"POINT({float(lon)} {float(lat)})"
    except Exception:
        geometry = None
    return {
        "record_id": f"{DATASET}:{uninum}",
        "dataset": DATASET,
        "dataset_type": DATASET_TYPE,
        "entity_name": name,                       # the bank (institutional)
        "jurisdiction": (row.get("STNAME") or "").strip(),
        "address": _addr(row),
        "address_base": (row.get("ADDRESS") or "").strip(),
        "parcel": None,                            # address-joins to the parcel spine downstream
        "event_date": _iso(row.get("ESTYMD") or ""),   # branch established
        "amount": None,
        "geometry": geometry,
        "attributes": {
            "cert": (row.get("CERT") or "").strip(),
            "office_name": (row.get("OFFNAME") or "").strip(),
            "service_type": (row.get("SERVTYPE_DESC") or "").strip(),
            "county": (row.get("COUNTY") or "").strip(),
            "stcnty_fips": (row.get("STCNTY") or "").strip(),
            "main_office": (row.get("MAINOFF") or "").strip() == "1",
            "cbsa": (row.get("CBSA_METRO_NAME") or "").strip(),
        },
    }


def strong_edge(row: dict) -> dict | None:
    """Identifier-edge-first: link this branch record to the FDIC institution by CERT."""
    cert = (row.get("CERT") or "").strip()
    uninum = (row.get("UNINUM") or "").strip()
    if not cert or not uninum:
        return None
    return {
        "from_record": f"{DATASET}:{uninum}",
        "id_type": "fdic_cert",
        "id_value": cert,
        "entity_name": (row.get("NAME") or "").strip(),
    }
