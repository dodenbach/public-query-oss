"""GLEIF LEI Level-1 (golden copy) adapter — named legal-entity records.

Role: ID-CARRIER / entity. ~3.4M LEIs (358K US). BIZ-SAFE BY CONSTRUCTION: GLEIF
policy admits legal entities only, never natural persons -> entity_name is the
registered LegalName, no individual mask. Pairs with gleif_rr.py (hierarchy EDGES)
so the parent/child LEIs there resolve to these named entities.

Emits:
  1. records      -> one row per LEI (a business/legal entity)
  2. strong_edges -> record --lei--> LEI, the moat rail that joins the served
                     external_ids bridge (228K), gleif_rr hierarchy, and EDGAR CIK.

OVERLAP: extends the served external_ids/GLEIF bridge — publish UPSERTs by LEI,
does not create a parallel entity set.

SCHEMA: LEI-CDF v2.1 golden-copy CSV (dotted flattened-XML headers, same
convention gleif_rr.py already consumes). Header CONFIRMED against review's
staged staging/raw/gleif_lei/ file before the gated run (asked 2026-08-20); the
maps below are the canonical published LEI-CDF columns.
"""
from __future__ import annotations

DATASET = "federal:gleif_lei"   # global registry; keyed here under the federal/identifier namespace
DATASET_TYPE = "business_entity"
PERSON_SAFETY = "BIZ"  # legal entities only by GLEIF policy

_LEI_LEN = 20


def _addr(row: dict) -> str:
    parts = [
        row.get("Entity.LegalAddress.FirstAddressLine"),
        row.get("Entity.LegalAddress.City"),
        row.get("Entity.LegalAddress.Region"),
        row.get("Entity.LegalAddress.Country"),
        row.get("Entity.LegalAddress.PostalCode"),
    ]
    return ", ".join(p.strip() for p in parts if p and p.strip())


def _iso(d: str) -> str | None:
    # GLEIF dates are ISO-8601, often with a T/timezone suffix; keep the date part.
    d = (d or "").strip()
    if len(d) >= 10 and d[4] == "-" and d[7] == "-":
        return d[:10]
    return None


def normalize(row: dict) -> dict | None:
    lei = (row.get("LEI") or "").strip()
    name = (row.get("Entity.LegalName") or "").strip()
    if len(lei) != _LEI_LEN or not name:
        return None  # fail closed on malformed LEI / missing name
    return {
        "record_id": f"{DATASET}:{lei}",
        "dataset": DATASET,
        "dataset_type": DATASET_TYPE,
        "entity_name": name,                       # LegalName (legal entity, never a person)
        "jurisdiction": (row.get("Entity.LegalJurisdiction") or "").strip(),
        "address": _addr(row),
        "address_base": (row.get("Entity.LegalAddress.FirstAddressLine") or "").strip(),
        "parcel": None,
        "event_date": _iso(row.get("Registration.InitialRegistrationDate") or ""),
        "amount": None,
        "geometry": None,
        "attributes": {                            # SAFE allowlist: codes/status only
            "entity_status": (row.get("Entity.EntityStatus") or "").strip(),
            "registration_status": (row.get("Registration.RegistrationStatus") or "").strip(),
            "legal_form": (row.get("Entity.LegalForm.EntityLegalFormCode") or "").strip(),
            "entity_category": (row.get("Entity.EntityCategory") or "").strip(),
            "hq_country": (row.get("Entity.HeadquartersAddress.Country") or "").strip(),
            "managing_lou": (row.get("Registration.ManagingLOU") or "").strip(),
            "last_update": _iso(row.get("Registration.LastUpdateDate") or ""),
        },
    }


def strong_edge(row: dict) -> dict | None:
    """Identifier-edge-first: the LEI rail (joins external_ids, gleif_rr, EDGAR)."""
    lei = (row.get("LEI") or "").strip()
    name = (row.get("Entity.LegalName") or "").strip()
    if len(lei) != _LEI_LEN or not name:
        return None
    return {
        "from_record": f"{DATASET}:{lei}",
        "id_type": "lei",
        "id_value": lei,
        "entity_name": name,
    }
