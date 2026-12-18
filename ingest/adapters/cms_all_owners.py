"""CMS All-Owners adapter — Medicare provider OWNERSHIP EDGES (the rare primitive).

Role: OWNERSHIP EDGES. 6 provider-type files (Hospital / SNF / HHA / Hospice /
FQHC / RHC) from data.cms.gov. Each row = one owner stake in one Medicare-enrolled
facility. PERSON-BEARING: individual owners carry FIRST/MIDDLE/LAST NAME - OWNER
and a personal ADDRESS - OWNER -> hardest person-safety case, GATED on review's
3-assertion parity review before any publish.

Emits (via process(row), because facilities repeat across owner rows and the
ownership edge is a relationship edge, not a strong-ID edge):
  - facility_record -> the Medicare-enrolled facility (org, biz-safe), keyed by
    CMS ASSOCIATE ID. Deduped by the caller (repeats once per owner).
  - ownership_edge  -> owner --owns(pct)--> facility. Owner side:
      * TYPE=O (organization): name via store._mask_name (orgs pass through),
        owner CMS associate id as the join, org-type coded flags in attributes.
      * TYPE=I (individual): name collapses to WITHHELD; NO owner name, DBA, or
        owner address is emitted anywhere. Only the pct/role/coded signal survives.

INVARIANT (ga_dekalb): no raw person-bearing source field in ANY emitted column.
FIRST/MIDDLE/LAST NAME - OWNER, ADDRESS LINE 1/2 - OWNER, DOING BUSINESS AS - OWNER
are NEVER emitted for individuals; owner name only ever appears post-_mask_name.

Real header (data.cms.gov *_All_Owners_*.csv, verified 2026-08-20):
ENROLLMENT ID, ASSOCIATE ID, ORGANIZATION NAME, ASSOCIATE ID - OWNER, TYPE - OWNER,
ROLE CODE - OWNER, ROLE TEXT - OWNER, ASSOCIATION DATE - OWNER, FIRST/MIDDLE/LAST
NAME - OWNER, TITLE - OWNER, ORGANIZATION NAME - OWNER, DOING BUSINESS AS NAME -
OWNER, ADDRESS ... - OWNER, PERCENTAGE OWNERSHIP, <type-flag booleans> - OWNER.
"""
from __future__ import annotations

DATASET = "federal:cms_facility"
DATASET_TYPE = "healthcare_facility"
PERSON_SAFETY = "PERSON"  # individual owners present -> mask + gated review

# Coded owner-type flags: all "Y"/"N"/blank, safe to emit for any owner type.
_TYPE_FLAGS = {
    "CORPORATION - OWNER": "corporation",
    "LLC - OWNER": "llc",
    "MEDICAL PROVIDER SUPPLIER - OWNER": "medical_provider",
    "MANAGEMENT SERVICES COMPANY - OWNER": "management_services",
    "MEDICAL STAFFING COMPANY - OWNER": "medical_staffing",
    "HOLDING COMPANY - OWNER": "holding_company",
    "INVESTMENT FIRM - OWNER": "investment_firm",
    "FINANCIAL INSTITUTION - OWNER": "financial_institution",
    "CONSULTING FIRM - OWNER": "consulting_firm",
    "FOR PROFIT - OWNER": "for_profit",
    "NON PROFIT - OWNER": "non_profit",
    "PRIVATE EQUITY COMPANY - OWNER": "private_equity",
    "REIT - OWNER": "reit",
    "CHAIN HOME OFFICE - OWNER": "chain_home_office",
}


def _iso(d: str) -> str | None:
    d = (d or "").strip()
    # CMS association dates are mm/dd/yyyy
    if "/" in d:
        try:
            m, day, y = d.split("/")
            return f"{int(y):04d}-{int(m):02d}-{int(day):02d}"
        except Exception:
            return None
    return None


def facility_record(row: dict) -> dict | None:
    """The Medicare-enrolled facility node (org, biz-safe). Dedup by associate id."""
    aid = (row.get("ASSOCIATE ID") or "").strip()
    name = (row.get("ORGANIZATION NAME") or "").strip()
    if not aid or not name:
        return None
    return {
        "record_id": f"{DATASET}:{aid}",
        "dataset": DATASET,
        "dataset_type": DATASET_TYPE,
        "entity_name": name,                       # facility org (institutional)
        "jurisdiction": None,
        "address": None,
        "address_base": None,
        "parcel": None,
        "event_date": None,
        "amount": None,
        "geometry": None,
        "attributes": {
            "cms_associate_id": aid,
            "enrollment_id": (row.get("ENROLLMENT ID") or "").strip(),
        },
    }


def ownership_edge(row: dict, store) -> dict | None:
    """owner --owns--> facility. store REQUIRED (byte-identical _mask_name)."""
    fac_aid = (row.get("ASSOCIATE ID") or "").strip()
    if not fac_aid:
        return None
    otype = (row.get("TYPE - OWNER") or "").strip().upper()

    if otype.startswith("O"):                      # organization owner
        raw = (row.get("ORGANIZATION NAME - OWNER") or "").strip()
        masked, kind = store._mask_name(raw) if raw else (store.WITHHELD, "individual")
        owner_name = masked
        owner_id = (row.get("ASSOCIATE ID - OWNER") or "").strip() or None
    else:                                          # source TYPE declares individual (or non-org)
        # SOURCE PERSON-TYPE IS THE AUTHORITY, and it outranks shape. NEVER route a
        # typed individual through _mask_name: the shape mask KEEPS names whose surname
        # is a business token (CHURCH, LEEK, COUNCIL, ABBOTT, MOORE...), leaking real
        # people (review's parity finding, 2026-08-20). Hard-withhold, no PII.
        owner_name = store.WITHHELD
        owner_id = None                            # never emit an individual's CMS owner id as a join key

    pct = (row.get("PERCENTAGE OWNERSHIP") or "").strip()
    edge = {
        "to_id_type": "cms_associate_id",
        "to_id": fac_aid,
        "to_name": (row.get("ORGANIZATION NAME") or "").strip(),
        "from_owner_name": owner_name,             # already masked (WITHHELD for individuals)
        "from_owner_id_type": "cms_associate_id" if owner_id else None,
        "from_owner_id": owner_id,
        "edge": "owned_by",
        "source": "cms_all_owners",
        "pct": pct or None,
        "role": (row.get("ROLE TEXT - OWNER") or "").strip() or None,
        "owner_type": "organization" if otype.startswith("O") else "individual",
        "association_date": _iso(row.get("ASSOCIATION DATE - OWNER") or ""),
        "flags": [slug for hdr, slug in _TYPE_FLAGS.items()
                  if (row.get(hdr) or "").strip().upper() == "Y"],
    }
    return edge


def process(row: dict, store) -> dict:
    """One row -> facility node + ownership edge, with EVERY name field routed
    through the byte-identical serve mask (facility/org names that are person-shaped,
    e.g. a clinic named after a person, collapse to WITHHELD exactly as serve-side)."""
    fr = facility_record(row)
    if fr and fr.get("entity_name"):
        fr["entity_name"] = store._mask_name(fr["entity_name"])[0]
    edge = ownership_edge(row, store)          # from_owner_name already masked inside
    if edge and edge.get("to_name"):
        edge["to_name"] = store._mask_name(edge["to_name"])[0]
    return {"facility_record": fr, "ownership_edge": edge}
