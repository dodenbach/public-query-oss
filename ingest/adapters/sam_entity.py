"""SAM.gov Entity Management (Public Monthly V2) adapter — the UEI/CAGE rail.

Role: ID-CARRIER / entity. All federal registrants (~895K), keyed by UEI + CAGE:
the strongest federal identifier rail (joins the served federal:sam_entity 753K =
REFRESH/UPSERT, not a new dataset, and the owner->strong-ID bridge). PERSON-BEARING:
sole proprietorships (entity structure 2J) put a natural-person name in the LEGAL
name (field 11) and DBA (12) -> both route through the serve mask; GATED on builder
2's parity review.

Format (verified from staged bytes, 2026-08-20): SAM_PUBLIC_MONTHLY_V2_*.dat,
pipe-delimited, NO header, 142 fields/record, ~ as multi-value sub-delimiter.
Line 1 = "BOF PUBLIC V2 ..." sentinel, last line = matching "EOF ..." trailer;
the runner skips both.

CRITICAL PARITY HARD-STOP: fields 46+ are POC blocks (Gov Business POC / Electronic
Business POC / Past Performance POC first+last names, titles, personal addresses).
Those are contact PERSONS with no entity_name route. This adapter reads ONLY the
enumerated positions <= 45 and NOTHING at >= 46. The DBA is DROPPED (marginal value,
sole-prop person risk); only the coded/numeric allowlist + masked legal name ship.

Positions (0-indexed, builder-2 verified): 0 UEI · 3 CAGE · 5 status(A=active) ·
6 purpose code · 7 initial reg date YYYYMMDD · 8 expiration · 9 last update ·
10 activation · 11 LEGAL NAME · 12 DBA · 15 phys line1 · 16 line2 · 17 city ·
18 state · 19 zip5 · 20 zip4 · 21 country · 22 cong district · 24 business start ·
25 fiscal year end MMDD · 27 entity structure code · 28 state of incorp ·
29 country of incorp · 31 business-type ~-list · 32 primary NAICS · 34 NAICS ~-list.
"""
from __future__ import annotations

DATASET = "federal:sam_entity"
DATASET_TYPE = "federal_registrant"
PERSON_SAFETY = "PERSON"  # sole-prop legal names -> mask + gated review
N_FIELDS = 142


def _iso8(d: str) -> str | None:
    d = (d or "").strip()
    if len(d) == 8 and d.isdigit() and d != "00000000":
        return f"{d[:4]}-{d[4:6]}-{d[6:8]}"
    return None


def _tilde(v: str) -> list[str]:
    return [p for p in (v or "").strip().split("~") if p]


def _f(fields: list[str], i: int) -> str:
    return fields[i].strip() if i < len(fields) else ""


def normalize(fields: list[str]) -> dict | None:
    if len(fields) != N_FIELDS:
        return None
    uei = _f(fields, 0)
    legal = _f(fields, 11)
    if not uei or not legal:
        return None
    addr_parts = [_f(fields, 15), _f(fields, 16), _f(fields, 17),
                  _f(fields, 18), _f(fields, 19)]
    return {
        "record_id": f"{DATASET}:{uei}",
        "dataset": DATASET,
        "dataset_type": DATASET_TYPE,
        "entity_name": legal,                      # field 11 -> runner masks (2J sole-props withhold)
        "jurisdiction": _f(fields, 18),            # physical state
        "address": ", ".join(p for p in addr_parts if p),
        "address_base": _f(fields, 15),
        "parcel": None,
        "event_date": _iso8(_f(fields, 7)),        # initial registration
        "amount": None,
        "geometry": None,
        "attributes": {                            # SAFE allowlist: codes / dates / ids only (<=45)
            "uei": uei,
            "cage": _f(fields, 3),
            "status": _f(fields, 5),
            "purpose_code": _f(fields, 6),
            "expiration_date": _iso8(_f(fields, 8)),
            "last_update": _iso8(_f(fields, 9)),
            "entity_structure": _f(fields, 27),
            "state_of_incorporation": _f(fields, 28),
            "country_of_incorporation": _f(fields, 29),
            "business_types": _tilde(_f(fields, 31)),
            "primary_naics": _f(fields, 32),
            "naics_codes": _tilde(_f(fields, 34)),
            "congressional_district": _f(fields, 22),
            "business_start_date": _iso8(_f(fields, 24)),
            "fiscal_year_end": _f(fields, 25),
        },
    }


def strong_edges(fields: list[str]) -> list[dict]:
    """Two identifier rails per registrant: UEI (primary) and CAGE (secondary)."""
    if len(fields) != N_FIELDS:
        return []
    uei = _f(fields, 0)
    legal = _f(fields, 11)
    if not uei or not legal:
        return []
    rid = f"{DATASET}:{uei}"
    edges = [{"from_record": rid, "id_type": "uei", "id_value": uei, "entity_name": legal}]
    cage = _f(fields, 3)
    if cage:
        edges.append({"from_record": rid, "id_type": "cage", "id_value": cage,
                      "entity_name": legal})
    return edges
