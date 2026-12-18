"""LA City active business registrations adapter (bonus, MIXED person-safety).

Role: entity / place. ~633,782 LA City business tax registrations keyed by
LOCATION ACCOUNT #. MIXED: BUSINESS NAME is UNTYPED and carries sole-prop person
names (e.g. "RICHARD JOHN SHERMAN"), so BOTH name columns route through the shape
mask, fail-closed (the same accepted classifier-backlog residual as SAM 2J — no
source-type authority column here).

Positional read (builder-2 verified 16 cols, header row): 0 LOCATION ACCOUNT # ·
1 BUSINESS NAME · 2 DBA NAME · 3 STREET · 4 CITY · 5 ZIP · 6 LOCATION DESCRIPTION ·
7-9 MAILING · 10 NAICS · 11 NAICS DESC · 12 COUNCIL DISTRICT · 13 START DATE ·
14 END DATE · 15 LOCATION "(lat, lon)".
"""
from __future__ import annotations

DATASET = "city:la_active_business"
DATASET_TYPE = "business_registration"
PERSON_SAFETY = "MIXED"


def _f(fields, i):
    return fields[i].strip() if i < len(fields) and fields[i] else ""


def _geom(loc: str):
    loc = (loc or "").strip().strip("()")
    if "," not in loc:
        return None
    try:
        lat, lon = [float(x) for x in loc.split(",")[:2]]
        return f"POINT({lon} {lat})"
    except Exception:
        return None


def normalize(fields: list) -> dict | None:
    acct = _f(fields, 0)
    name = _f(fields, 1)
    if not acct or not name:
        return None
    addr = [_f(fields, 3), _f(fields, 4), _f(fields, 5)]
    return {
        "record_id": f"{DATASET}:{acct}",
        "dataset": DATASET,
        "dataset_type": DATASET_TYPE,
        "entity_name": name,                       # UNTYPED -> shape mask (fail-closed)
        "dba_name": _f(fields, 2) or None,         # UNTYPED -> shape mask
        "jurisdiction": "CA",
        "address": ", ".join(p for p in addr if p),
        "address_base": _f(fields, 3),
        "parcel": None,
        "event_date": None,                        # START DATE format varies; left null for v1
        "amount": None,
        "geometry": _geom(_f(fields, 15)),
        "attributes": {                            # SAFE: codes only (naics_desc dropped —
            "account": acct,                       # a free-text description derivable from the
            "naics": _f(fields, 10),               # code, and its commas trip the name scan)
            "council_district": _f(fields, 12),
        },
    }
