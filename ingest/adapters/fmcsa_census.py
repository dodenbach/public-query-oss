"""FMCSA Company Census adapter — motor carriers, DOT#/MC#/DUNS rails.

Role: ID-CARRIER / entity. ~4.49M carriers keyed by USDOT (+ MC/MX/FF docket +
D-U-N-S). PERSON-BEARING: sole-prop drivers put a natural-person name in
LEGAL_NAME. GATED on review's parity review.

Emits:
  1. records      -> one carrier per USDOT (entity/place).
  2. strong_edges -> USDOT, docket (MC/MX/FF), and DUNS identifier rails.

PERSON SAFETY (two authorities):
  - SOURCE TYPE: BUSINESS_ORG_DESC declares the org form. When it reads
    INDIVIDUAL / SOLE PROPRIETOR, LEGAL_NAME is a person -> _force_withhold
    (hard WITHHELD, never through the shape mask — the CMS lesson). Otherwise
    LEGAL_NAME goes through the runner's shape mask as a backstop.
    (Enumerate BUSINESS_ORG_DESC's full value set on Modal to confirm the codes;
    the substring match below is fail-safe-toward-withholding.)
  - DBA_NAME: usually a trade name (SAM-2J nuance) -> shape mask only (dba_name
    field), never force-withheld, so "JIM'S TOWING" survives.
  - NEVER EMITTED (person traps, per review): COMPANY_OFFICER_1/2 (raw person
    names), CELL_PHONE, EMAIL_ADDRESS. PHONE/FAX dropped too (sole-prop contacts).

Header verified from staged bytes (147 cols, 2026-08-20). Column NAMES used
(robust to reordering); builder-2 positions in comments.
"""
from __future__ import annotations

DATASET = "federal:fmcsa_carrier"
DATASET_TYPE = "motor_carrier"
PERSON_SAFETY = "PERSON"

_INDIV_MARKERS = ("INDIVIDUAL", "SOLE PROP", "PROPRIETOR")


def _iso(d: str) -> str | None:
    d = (d or "").strip()
    if not d:
        return None
    if len(d) >= 10 and d[4] == "-" and d[7] == "-":
        return d[:10]
    if "/" in d:                                   # mm/dd/yyyy
        try:
            m, day, y = d.split("/")[:3]
            return f"{int(y):04d}-{int(m):02d}-{int(day):02d}"
        except Exception:
            return None
    return None


def _int(v: str):
    v = (v or "").strip()
    return int(v) if v.lstrip("-").isdigit() else None


def _g(row, k):
    return (row.get(k) or "").strip()


def normalize(row: dict) -> dict | None:
    dot = _g(row, "DOT_NUMBER")
    legal = _g(row, "LEGAL_NAME")
    if not dot or not legal:
        return None
    addr = [_g(row, "PHY_STREET"), _g(row, "PHY_CITY"), _g(row, "PHY_STATE"), _g(row, "PHY_ZIP")]
    org_desc = _g(row, "BUSINESS_ORG_DESC")
    rec = {
        "record_id": f"{DATASET}:{dot}",
        "dataset": DATASET,
        "dataset_type": DATASET_TYPE,
        "entity_name": legal,                      # runner masks; force-withheld if org form = individual
        "dba_name": _g(row, "DBA_NAME") or None,   # runner shape-masks (trade names survive)
        "jurisdiction": _g(row, "PHY_STATE"),
        "address": ", ".join(p for p in addr if p),
        "address_base": _g(row, "PHY_STREET"),
        "parcel": None,
        "event_date": _iso(_g(row, "MCS150_DATE")),
        "amount": None,
        "geometry": None,
        "attributes": {                            # SAFE allowlist: codes/counts only
            "usdot": dot,
            "status": _g(row, "STATUS_CODE"),
            "carrier_operation": _g(row, "CARRIER_OPERATION"),
            "business_org": org_desc,
            "power_units": _int(_g(row, "POWER_UNITS")),
            "total_drivers": _int(_g(row, "TOTAL_DRIVERS")),
        },
    }
    # source type authority: a declared individual/sole-prop puts a person in BOTH
    # LEGAL and DBA (sole props routinely DBA their own name) -> hard-withhold both.
    # For non-individual org forms, DBA is a trade name and keeps the shape-mask only.
    if any(m in org_desc.upper() for m in _INDIV_MARKERS):
        rec["_force_withhold"] = {"entity_name", "dba_name"}
    return rec


def strong_edges(row: dict) -> list[dict]:
    dot = _g(row, "DOT_NUMBER")
    legal = _g(row, "LEGAL_NAME")
    if not dot or not legal:
        return []
    rid = f"{DATASET}:{dot}"
    edges = [{"from_record": rid, "id_type": "usdot", "id_value": dot, "entity_name": legal}]
    # docket rails: DOCKET{1,2,3}PREFIX + DOCKET{1,2,3} -> MC/MX/FF number
    for n in ("1", "2", "3"):
        pre = _g(row, f"DOCKET{n}PREFIX")
        num = _g(row, f"DOCKET{n}")
        if pre and num:
            edges.append({"from_record": rid, "id_type": pre.lower(),
                          "id_value": f"{pre}{num}", "entity_name": legal})
    duns = _g(row, "DUN_BRADSTREET_NO")
    if duns and duns not in ("0", "000000000"):
        edges.append({"from_record": rid, "id_type": "duns", "id_value": duns,
                      "entity_name": legal})
    return edges
