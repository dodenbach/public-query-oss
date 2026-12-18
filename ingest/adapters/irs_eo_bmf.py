"""IRS Exempt-Organizations Business Master File adapter.

Role: ID-CARRIER / entity. ~1.8M tax-exempt orgs keyed by EIN across 4 regional
CSVs (eo1..eo4). BIZ-SAFE by construction (NAME is the registered org itself, a
tax-exempt entity, not an owner/party field) -> no individual mask, same
normalize+edge spine as fdic.

Emits:
  1. records      -> one served row per EIN (a nonprofit org / entity)
  2. strong_edges -> record --ein--> EIN, the moat join: EIN bridges the served
                     irs_990 1.98M + Form 5500 + eo_bmf into one canonical entity.

OVERLAP (per manifest): ENRICH vs served federal:irs_990 (1.98M) — publish is an
UPSERT keyed on EIN, NOT a new-dataset dump. The candidate still emits the full
set; dedup-vs-990 happens at the gated publish step.

PARITY NOTE: ICO ("in care of") and SORT_NAME can carry a person's name, so they
are DELIBERATELY excluded from the attributes allowlist (blob-dump would leak
per the ga_dekalb invariant). Only coded/numeric fields are emitted.

Real schema (irs.gov/pub/irs-soi/eo{1..4}.csv, verified 2026-08-20):
EIN,NAME,ICO,STREET,CITY,STATE,ZIP,GROUP,SUBSECTION,AFFILIATION,CLASSIFICATION,
RULING,DEDUCTIBILITY,FOUNDATION,ACTIVITY,ORGANIZATION,STATUS,TAX_PERIOD,ASSET_CD,
INCOME_CD,FILING_REQ_CD,PF_FILING_REQ_CD,ACCT_PD,ASSET_AMT,INCOME_AMT,REVENUE_AMT,
NTEE_CD,SORT_NAME
"""
from __future__ import annotations

DATASET = "federal:irs_eo_bmf"
DATASET_TYPE = "nonprofit_org"
PERSON_SAFETY = "BIZ"  # NAME is the registered org itself; biz-safe by construction


import re

# IRS sometimes prefixes the STREET line with a "%in-care-of" person, e.g.
# "%REV S MEIDAHL 449 FOREST AVE". Strip the care-of run (from % up to the first
# digit) so a person name never reaches the emitted address.
_CAREOF = re.compile(r"^\s*%[^0-9]*")


def _street(row: dict) -> str:
    return _CAREOF.sub("", (row.get("STREET") or "")).strip()


def _addr(row: dict) -> str:
    parts = [_street(row), row.get("CITY"), row.get("STATE"), row.get("ZIP")]
    return ", ".join(p.strip() for p in parts if p and p.strip())


def _ruling_iso(ym: str) -> str | None:
    # RULING is yyyymm (e.g. 195504); day is unknown -> first of month.
    ym = (ym or "").strip()
    if len(ym) != 6 or not ym.isdigit() or ym == "000000":
        return None
    y, m = int(ym[:4]), int(ym[4:6])
    if not (1 <= m <= 12) or y < 1800:
        return None
    return f"{y:04d}-{m:02d}-01"


def _int(v: str):
    v = (v or "").strip()
    if not v or not v.lstrip("-").isdigit():
        return None
    return int(v)


def normalize(row: dict) -> dict | None:
    ein = (row.get("EIN") or "").strip()
    name = (row.get("NAME") or "").strip()
    if not ein or not name:
        return None
    ein = ein.zfill(9)
    return {
        "record_id": f"{DATASET}:{ein}",
        "dataset": DATASET,
        "dataset_type": DATASET_TYPE,
        "entity_name": name,                       # the registered org (institutional)
        "jurisdiction": (row.get("STATE") or "").strip(),
        "address": _addr(row),
        "address_base": _street(row),
        "parcel": None,
        "event_date": _ruling_iso(row.get("RULING") or ""),   # IRS recognition date
        "amount": _int(row.get("REVENUE_AMT")),               # annual revenue signal
        "geometry": None,
        "attributes": {                            # SAFE allowlist: coded/numeric only
            "subsection": (row.get("SUBSECTION") or "").strip(),
            "classification": (row.get("CLASSIFICATION") or "").strip(),
            "affiliation": (row.get("AFFILIATION") or "").strip(),
            "ntee_cd": (row.get("NTEE_CD") or "").strip(),
            "foundation": (row.get("FOUNDATION") or "").strip(),
            "deductibility": (row.get("DEDUCTIBILITY") or "").strip(),
            "status": (row.get("STATUS") or "").strip(),
            "group": (row.get("GROUP") or "").strip(),
            "asset_amt": _int(row.get("ASSET_AMT")),
            "income_amt": _int(row.get("INCOME_AMT")),
        },
    }


def strong_edge(row: dict) -> dict | None:
    """Identifier-edge-first: the EIN rail (joins irs_990, Form 5500, eo_bmf)."""
    ein = (row.get("EIN") or "").strip()
    name = (row.get("NAME") or "").strip()
    if not ein or not name:
        return None
    return {
        "from_record": f"{DATASET}:{ein.zfill(9)}",
        "id_type": "ein",
        "id_value": ein.zfill(9),
        "entity_name": name,
    }
