"""California ABC (Alcoholic Beverage Control) licenses adapter (bonus, MIXED).

Role: entity / place + license id rail. ~128,837 CA liquor licenses keyed by File
Number. MIXED: Primary Name is UNTYPED — individuals + partnership strings that
mix a company and a person in one field ("QUIK STOP MARKETS INC & NAVPREET WALIA
CORPORATION") — so BOTH name columns route through the shape mask, fail-closed
(the &-conjoined-person case is the same accepted residual as the biz-token-surname
class; the shared serve first-name classifier is its real fix).

FILE QUIRKS (builder-2 verified): the zip member is ABC-DailyDataExport.csv;
LINE 1 is a banner ("Updated ..."), the real header is LINE 2, and there is a
UTF-8 BOM. Driven by run_csv_positional(skip_lines=1, has_header=True) with
utf-8-sig.

Positional (26 cols): 0 License Type · 1 File Number (key) · 2 Lic or App ·
3 Type Status · 4 Type Orig Iss Date (DD-MON-YYYY) · 5 Expir Date · 10 Geo Code ·
11 District · 12 Primary Name · 13-17 Prem Addr(1,2,City,State,Zip) · 18 DBA Name ·
24 Prem County · 25 Census Tract.
"""
from __future__ import annotations

DATASET = "state:ca_abc_license"
DATASET_TYPE = "liquor_license"
PERSON_SAFETY = "MIXED"

_MON = {"JAN": 1, "FEB": 2, "MAR": 3, "APR": 4, "MAY": 5, "JUN": 6,
        "JUL": 7, "AUG": 8, "SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12}


def _f(fields, i):
    return fields[i].strip() if i < len(fields) and fields[i] else ""


def _dmy(d: str):
    # DD-MON-YYYY, e.g. 20-AUG-2026
    d = (d or "").strip().upper()
    parts = d.split("-")
    if len(parts) == 3 and parts[1] in _MON:
        try:
            return f"{int(parts[2]):04d}-{_MON[parts[1]]:02d}-{int(parts[0]):02d}"
        except Exception:
            return None
    return None


def normalize(fields: list) -> dict | None:
    fnum = _f(fields, 1)
    name = _f(fields, 12)
    if not fnum or not name:
        return None
    # a File Number carries multiple rows: by License Type (0) and by Lic-or-App (2,
    # an active license vs a pending application). Composite key = the distinct license;
    # residual duplicate-certificate copies are deduped by the runner.
    ltype, lic_or_app = _f(fields, 0), _f(fields, 2)
    addr = [_f(fields, 13), _f(fields, 14), _f(fields, 15), _f(fields, 16), _f(fields, 17)]
    return {
        "record_id": f"{DATASET}:{fnum}:{ltype}:{lic_or_app}",
        "dataset": DATASET,
        "dataset_type": DATASET_TYPE,
        "entity_name": name,                       # UNTYPED -> shape mask (fail-closed)
        "dba_name": _f(fields, 18) or None,        # UNTYPED -> shape mask
        "jurisdiction": "CA",
        "address": ", ".join(p for p in addr if p),
        "address_base": _f(fields, 13),
        "parcel": None,
        "event_date": _dmy(_f(fields, 4)),         # original issue date
        "amount": None,
        "geometry": None,
        "attributes": {                            # SAFE: codes only
            "license_type": ltype,
            "lic_or_app": lic_or_app,
            "status": _f(fields, 3),
            "district": _f(fields, 11),
            "geo_code": _f(fields, 10),
            "county": _f(fields, 24),
            "census_tract": _f(fields, 25),
            "expiration_date": _dmy(_f(fields, 5)),
        },
    }


def strong_edge(fields: list) -> dict | None:
    """The CA ABC file number as an identifier rail (from the composite license record)."""
    fnum = _f(fields, 1)
    name = _f(fields, 12)
    if not fnum or not name:
        return None
    rid = f"{DATASET}:{fnum}:{_f(fields, 0)}:{_f(fields, 2)}"
    return {"from_record": rid, "id_type": "ca_abc_file", "id_value": fnum,
            "entity_name": name}
