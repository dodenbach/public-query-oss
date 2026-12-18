"""IRS 990 e-file (TEOS XML) adapter — nonprofit filers + org-to-org grant edges.

Role: ID-CARRIER (filer org, EIN rail) + RELATIONSHIP EDGES (Schedule I / 990-PF
grants = org-to-org money flow). TEOS zips hold per-return members
<zipstem>/<returnid>_public.xml; root <Return xmlns=irs.gov/efile>, type at
ReturnHeader/ReturnTypeCd (990 / 990EZ / 990PF / 990T). Runs in the Modal batch
(68 zips); this module is the pure per-return parse, unit-tested locally.

PERSON SAFETY IS STRUCTURAL — ALLOWLIST, NEVER BLOCKLIST. We read ONLY:
  - ReturnHeader/Filer (EIN, BusinessName, USAddress)
  - IRS990ScheduleI/RecipientTable  (990; grantees are orgs — review verified
    ZERO PersonNm across 5,141 filings)
  - 990-PF grant groups ONLY where a RecipientBusinessName child exists.
We NEVER read any PersonNm element (officers/signers/care-of live in
Form990PartVIISectionAGrp, BusinessOfficerGrp, BooksInCareOfDetail, ...). The
990-PF <GrantOrContributionPdDurYrGrp> with <RecipientPersonNm> (individual
scholarship grantees, ~18.7%) is SKIPPED entirely — element name is the type
authority. Names still pass the _mask_name backstop for person-named orgs.

Schema verified from staged bytes (2026-08-21).
"""
from __future__ import annotations
import xml.etree.ElementTree as ET

NS = "http://www.irs.gov/efile"
_N = {"e": NS}
FILER_DATASET = "federal:irs_990_filer"
EDGE_DATASET = "irs_990_grant"
_GRANT_TYPES = {"990", "990PF"}


def _txt(el, path):
    x = el.find(path, _N) if el is not None else None
    return (x.text or "").strip() if x is not None and x.text else ""


def _int(s):
    s = (s or "").strip()
    return int(s) if s.lstrip("-").isdigit() else None


def _filer_addr(filer):
    a = filer.find("e:USAddress", _N)
    if a is None:
        return "", ""
    line = _txt(a, "e:AddressLine1Txt")
    full = ", ".join(p for p in [line, _txt(a, "e:CityNm"),
                                 _txt(a, "e:StateAbbreviationCd"), _txt(a, "e:ZIPCd")] if p)
    return full, line


def parse_return(xml_bytes: bytes, store) -> dict:
    """One _public.xml -> {filer_record, ein_edge, grant_edges}. Officer/PersonNm
    elements are never traversed."""
    try:
        root = ET.fromstring(xml_bytes)
    except ET.ParseError:
        return {"filer_record": None, "ein_edge": None, "grant_edges": []}
    rtype = _txt(root, ".//e:ReturnHeader/e:ReturnTypeCd")
    filer = root.find(".//e:ReturnHeader/e:Filer", _N)
    if filer is None:
        return {"filer_record": None, "ein_edge": None, "grant_edges": []}
    ein = _txt(filer, "e:EIN")
    name = _txt(filer, "e:BusinessName/e:BusinessNameLine1Txt")
    if not ein or not name:
        return {"filer_record": None, "ein_edge": None, "grant_edges": []}
    ein = ein.zfill(9)
    rid = f"{FILER_DATASET}:{ein}"
    addr, addr_base = _filer_addr(filer)

    filer_record = {
        "record_id": rid, "dataset": FILER_DATASET, "dataset_type": "nonprofit_org",
        "entity_name": name,                       # runner/driver masks (person-named orgs withheld)
        "jurisdiction": _txt(filer, "e:USAddress/e:StateAbbreviationCd"),
        "address": addr, "address_base": addr_base, "parcel": None,
        "event_date": None, "amount": None, "geometry": None,
        "attributes": {"ein": ein, "return_type": rtype},
    }
    ein_edge = {"from_record": rid, "id_type": "ein", "id_value": ein, "entity_name": name}

    grant_edges = []
    if rtype in _GRANT_TYPES:
        # 990 Schedule I recipient orgs
        for rt in root.findall(".//e:IRS990ScheduleI/e:RecipientTable", _N):
            gname = _txt(rt, "e:RecipientBusinessName/e:BusinessNameLine1Txt")
            if not gname:
                continue                           # no business recipient -> skip (never a PersonNm)
            grant_edges.append(_grant(rid, ein, name, gname,
                                      _txt(rt, "e:RecipientEIN"),
                                      _int(_txt(rt, "e:CashGrantAmt")),
                                      _txt(rt, "e:PurposeOfGrantTxt")))
        # 990-PF grants: ONLY groups with a business recipient (PersonNm groups skipped)
        for g in root.findall(".//e:GrantOrContributionPdDurYrGrp", _N):
            gname = _txt(g, "e:RecipientBusinessName/e:BusinessNameLine1Txt")
            if not gname:
                continue                           # RecipientPersonNm grant -> skip entirely
            grant_edges.append(_grant(rid, ein, name, gname,
                                      _txt(g, "e:RecipientEIN"),
                                      _int(_txt(g, "e:Amt")) or _int(_txt(g, "e:CashGrantAmt")),
                                      _txt(g, "e:GrantOrContributionPurposeTxt")))
    return {"filer_record": filer_record, "ein_edge": ein_edge, "grant_edges": grant_edges}


def _grant(rid, from_ein, from_name, gname, gein, amount, purpose):
    gein = (gein or "").strip()
    return {
        "from_record": rid, "from_ein": from_ein, "from_name": from_name,  # from_name masked in finalize
        "to_grantee_name": gname,                  # masked in finalize (org; person-named -> withheld)
        "to_grantee_ein": gein.zfill(9) if gein else None,   # 84.8% present -> the org-to-org edge key
        "edge": "grant", "amount": amount,
        "purpose": (purpose or "").strip()[:200] or None,
        "source": EDGE_DATASET,
    }
