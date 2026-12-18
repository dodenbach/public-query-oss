"""USPTO patent assignment adapter (ECORSEXC research tables) — the transfer graph.

Role: RELATIONSHIP EDGES (assignor -> assignee = patent M&A / alias / ownership
transfer, "the join is the moat"). 6 tables joined on rf_id (reel/frame id):
assignment, assignee, assignor, assignment_conveyance, documentid,
documentid_admin. Emits EDGES only (like gleif_rr) — the parties are name-only
(no strong id here), the patent numbers link to served patent data.

The join is one-to-many on every side (an rf_id has many assignors, assignees,
patents), so it runs in the Modal batch (duckdb group-by rf_id) and calls
assignment_edges(joined, store) per rf_id. This module is the PURE party+edge
logic, unit-tested locally.

PERSON SAFETY:
  - CORRESPONDENT (assignment.cname / caddress) = the recordation attorney, a
    PERSON who is not a party. NEVER READ, NEVER EMITTED. (Not referenced here.)
  - assignor (or_name): UNTYPED and heavily individual inventors. Source signal:
    assignment_conveyance.employer_assign = 1 means inventor->employer, so the
    assignor IS an individual -> hard WITHHELD. Otherwise the shape mask is the
    fail-closed backstop (the biz-token-surname residual is the same accepted
    classifier-backlog item as SAM sole-props, pending the shared first-name
    classifier — review's call).
  - assignee (ee_name): UNTYPED, usually the receiving company -> shape mask.
  - convey_ty / convey_text / patent titles = technical/controlled text, safe.

Schema verified from staged bytes (2026-08-20). Patent dates are ISO.
"""
from __future__ import annotations

EDGE_DATASET = "uspto_patent_assignment"


def _iso(d: str) -> str | None:
    d = (d or "").strip()
    return d[:10] if len(d) >= 10 and d[4] == "-" and d[7] == "-" else None


def _party(store, raw: str, force_individual: bool = False):
    """Mask a party name. force_individual (source authority) -> hard WITHHELD,
    never through the shape mask (which keeps biz-token surnames)."""
    raw = (raw or "").strip()
    if not raw:
        return None
    return store.WITHHELD if force_individual else store._mask_name(raw)[0]


def assignment_edges(joined: dict, store) -> list[dict]:
    """joined (grouped by rf_id) = {
        rf_id, convey_ty, convey_text, employer_assign, record_dt,
        assignors:[{or_name, exec_dt}], assignees:[{ee_name, ee_city, ee_state, ee_country}],
        patents:[{grant_doc_num, appno_doc_num, grant_date}] }
      -> one assignor->assignee edge per pair, carrying conveyance + patent list."""
    rf_id = str(joined.get("rf_id") or "").strip()
    if not rf_id:
        return []
    emp = str(joined.get("employer_assign") or "").strip() == "1"
    convey_ty = (joined.get("convey_ty") or "").strip()
    convey_text = (joined.get("convey_text") or "").strip()
    record_dt = _iso(joined.get("record_dt") or "")
    patents = sorted({(p.get("grant_doc_num") or p.get("appno_doc_num") or "").strip()
                      for p in joined.get("patents", [])} - {""})
    assignors = joined.get("assignors") or []
    assignees = joined.get("assignees") or [{}]  # keep the edge even if assignee missing

    edges = []
    for a in assignors:
        an = _party(store, a.get("or_name"), force_individual=emp)
        if an is None:
            continue
        exec_dt = _iso(a.get("exec_dt") or "")
        for e in assignees:
            en = _party(store, e.get("ee_name"))
            edges.append({
                "from_record": None,                    # name-only parties, no strong id
                "rf_id": rf_id,
                "edge": "patent_assignment",
                "from_assignor_name": an,               # masked; WITHHELD when employer_assign
                "to_assignee_name": en,                 # masked (shape backstop)
                "to_assignee_state": (e.get("ee_state") or "").strip() or None,
                "to_assignee_country": (e.get("ee_country") or "").strip() or None,
                "convey_ty": convey_ty or None,
                "convey_text": convey_text or None,
                "record_date": record_dt,
                "exec_date": exec_dt,
                "employer_assign": emp,
                "patent_ids": patents,                  # grant/appno numbers -> served patent join
                "source": EDGE_DATASET,
            })
    return edges
