"""USPTO trademark assignment adapter (TRASECO research tables) — transfer graph.

Sibling of uspto_patent_assignment, same rf_id join, but BETTER person typing:
tm_assignor/tm_assignee carry or_legal_entity_text / ee_legal_entity_text and
tm_subparty carries entity_code with a literal "INDIVIDUAL" / 01. That declared
type is the person-authority (outranks shape); UNKNOWN/blank -> shape backstop.

Emits assignor->assignee EDGES with the conveyance + trademark ids (serial /
reg_no / intl_reg_no join to served gov:uspto_trademarks).

PERSON SAFETY:
  - CORRESPONDENT (tm_assignment.cname/caddress = attorney) NEVER read/emitted.
  - assignor / assignee: legal_entity_text/entity_code == INDIVIDUAL (or 01) ->
    hard WITHHELD; else shape mask (fail-closed).
  - conv_group / titles = controlled text, safe.

Dates are YYYYMMDD ints here (NOT ISO like the patent tables) — parsed per-table.
Schema verified from staged bytes (2026-08-20).

tm_subparty is SKIPPED ENTIRELY (2026-08-21): it is a decomposition
table naming the individual PEOPLE behind composite parties (trustees, partners,
the 22 doctors behind a hospital LTD) — ~75% individuals, exactly what the person
policy excludes. The entity-level tm_assignee row already carries the ownership
fact, and each party row carries its OWN *_legal_entity_text authority (no subparty
join needed). tm_cf_no (repair table) is skipped too.
"""
from __future__ import annotations

EDGE_DATASET = "uspto_trademark_assignment"


def _iso8(d) -> str | None:
    d = str(d or "").strip()
    if len(d) == 8 and d.isdigit() and d != "00000000":
        y, m, day = int(d[:4]), int(d[4:6]), int(d[6:8])
        if 1 <= m <= 12 and 1 <= day <= 31 and y >= 1800:
            return f"{y:04d}-{m:02d}-{day:02d}"
    return None


def _is_individual(legal_entity_text: str, entity_code: str) -> bool:
    t = (legal_entity_text or "").strip().upper()
    c = (entity_code or "").strip()
    return "INDIVIDUAL" in t or c == "01"


def _party(store, raw: str, legal_entity_text: str = "", entity_code: str = ""):
    raw = (raw or "").strip()
    if not raw:
        return None
    if _is_individual(legal_entity_text, entity_code):     # source authority
        return store.WITHHELD
    return store._mask_name(raw)[0]                          # shape backstop


def assignment_edges(joined: dict, store) -> list[dict]:
    """joined (grouped by rf_id) = {
        rf_id, conv_group, record_dt(YYYYMMDD),
        assignors:[{or_name, or_legal_entity_text, entity_code, exec_dt}],
        assignees:[{ee_name, ee_legal_entity_text, entity_code, ee_state, ee_country}],
        marks:[{serial, reg_no, intl_reg_no}] }"""
    rf_id = str(joined.get("rf_id") or "").strip()
    if not rf_id:
        return []
    conv = (joined.get("conv_group") or "").strip()
    record_dt = _iso8(joined.get("record_dt"))
    marks = sorted({(m.get("reg_no") or m.get("serial") or m.get("intl_reg_no") or "").strip()
                    for m in joined.get("marks", [])} - {""})
    assignors = joined.get("assignors") or []
    assignees = joined.get("assignees") or [{}]

    edges = []
    for a in assignors:
        an = _party(store, a.get("or_name"), a.get("or_legal_entity_text"), a.get("entity_code"))
        if an is None:
            continue
        exec_dt = _iso8(a.get("exec_dt"))
        for e in assignees:
            en = _party(store, e.get("ee_name"), e.get("ee_legal_entity_text"), e.get("entity_code"))
            edges.append({
                "from_record": None,
                "rf_id": rf_id,
                "edge": "trademark_assignment",
                "from_assignor_name": an,
                "to_assignee_name": en,
                "to_assignee_state": (e.get("ee_state") or "").strip() or None,
                "to_assignee_country": (e.get("ee_country") or "").strip() or None,
                "conv_group": conv or None,
                "record_date": record_dt,
                "exec_date": exec_dt,
                "mark_ids": marks,                          # serial/reg_no -> served trademark join
                "source": EDGE_DATASET,
            })
    return edges
