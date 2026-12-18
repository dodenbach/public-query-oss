"""GLEIF Relationship-Records adapter — corporate parent/child hierarchy EDGES.

Role: RELATIONSHIP EDGES (the graph). BIZ-SAFE (both nodes are 20-char LEIs; no
persons ever). Produces edges only (no served records) that extend the served
external_ids bridge (228K) to the full LEI hierarchy graph.

Verified on the 2026-08-19 golden copy: 484,401 ACTIVE edges, 77,150 parents /
300,953 children; types IS_FUND-MANAGED_BY / IS_ULTIMATELY_CONSOLIDATED_BY /
IS_DIRECTLY_CONSOLIDATED_BY / IS_SUBFUND_OF.

Pairs with gleif_lei (the Level-1 entity file) so the parent/child LEIs resolve to
named canonical entities. Emit ACTIVE only.
"""
from __future__ import annotations

_LEI_LEN = 20


def edge(row: dict) -> dict | None:
    child = (row.get("Relationship.StartNode.NodeID") or "").strip()
    parent = (row.get("Relationship.EndNode.NodeID") or "").strip()
    rtype = (row.get("Relationship.RelationshipType") or "").strip()
    status = (row.get("Relationship.RelationshipStatus") or "").strip()
    # both nodes must be well-formed LEIs; skip anything else (fail closed)
    if len(child) != _LEI_LEN or len(parent) != _LEI_LEN:
        return None
    if status != "ACTIVE":
        return None
    return {
        "from_id_type": "lei", "from_id": child,     # the subsidiary / fund
        "to_id_type": "lei", "to_id": parent,        # the parent / manager
        "edge": rtype,
        "source": "gleif_rr",
    }
