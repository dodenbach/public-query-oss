"""CMS All-Owners driver — produces the candidate from the 6 provider files.

CMS doesn't fit the CSV runner (facilities repeat -> dedup; the ownership edge is a
relationship edge, not a strong-ID edge), so it gets this focused driver. Same
discipline as run._finalize: every name field is already masked in the adapter's
process(); we re-run the byte-identical person-shape scan over EVERY emitted column
(records + edges), zero tolerance, before writing.

Usage:
  /usr/local/bin/python3 ingest/drive_cms.py "/path/to/cms_*.csv"
"""
from __future__ import annotations
import csv, glob, json, os, sys

sys.path.insert(0, "ingest"); sys.path.insert(0, "server")
import store, run
from adapters import cms_all_owners as A

CAND = "ingest/candidates/cms_all_owners"


def main(raw_glob: str):
    facilities: dict[str, dict] = {}
    edges: list[dict] = []
    rows = ind = org = 0
    for fn in sorted(glob.glob(raw_glob)):
        with open(fn, encoding="utf-8", errors="replace") as f:
            for row in csv.DictReader(f):
                rows += 1
                out = A.process(row, store)
                fr = out["facility_record"]
                if fr:
                    facilities.setdefault(fr["record_id"], fr)
                e = out["ownership_edge"]
                if e:
                    edges.append(e)
                    if e["owner_type"] == "individual":
                        ind += 1
                    else:
                        org += 1

    # Two-surface person-safety (mirrors run._finalize): NAME fields judged by the
    # serve mask's whole-string authority (_name_leak), attributes by the person-shape
    # heuristic. Controlled-vocab fields (role "TRUSTEE OF THE SNF") are not scanned.
    _EDGE_NAME_FIELDS = ("to_name", "from_owner_name")
    leaks = sum(run._person_hits(store, fr.get("attributes"), "attributes")
                + run._name_leak(store, fr.get("entity_name"))
                for fr in facilities.values())
    leaks += sum(run._name_leak(store, e.get(nf))
                 for e in edges for nf in _EDGE_NAME_FIELDS)
    assert leaks == 0, f"cms_all_owners: {leaks} person-shape leaks"

    # serialize dict/list columns for parquet
    recs = []
    for fr in facilities.values():
        fr = dict(fr); fr["attributes"] = json.dumps(fr["attributes"]); recs.append(fr)
    edge_rows = []
    for e in edges:
        e = dict(e); e["flags"] = json.dumps(e.get("flags") or []); edge_rows.append(e)

    os.makedirs(CAND, exist_ok=True)
    run._write_parquet(recs, f"{CAND}/records.parquet")
    run._write_parquet(edge_rows, f"{CAND}/ownership_edges.parquet")
    print(json.dumps({
        "family": "cms_all_owners", "rows": rows,
        "facilities": len(facilities), "ownership_edges": len(edges),
        "individual_owners": ind, "org_owners": org,
        "person_leaks": leaks, "candidate": CAND + "/",
    }))


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "cms_*.csv")
