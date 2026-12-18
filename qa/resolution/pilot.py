"""GREYSTAR-class pilot: score review's resolver (ingest/entity_resolve) with review's
harness (qa/resolution/harness). Real numbers, not vibes. READ-ONLY / offline.

Two measurements the fixtures support today:
  1. CROSS-ENTITY PRECISION — GREYSTAR / LINCOLN / CUSHMAN are three DISTINCT top-level entities;
     a T1 cluster that spans two of them is a false merge. Coarse but real true-negative at scale.
  2. HELD-OUT STRONG-ID recall/precision + B-cubed + cluster guards + person-safety battery,
     via harness.* on the hidden-strong-id edges.
Honest limit (review): strong-id-bearing records here skew to SEC filings with address=None,
so T1 (name+addr) cannot recover those — low recall here is a DATA-SHAPE finding, not a rule failure.
"""
import os
import json, sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "ingest"))
import entity_resolve as R
from qa.resolution import harness as H

M = sys.argv[1] if len(sys.argv) > 1 else \
    os.environ.get("PQ_WORK_DIR", "./work/moat")

def load(name):
    recs = json.load(open(os.path.join(M, f"{name}_raw.json")))["results"]
    for r in recs:
        r["_src"] = name                       # coarse top-level entity tag
    return recs

fixtures = ["greystar", "lincoln_property", "cushman"]
allrecs = []
for f in fixtures:
    allrecs += load(f)
# unique record_ids (dedupe cross-fixture overlap)
seen, recs = set(), []
for r in allrecs:
    rid = r.get("record_id")
    if rid and rid not in seen:
        seen.add(rid); recs.append(r)
print(f"combined corpus: {len(recs)} unique records across {len(fixtures)} distinct top-level entities")

# ---- full resolve (T0+T1) for cross-entity precision + guards ----
full = R.resolve(recs)
rid_src = {r["record_id"]: r["_src"] for r in recs}
cross = []
for c in full["clusters"]:
    srcs = set(rid_src[recs[i]["record_id"]] for i in c["members"])
    if len(srcs) > 1:
        cross.append({"size": c["size"], "sources": sorted(srcs),
                      "names": sorted(set(recs[i].get("entity_name") for i in c["members"]))[:4]})
print(f"\n=== CROSS-ENTITY PRECISION (T0+T1) ===")
print(f"  clusters spanning >1 distinct top-level entity (MUST be ~0): {len(cross)}")
for x in cross[:5]:
    print(f"    size {x['size']} spans {x['sources']}: {x['names']}")
print(f"  max_cluster_size: {full['metrics']['max_cluster_size']}  bridged(cross-name) clusters: {full['metrics']['n_bridged']}")

# ---- held-out strong-id scoring via review's harness ----
hi = R.harness_inputs(recs)
edges, sid = hi["edges"], hi["strong_ids"]
problems = H.validate_edges(edges)
print(f"\n=== EDGE CONTRACT ===")
print(f"  edges: {len(edges)}  validate_edges problems: {problems if problems else 'none'}")
print(f"  records carrying a strong id (held-out truth): {len(sid)}")

record_ids = [r["record_id"] for r in recs]
label, clusters, rejected = H.cluster(edges, record_ids, sid)
pos, neg = H.ground_truth_pairs(sid)
sc = H.score(label, pos, neg)
# truth_of for B-cubed: entity = a representative strong id (first kind's value)
truth_of = {rid: next(iter(v.values())) for rid, v in sid.items()}
bc = H.bcubed(label, truth_of)
# guards: baseline = T0-only clusters (strong-id), after = full T0+T1 -> does T1 weld big components?
base_label, base_clusters, _ = H.cluster([e for e in R.resolve(recs)["edges"] if e["tier"] == "T0"],
                                          record_ids, sid)
full_label, full_clusters, _ = H.cluster(R.resolve(recs)["edges"], record_ids, sid)
guards = H.cluster_guards(full_clusters, baseline_clusters=base_clusters, edges=R.resolve(recs)["edges"])
psb = H.person_safety_battery(recs)

print(f"\n=== HELD-OUT STRONG-ID SCORE (T1 recovers hidden strong-id groups?) ===")
print(f"  positives(labelled same): {sc['pairs_positive']}  negatives(labelled diff): {sc['pairs_negative']}")
print(f"  recovered: {sc['recovered']}  missed: {sc['missed']}  FALSE MERGES: {sc['false_merges']}")
print(f"  recall: {sc['recall']}  precision: {sc['precision']}")
print(f"  B-cubed  precision: {bc['bcubed_precision']}  recall: {bc['bcubed_recall']}")
print(f"  strong-id-conflict rejects (harness Union): {len(rejected)}")
print(f"\n=== CLUSTER GUARDS (T1 over T0 baseline) ===")
print(f"  largest: {guards['largest']}  size_p99: {guards['size_p99']}  over_max: {guards['over_max']}")
print(f"  BRIDGES (welded 2 big components — the agent-address blob signature): {guards.get('bridges')}")
print(f"  low_cohesion_clusters: {guards.get('low_cohesion_clusters')}")
print(f"\n=== PERSON-SAFETY BATTERY #4 ===")
print(f"  withheld_seen: {psb['withheld_seen']}  violations (withheld with a cluster id): {psb['violations']}")
