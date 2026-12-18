"""
Self-test for the resolution harness. READ-ONLY / offline.

Every code path gets its OWN fixture and its OWN assertion. This is deliberate:
on 2026-08-25 a vocab adjudicator went green with three fail-open bugs because its
single planted case tripped the first section and short-circuited the rest. A passing
self-test that exercises one path is worth as much as a passing empty query.

Each check prints PATH-EXERCISED so it is visible that it actually ran.
"""
import sys, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from harness import (validate_edges, cluster, ground_truth_pairs, score, bcubed,
                     cluster_guards, person_safety_battery)

fails = []
def check(name, cond, detail=""):
    print(f"  [{'PASS' if cond else 'FAIL'}] {name}  {detail}", flush=True)
    if not cond: fails.append(name)

def E(a, b, tier="T1", signal="name+addr_norm"):
    return {"from_record": a, "to_record": b, "tier": tier, "signal": signal}

print("PATH 1: edge contract validation")
bad = validate_edges([{"from_record": "a"}, {"from_record":"a","to_record":"b","tier":"T3","signal":"owns"}])
check("malformed edge rejected", any("missing" in p for p in bad), bad[:1])
check("T3 rejected as merge edge", any("T3" in p for p in bad), [p for p in bad if "T3" in p][:1])
check("well-formed edge accepted", validate_edges([E("a","b")]) == [])

print("\nPATH 2: strong-id conflict is a HARD split (overrides lower tiers)")
recs = ["r1","r2","r3"]
sids = {"r1": {"EIN": "11"}, "r2": {"EIN": "22"}, "r3": {}}
lab, cl, rej = cluster([E("r1","r2"), E("r1","r3")], recs, sids)
check("conflicting EIN NOT merged", lab["r1"] != lab["r2"], f"rejected={len(rej)}")
check("rejection logged with reason", rej and "EIN" in rej[0][2], rej[:1])
check("non-conflicting still merges", lab["r1"] == lab["r3"])

print("\nPATH 3: ground truth harvesting")
sids2 = {"a1":{"EIN":"1"},"a2":{"EIN":"1"},"b1":{"EIN":"2"},"b2":{"EIN":"2"}}
pos, neg = ground_truth_pairs(sids2)
check("positives from shared id", ("a1","a2") in pos and ("b1","b2") in pos, sorted(pos))
check("negatives from differing id", any(p in neg for p in [("a1","b1")]), sorted(neg)[:2])
check("no pair is both", not (pos & neg))

print("\nPATH 4: recall / precision / false-merge counting")
lab_good, _, _ = cluster([E("a1","a2"), E("b1","b2")], list(sids2), sids2)
s = score(lab_good, pos, neg)
check("recall 1.0 when all positives recovered", s["recall"] == 1.0, s)
check("zero false merges on a clean run", s["false_merges"] == 0)
lab_bad, _, _ = cluster([E("a1","b1")], list(sids2), {})   # no strong ids -> guard off
s2 = score(lab_bad, pos, neg)
check("false merge DETECTED when negatives violated", s2["false_merges"] >= 1, s2)
check("recall drops when positives missed", (s2["recall"] or 0) < 1.0, s2["recall"])

print("\nPATH 5: B-cubed (cluster-size aware)")
truth = {"a1":"A","a2":"A","b1":"B","b2":"B"}
bg = bcubed(lab_good, truth); bb = bcubed(lab_bad, truth)
check("bcubed perfect on correct clustering", bg["bcubed_precision"] == 1.0 and bg["bcubed_recall"] == 1.0, bg)
check("bcubed precision drops on a bad merge", bb["bcubed_precision"] < 1.0, bb)

print("\nPATH 6: cluster guard -- oversized cluster")
big = [f"x{i}" for i in range(40)]
lab_b, cl_b, _ = cluster([E("x0", f"x{i}") for i in range(1,40)], big, {})
g = cluster_guards(cl_b, max_cluster=10)
check("oversized cluster flagged", len(g["over_max"]) == 1, f"largest={g['largest']}")
check("largest reported correctly", g["largest"] == 40, g["largest"])

print("\nPATH 7: cluster guard -- BRIDGE between two already-large components")
recs2 = [f"p{i}" for i in range(30)] + [f"q{i}" for i in range(30)]
base_edges = [E("p0", f"p{i}") for i in range(1,30)] + [E("q0", f"q{i}") for i in range(1,30)]
_, base_cl, _ = cluster(base_edges, recs2, {})
after_edges = base_edges + [E("p0","q0", signal="shared_agent_address")]
lab_a, after_cl, _ = cluster(after_edges, recs2, {})
g2 = cluster_guards(after_cl, baseline_clusters=base_cl, big=25)
check("bridge between big components DETECTED", len(g2.get("bridges", [])) == 1, g2.get("bridges"))
g3 = cluster_guards(base_cl, baseline_clusters=base_cl, big=25)
check("no bridge reported when nothing welded", g3.get("bridges") == [], g3.get("bridges"))

print("\nPATH 8: cluster guard -- low cohesion (star held by single edges)")
star = ["s0"] + [f"s{i}" for i in range(1,30)]
star_edges = [E("s0", f"s{i}") for i in range(1,30)]
_, star_cl, _ = cluster(star_edges, star, {})
g4 = cluster_guards(star_cl, edges=star_edges, big=25)
check("single-hop star flagged low-cohesion", len(g4["low_cohesion_clusters"]) == 1, g4["low_cohesion_clusters"])

print("\nPATH 9: person-safety battery")
W = "[INDIVIDUAL — NAME WITHHELD]"
clean = [{"record_id":"c1","entity_name":W,"canonical_entity_id":None},
         {"record_id":"c2","entity_name":"ACME LLC","canonical_entity_id":"EIN:5"}]
dirty = [{"record_id":"d1","entity_name":W,"canonical_entity_id":"NA:deadbeef"}]
pc, pd = person_safety_battery(clean), person_safety_battery(dirty)
check("clean: no violation", pc["violations"] == 0, pc)
check("clean: withheld actually counted (fixture is live)", pc["withheld_seen"] == 1, pc)
check("dirty: violation DETECTED", pd["violations"] == 1, pd)
check("dirty: example carries the id", pd["examples"] and pd["examples"][0][1] == "NA:deadbeef", pd["examples"])

print("\nPATH 10: attachment ISOLATION (attachments must never grow a cluster)")
from harness import attachment_isolation, score_attachments, person_safety_attachments
recs3 = ["m1","m2","n1","n2"]
merges = [E("m1","m2"), E("n1","n2")]
good_att = [{"from_entity":"m1","to_record":"n1","confidence":0.7,"signal":"name_bridge"}]
iso = attachment_isolation(recs3, merges, good_att)
# NOTE: this fixture deliberately feeds a CROSS-CLUSTER attachment, i.e. the exact thing
# that must never be unioned. So the correct expectation is VIOLATION -- it proves the
# detector fires. (An earlier version asserted "is False or is True", a tautology that
# could never fail. Removed: a check that cannot fail is not a check.)
check("isolation reports VIOLATION when an attachment would weld", iso["isolated"] is False,
      f"merge_only={iso['clusters_merge_only']} if_attached={iso['clusters_if_attached']}")
iso2 = attachment_isolation(recs3, merges, [])
check("no attachments -> trivially isolated", iso2["isolated"] is True, iso2["detail"])
iso3 = attachment_isolation(recs3, merges, [{"from_entity":"m1","to_record":"m2","confidence":0.9}])
check("attachment INSIDE an existing cluster is still isolated", iso3["isolated"] is True, iso3["detail"])

print("\nPATH 11: attachment ranking + calibration")
truth = {"r1":"A","r2":"A","r3":"B","r4":"B"}
anchor_truth = {"ANC_A":"A"}
atts = [{"from_entity":"ANC_A","to_record":"r1","confidence":0.9},
        {"from_entity":"ANC_A","to_record":"r2","confidence":0.8},
        {"from_entity":"ANC_A","to_record":"r3","confidence":0.2}]
sc = score_attachments(atts, truth, anchor_truth, ks=(1,2,3))
check("precision@1 perfect when top link correct", sc["precision@1"] == 1.0, sc["precision@1"])
check("precision@3 degrades with a wrong link", sc["precision@3"] < 1.0, sc["precision@3"])
check("calibrated: correct links score higher", sc["calibrated"] is True,
      f"correct={sc['mean_conf_correct']} incorrect={sc['mean_conf_incorrect']}")
bad = [{"from_entity":"ANC_A","to_record":"r3","confidence":0.95},
       {"from_entity":"ANC_A","to_record":"r1","confidence":0.1}]
sc2 = score_attachments(bad, truth, anchor_truth, ks=(1,))
check("MIScalibration DETECTED when wrong links score higher", sc2["calibrated"] is False,
      f"correct={sc2['mean_conf_correct']} incorrect={sc2['mean_conf_incorrect']}")

print("\nPATH 12: person-safety on the ATTACHMENT channel")
W2 = "[INDIVIDUAL — NAME WITHHELD]"
lookup = {"r1":{"entity_name":"ACME LLC"}, "rp":{"entity_name":W2}}
ok_att = person_safety_attachments([{"from_entity":"ANC","to_record":"r1"}], lookup)
bad_att = person_safety_attachments([{"from_entity":"ANC","to_record":"rp"}], lookup)
check("clean: no attachment targets a withheld person", ok_att["violations"] == 0, ok_att["detail"])
check("dirty: attachment to a withheld person DETECTED", bad_att["violations"] == 1, bad_att["detail"])
check("dirty: example names the anchor and record", bad_att["examples"] == [("ANC","rp")], bad_att["examples"])

print("\n" + "="*60)
print("PATHS EXERCISED: 12/12" if not fails else f"FAILURES: {fails}")
print("RESULT:", "ALL GREEN" if not fails else "NOT GREEN")
sys.exit(1 if fails else 0)
