"""
Resolution measurement harness + cluster-level split battery.  READ-ONLY / offline.

Scores a resolver's EDGE output. Never merges anything itself, never touches serve.

WHY THIS SHAPE
--------------
Merging composes. A pairwise-precise rule can still be catastrophic in aggregate
because one bad edge welds two large clusters together (the registered-agent-address
blob). So this scores CLUSTERS, not just pairs, and it refuses to report a rule as
good on pair metrics alone.

Ground truth is bootstrapped, not hand-labelled:
  POSITIVE  two records sharing the SAME strong id of the same kind  -> same entity
  NEGATIVE  two records with DIFFERENT strong ids of the same kind   -> different entities
The resolver is run with strong ids STRIPPED; we then check whether it recovered the
positives without violating the negatives.

KNOWN LIMITS -- state them, do not paper over them:
  * Precision on labelled pairs OVERSTATES real precision: most pairs are unlabelled,
    and a rule can merge large numbers of unlabelled records wrongly without moving it.
    The cluster guards below are the proxy for that unlabelled damage. Never ship on
    pair metrics alone.
  * Records carrying strong ids are NOT representative -- they skew to larger, more
    formal entities. A rule tuned here may behave differently on the long tail.
"""
from collections import defaultdict

# ---------------------------------------------------------------- edge contract
# The resolver emits one dict per proposed merge edge. Identity is NEVER overwritten;
# clusters are DERIVED from these edges, so a bad rule is fixed by re-deriving.
#   from_record   str   record_id
#   to_record     str   record_id
#   tier          str   'T0'|'T1'|'T2'   (T3 relationships ATTACH, never merge -> not edges here)
#   signal        str   what matched, e.g. 'strong_id:EIN' / 'name+addr_norm' / 'splink'
#   justification dict  human/agent-readable evidence, surfaced per-link in the entity view
#   confidence    float 0-1 (optional)
REQUIRED_EDGE_KEYS = ("from_record", "to_record", "tier", "signal")


def validate_edges(edges):
    """Fail loudly on a malformed edge rather than silently scoring garbage."""
    problems = []
    for i, e in enumerate(edges):
        missing = [k for k in REQUIRED_EDGE_KEYS if k not in e]
        if missing:
            problems.append(f"edge {i}: missing {missing}")
        if e.get("tier") == "T3":
            problems.append(f"edge {i}: T3 must ATTACH, never merge -- not a merge edge")
    return problems


class Union:
    """Union-find with a HARD CONSTRAINT: a union that would place two conflicting
    strong ids in one component is REJECTED, not merged. Strong ids are a SPLIT
    signal as well as a merge signal, and this overrides every lower tier."""

    def __init__(self, strong_ids=None):
        self.p = {}
        self.strong = strong_ids or {}      # record_id -> {kind: value}
        self.rejected = []                  # (a, b, reason)

    def find(self, x):
        self.p.setdefault(x, x)
        while self.p[x] != x:
            self.p[x] = self.p[self.p[x]]
            x = self.p[x]
        return x

    def _ids_of(self, root, members):
        acc = defaultdict(set)
        for m in members[root]:
            for k, v in self.strong.get(m, {}).items():
                acc[k].add(v)
        return acc

    def union(self, a, b, members):
        ra, rb = self.find(a), self.find(b)
        if ra == rb:
            return True
        ia, ib = self._ids_of(ra, members), self._ids_of(rb, members)
        for kind in set(ia) & set(ib):
            if ia[kind] and ib[kind] and not (ia[kind] & ib[kind]):
                self.rejected.append((a, b, f"strong-id conflict {kind}: {sorted(ia[kind])[:2]} vs {sorted(ib[kind])[:2]}"))
                return False
        self.p[rb] = ra
        members[ra] |= members[rb]
        members[rb] = members[ra]
        return True


def cluster(edges, records, strong_ids=None):
    """Derive clusters from edges. Returns (label_of_record, clusters, rejected)."""
    u = Union(strong_ids)
    members = {r: {r} for r in records}
    for r in records:
        u.find(r)
    for e in edges:
        a, b = e["from_record"], e["to_record"]
        if a in members and b in members:
            u.union(a, b, members)
    label, clusters = {}, defaultdict(set)
    for r in records:
        label[r] = u.find(r)
        clusters[label[r]].add(r)
    return label, dict(clusters), u.rejected


# ---------------------------------------------------------------- ground truth
def ground_truth_pairs(strong_ids):
    """POSITIVES share a strong id of one kind; NEGATIVES hold different values of
    the same kind. Both harvested at scale -- no hand labelling."""
    by_kind = defaultdict(lambda: defaultdict(set))
    for rec, ids in strong_ids.items():
        for kind, val in ids.items():
            by_kind[kind][val].add(rec)
    pos, neg = set(), set()
    for kind, vals in by_kind.items():
        for val, recs in vals.items():
            rs = sorted(recs)
            for i in range(len(rs)):
                for j in range(i + 1, len(rs)):
                    pos.add((rs[i], rs[j]))
        groups = [sorted(r) for r in vals.values()]
        for i in range(len(groups)):
            for j in range(i + 1, len(groups)):
                for a in groups[i][:3]:
                    for b in groups[j][:3]:
                        neg.add(tuple(sorted((a, b))))
    return pos, neg - pos


def _same(label, a, b):
    return a in label and b in label and label[a] == label[b]


def score(label, pos, neg):
    """Pairwise recall/precision on LABELLED pairs, plus B-cubed which is
    cluster-size aware and the honest headline for clustering quality."""
    tp = sum(1 for a, b in pos if _same(label, a, b))
    fn = len(pos) - tp
    fp = sum(1 for a, b in neg if _same(label, a, b))
    recall = tp / len(pos) if pos else None
    precision = tp / (tp + fp) if (tp + fp) else None
    return {"pairs_positive": len(pos), "pairs_negative": len(neg),
            "recovered": tp, "missed": fn, "false_merges": fp,
            "recall": recall, "precision": precision}


def bcubed(label, truth_of):
    """B-cubed P/R over records with a known true entity. Standard for ER because it
    does not let one huge cluster hide behind pair counts."""
    byc, byt = defaultdict(set), defaultdict(set)
    for r, t in truth_of.items():
        if r in label:
            byc[label[r]].add(r)
            byt[t].add(r)
    if not truth_of:
        return {"bcubed_precision": None, "bcubed_recall": None}
    P = R = 0.0
    for r, t in truth_of.items():
        if r not in label:
            continue
        c, g = byc[label[r]], byt[t]
        inter = len(c & g)
        P += inter / len(c)
        R += inter / len(g)
    n = len([r for r in truth_of if r in label])
    return {"bcubed_precision": P / n if n else None, "bcubed_recall": R / n if n else None}


# ---------------------------------------------- cluster-level split battery (#1)
def cluster_guards(clusters, baseline_clusters=None, edges=None,
                   max_cluster=250, big=25):
    """The part pair metrics cannot see. A rule that merges thousands of unlabelled
    records wrongly barely moves pairwise precision but lights these up."""
    sizes = sorted((len(v) for v in clusters.values()), reverse=True)
    out = {"n_clusters": len(clusters), "largest": sizes[0] if sizes else 0,
           "over_max": [k for k, v in clusters.items() if len(v) > max_cluster],
           "size_p99": sizes[max(0, len(sizes) // 100)] if sizes else 0}

    # BRIDGE: did this rule weld two ALREADY-LARGE components together? That is the
    # signature of a mass false-merge (the registered-agent blob), not a normal gain.
    if baseline_clusters:
        base_of = {}
        for k, v in baseline_clusters.items():
            for r in v:
                base_of[r] = k
        bridges = []
        for k, v in clusters.items():
            hit = defaultdict(int)
            for r in v:
                if r in base_of:
                    hit[base_of[r]] += 1
            bigs = [c for c, n in hit.items() if len(baseline_clusters.get(c, ())) >= big]
            if len(bigs) > 1:
                bridges.append({"cluster": k, "size": len(v),
                                "merged_big_components": len(bigs)})
        out["bridges"] = bridges

    # COHESION: a cluster held together by a single edge is structurally suspect.
    if edges:
        deg = defaultdict(int)
        for e in edges:
            deg[e["from_record"]] += 1
            deg[e["to_record"]] += 1
        weak = [k for k, v in clusters.items()
                if len(v) >= big and sum(1 for r in v if deg[r] <= 1) / len(v) > 0.5]
        out["low_cohesion_clusters"] = weak
    return out


# ------------------------------------------- battery #4: person-safety invariant
def person_safety_battery(records):
    """A withheld individual must NEVER carry a cluster/entity id.

    If an entity id is a recomputable hash of name+address, publishing it for a masked
    person is a RE-IDENTIFICATION ORACLE: guess the name+address, recompute, confirm.
    It also lets aggregation regroup a masked person's records across datasets --
    rebuilding exactly the person we withheld. Verified holding live 2026-08-25
    (65 withheld records sampled, 0 carried an id); this keeps it holding.

    `records`: iterable of dicts with entity_name / canonical_entity_id.
    """
    WITHHELD = "[INDIVIDUAL — NAME WITHHELD]"
    viol = [r for r in records
            if str(r.get("entity_name")) == WITHHELD and r.get("canonical_entity_id")]
    return {"withheld_seen": sum(1 for r in records
                                 if str(r.get("entity_name")) == WITHHELD),
            "violations": len(viol),
            "examples": [(r.get("record_id"), r.get("canonical_entity_id")) for r in viol[:5]]}


# ============================================================================
# ATTACHMENT TIER  (the name-bridge)
# ============================================================================
# An ATTACHMENT says "these records are probably the same entity" WITHOUT
# collapsing identity. It exists because the name-bridge is uncorroboratable by
# construction on the population it targets: if the strong-id side carries no
# address, address cannot corroborate, and name-similarity alone is the one thing
# owner_name_linkage_scope forbids merging on.
#
# Attachment edge contract (separate type -- MUST NOT enter the union):
#   from_entity   str    the anchor (a strong-id cluster id)
#   to_record     str    record_id being attached
#   confidence    float  0-1, entropy-weighted (distinctive name high, common near-zero)
#   signal        str    e.g. 'name_bridge'
#   justification dict   why -- surfaced per-link in the entity view

def attachment_isolation(records, merge_edges, attach_edges, strong_ids=None):
    """THE proof that attachments stayed attachments.

    Clusters derived from (merge edges) must be IDENTICAL to clusters derived from
    (merge edges + attachment edges). If they differ, an attachment leaked into the
    union and a name match grew a cluster -- the exact registered-agent/common-surname
    blob we refused to build. This is a structural assertion, not a threshold, so it
    cannot be tuned away.
    """
    _, base, _ = cluster(merge_edges, records, strong_ids)
    coerced = [{"from_record": a.get("from_entity", a.get("from_record")),
                "to_record": a["to_record"], "tier": "T2",
                "signal": a.get("signal", "attachment")} for a in attach_edges]
    _, withatt, _ = cluster(list(merge_edges) + coerced, records, strong_ids)
    norm = lambda cl: sorted(tuple(sorted(v)) for v in cl.values())
    same = norm(base) == norm(withatt)
    return {"isolated": same,
            "clusters_merge_only": len(base),
            "clusters_if_attached": len(withatt),
            "detail": "attachments did NOT alter clustering" if same
                      else "VIOLATION: an attachment changed the clustering -- it is merging"}


def score_attachments(attach_edges, truth_of, anchor_truth, ks=(1, 5, 10)):
    """Ranking quality, which is the right gate for a tier that does not merge.

    truth_of:     record_id -> true entity label
    anchor_truth: anchor id -> true entity label
    Reports precision@k per anchor (averaged) and calibration: mean confidence of
    correct vs incorrect attachments. Well-calibrated means correct links score higher.
    """
    by_anchor = defaultdict(list)
    for a in attach_edges:
        anc = a.get("from_entity", a.get("from_record"))
        by_anchor[anc].append(a)
    prec = {k: [] for k in ks}
    right, wrong = [], []
    for anc, edges in by_anchor.items():
        want = anchor_truth.get(anc)
        ranked = sorted(edges, key=lambda e: -(e.get("confidence") or 0))
        for e in ranked:
            ok = truth_of.get(e["to_record"]) == want
            (right if ok else wrong).append(e.get("confidence") or 0)
        for k in ks:
            top = ranked[:k]
            if top:
                hit = sum(1 for e in top if truth_of.get(e["to_record"]) == want)
                prec[k].append(hit / len(top))
    avg = lambda xs: (sum(xs) / len(xs)) if xs else None
    return {"anchors": len(by_anchor), "attachments": len(attach_edges),
            **{f"precision@{k}": avg(v) for k, v in prec.items()},
            "mean_conf_correct": avg(right), "mean_conf_incorrect": avg(wrong),
            "calibrated": (avg(right) or 0) > (avg(wrong) or 0) if (right and wrong) else None}


def person_safety_attachments(attach_edges, record_lookup):
    """Battery #4 extended -- and attachment is where it matters MOST.

    Attachment IS aggregation: it asserts a group of records belongs together. Pointing
    an attachment at a WITHHELD individual re-exposes them by association -- it publishes
    "this masked person belongs with this named entity", which is a linkage we withheld the
    name specifically to prevent. Nulling the id (the 2026-08-25 containment) does NOT
    cover this: the attachment edge is a second, independent channel to the same disclosure.

    record_lookup: record_id -> {'entity_name': ...}
    """
    WITHHELD = "[INDIVIDUAL — NAME WITHHELD]"
    viol = [a for a in attach_edges
            if str((record_lookup.get(a["to_record"]) or {}).get("entity_name")) == WITHHELD]
    return {"attachments": len(attach_edges), "violations": len(viol),
            "examples": [(a.get("from_entity", a.get("from_record")), a["to_record"])
                         for a in viol[:5]],
            "detail": "no attachment targets a withheld individual" if not viol
                      else "VIOLATION: attachment re-exposes masked individuals by association"}
