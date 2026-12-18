#!/usr/bin/env python3
"""LOCAL person-safety proof for the /v2-over-real-data path (no live serve, no R2).

The /v2 Cloudflare path reads the person-safe-AT-REST gold tables (mask_at_write.py output).
This asserts those tables pass the ACCEPTANCE GATE's OWN person-shape predicates — the exact
_person_shaped + _scan_attributes the P13/P15 golden probes use against the live serve. If zero
person-shaped values survive in entity_name / title / attributes across every masked table, then
serving those rows verbatim passes P13/P15 BY CONSTRUCTION (the serve does no further masking).

This is a pre-registration proof: it lets /v2 clear the person-safety gate before any R2 write.
Run:  .venv/bin/python qa/v2_person_safety_local.py [glob]   (default data/gold_safe/*.parquet)
"""
import sys, os, glob, json
sys.path.insert(0, os.path.dirname(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "server"))
from golden_probes import _person_shaped, _scan_attributes  # the acceptance gate's OWN predicates
from oflib import WITHHELD
import store  # for _is_biz_py: a person-shaped value that is a genuine BUSINESS is not a leak
import duckdb

def _leak(v):
    # true invariant: a value in plain view is a leak iff it is person-shaped AND not a business.
    # _person_shaped is the INDEPENDENT person predicate (catches serve-mask blind spots);
    # store._is_biz_py is the well-tested business classifier (spelled-out INC/CORP, brands, etc.)
    return bool(v) and _person_shaped(v) and not store._is_biz_py(v)

pat = sys.argv[1] if len(sys.argv) > 1 else "data/gold_safe/*.parquet"
files = sorted(f for f in glob.glob(pat) if not f.endswith("_ledger.jsonl"))
con = duckdb.connect()
total_rows = 0
leaks = []  # (table, kind, record_id, value)
skipped = []  # (table, reason) — a file we could NOT scan is NOT a pass; report loudly

for f in files:
    tbl = os.path.basename(f)[:-8]
    try:
        cols = {d[0] for d in con.execute(f"describe select * from read_parquet('{f}')").fetchall()}
    except Exception as e:
        skipped.append((tbl, str(e).split("\n")[0][:80]))
        continue
    sel = [c for c in ("record_id", "entity_name", "title", "attributes") if c in cols]
    n = 0
    for row in con.execute(f"SELECT {', '.join(sel)} FROM read_parquet('{f}')").fetchall():
        n += 1
        d = dict(zip(sel, row))
        rid = d.get("record_id", "?")
        # P13: entity_name must not be a bare person-shaped value (and not a business)
        en = d.get("entity_name")
        if isinstance(en, str) and en != WITHHELD and _leak(en):
            leaks.append((tbl, "entity_name", rid, en[:60]))
        # P15: a shown title must not embed a person. Titles are 'OWNER — CATEGORY' or
        # 'PREFIX — OWNER'; the category tail ('PEDDLER, NON-FOOD') false-matches the comma
        # person shape, so check the OWNER (entity_name) instead — a shown title whose owner is
        # a person leaks that person. Also scan any em-dash segment that is itself person-shaped
        # AND not a business (catches a person embedded without going through entity_name).
        t = d.get("title")
        if isinstance(t, str) and t != WITHHELD:
            if isinstance(en, str) and en != WITHHELD and _leak(en):
                # owner is a person but the title (which embeds the owner) is shown -> leak
                leaks.append((tbl, "title(owner)", rid, t[:60]))
            else:
                # a person embedded in a title segment not via entity_name (e.g. PREFIX — OWNER).
                # skip comma-form segments: category tails ('PEDDLER, NON-FOOD') false-match it.
                for seg in (s.strip() for s in t.split("—")):
                    if "," not in seg and _leak(seg):
                        leaks.append((tbl, "title(seg)", rid, t[:60])); break
        # P15: no person-shaped value anywhere in attributes (business values are not leaks)
        a = d.get("attributes")
        if isinstance(a, str):
            try:
                a = json.loads(a)
            except Exception:
                a = None
        if a:
            hits = []
            _scan_attributes(a, hits, str(rid))
            for h in hits:
                if not store._is_biz_py(h["value"]):
                    leaks.append((tbl, "attr" + h["path"][-24:], rid, h["value"]))
    total_rows += n

print("=" * 64)
scanned = len(files) - len(skipped)
print(f"/v2 LOCAL person-safety: {scanned}/{len(files)} tables scanned, {total_rows:,} rows")
print(f"person-shaped leaks (P13/P15 predicate): {len(leaks)}")
for tbl, kind, rid, v in leaks[:25]:
    print(f"   LEAK [{tbl}] {kind} {rid}: {v!r}")
if skipped:
    print(f"SKIPPED (unreadable — NOT cleared): {len(skipped)}")
    for tbl, why in skipped:
        print(f"   SKIP [{tbl}]: {why}")
print("=" * 64)
ok = (not leaks) and (not skipped)
if leaks:
    verdict = f"FAIL — {len(leaks)} person-shaped values would serve. BLOCKS /v2."
elif skipped:
    verdict = f"INCOMPLETE — {len(skipped)} table(s) unreadable; re-run before clearing /v2."
else:
    verdict = "PASS — /v2-over-real-data clears P13/P15 by construction. Safe to serve."
print("VERDICT:", verdict)
sys.exit(0 if ok else 1)
