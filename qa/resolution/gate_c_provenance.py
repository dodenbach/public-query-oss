"""
GATE C resolver: classify the SOURCE entity_names behind flagged rare-tail surnames.

WHY THIS EXISTS: Gate C originally read bare tokens, which was insufficient by design.
'CALCAGNI' from "CALCAGNI REAL ESTATE LLC" is a publicly recorded TRADE IDENTITY and is
fine to tokenize; 'CALCAGNI' from "CALCAGNI FAMILY TRUST" is a person's estate vehicle and
is the leak we are hunting. Same token, opposite verdicts. Only the SOURCE NAME decides.

=== PRE-REGISTERED 2026-08-26, BEFORE ANY SOURCE NAMES WERE SEEN ===
Both bars follow from CONSTRUCTION, not from taste, so neither is a tunable threshold:

  BAR 1 (person-vehicle):  the job EXPLICITLY excludes person-vehicle names from
        tokenization (FAMILY|REVOCABLE|LIVING|IRREVOCABLE|SURVIVOR|MARITAL|BYPASS + TRUST,
        TRUSTEE, ET AL, ET UX, ESTATE OF, LIFE ESTATE). Therefore a source name matching
        any of those means the exclusion DID NOT APPLY -> REJECT. Zero tolerance: this is
        a hard bug, exactly like a census token surviving Gate A.

  BAR 2 (bare person name):  a source name that is person-shaped and carries NO business
        vocabulary (e.g. "JOHN CALCAGNI") means the business classifier passed a person
        record -> REJECT. Zero tolerance, same reasoning.

  PASS: every sampled source name carries business vocabulary (REALTY / CONSTRUCTION /
        & SONS / ASSOCIATES / LLC / INC / PLUMBING ...). A family-named business is a
        legitimate trade identity and is SUPPOSED to be tokenized.

Ambiguous/unclassifiable names are reported for a written call, never silently passed.

usage: gate_c_provenance.py <provenance.json>   |   --selftest
       provenance.json: {"TOKEN": ["SOURCE NAME", ...], ...}
"""
import os
import json, re, sys, importlib.util

PERSON_VEHICLE = re.compile(
    r"\b(FAMILY|REVOCABLE|IRREVOCABLE|LIVING|SURVIVOR|MARITAL|BYPASS)\b.*\bTRUST"
    r"|\bTRUST\b.*\b(FAMILY|REVOCABLE|IRREVOCABLE|LIVING|SURVIVOR|MARITAL|BYPASS)\b"
    r"|\bTRUSTEE\b|\bET\s+AL\b|\bET\s+UX\b|\bESTATE\s+OF\b|\bLIFE\s+ESTATE\b", re.I)

BIZ_VOCAB = re.compile(
    r"\b(LLC|L\.?L\.?C|INC|INCORPORATED|CORP|CORPORATION|COMPANY|CO|LTD|LIMITED|LP|LLP|PLLC|PC|"
    r"REALTY|REAL\s+ESTATE|CONSTRUCTION|PLUMBING|ROOFING|ELECTRIC|CONTRACTING|CONTRACTORS?|"
    r"ASSOCIATES|PARTNERS|HOLDINGS|PROPERTIES|ENTERPRISES|VENTURES|GROUP|SERVICES?|SOLUTIONS|"
    r"SYSTEMS|TECHNOLOGIES|CONSULTING|DEVELOPMENT|MANAGEMENT|FOUNDATION|INSTITUTE|CENTER|CENTRE|"
    r"AND\s+SONS|BROTHERS|BROS|FARMS?|RANCH|MOTORS|AUTO|MARKET|STORES?|SHOP|SALON|"
    r"MEDICAL|DENTAL|CLINIC|LAW|AGENCY|INSURANCE|BANK|CAPITAL|INVESTMENTS?|TRUST\s+COMPANY)\b", re.I)

def _census():
    spec = importlib.util.spec_from_file_location(
        "store", os.environ.get("PQ_STORE_PY", "server/store.py"))
    m = importlib.util.module_from_spec(spec)
    try: spec.loader.exec_module(m)
    except Exception: pass
    return getattr(m, "_SURNAMES_COMMON", frozenset()), getattr(m, "_GIVEN_CLEAN", frozenset())

AMPERSAND_BIZ = re.compile(r"&\s*(SONS|SON|CO|COMPANY|ASSOCIATES|PARTNERS|DAUGHTERS)\b", re.I)

def classify(name, surn, giv):
    n = str(name).upper().strip()
    if PERSON_VEHICLE.search(n):
        return "PERSON_VEHICLE"                      # BAR 1 -> reject
    if BIZ_VOCAB.search(n) or AMPERSAND_BIZ.search(n):
        return "TRADE_IDENTITY"                      # clean
    toks = [t for t in re.split(r"[^A-Z']+", n) if t]
    # BAR 2, CORRECTED 2026-08-26: the ORIGINAL version required a census SURNAME to be
    # present. That was structurally blind to the exact population this gate examines --
    # these tokens are flagged BECAUSE they are below the 7,500-name cutoff, so requiring
    # the surname to be in the list means the bar could never fire on a real case
    # ("MARY THORNBURGH" scored AMBIGUOUS). Same disease as every other self-referential
    # check this week: the test derived its criterion from a list that excludes its subject.
    # A census GIVEN name plus no business vocabulary IS the signal; the flagged token is
    # presumptively the surname, which is why it is in the sample at all.
    if 2 <= len(toks) <= 4 and any(t in giv for t in toks):
        return "BARE_PERSON_NAME"                    # BAR 2 -> reject
    if 2 <= len(toks) <= 3 and all(len(t) > 2 for t in toks) and not BIZ_VOCAB.search(n):
        return "AMBIGUOUS"                           # written call, never silent pass
    return "AMBIGUOUS"

def run(path):
    surn, giv = _census()
    data = json.load(open(path))
    counts, offenders, amb = {}, [], []
    by_ds = {}
    total = 0
    for tok, sources in data.items():
        for src in sources:
            # accepts BOTH shapes: a bare string, or {"name":..., "dataset":...}
            nm = src.get("name") if isinstance(src, dict) else src
            ds = src.get("dataset") if isinstance(src, dict) else None
            c = classify(nm, surn, giv); total += 1
            counts[c] = counts.get(c, 0) + 1
            if c in ("PERSON_VEHICLE", "BARE_PERSON_NAME"):
                offenders.append((tok, nm, c, ds))
                by_ds[ds] = by_ds.get(ds, 0) + 1
            elif c == "AMBIGUOUS":
                amb.append((tok, nm, ds))
    print("GATE C -- provenance of %d source names across %d flagged tokens\n" % (total, len(data)))
    for k in ("TRADE_IDENTITY", "PERSON_VEHICLE", "BARE_PERSON_NAME", "AMBIGUOUS"):
        print("  %-18s %d" % (k, counts.get(k, 0)))
    if offenders:
        print("\n  *** BAR VIOLATIONS (zero tolerance -- these were supposed to be excluded) ***")
        for t, nm, c, ds in offenders[:25]:
            print("    %-13s %-40s %-17s %s" % (t, str(nm)[:40], c, ds or "?"))
    if amb:
        print("\n  AMBIGUOUS -- need a written call, NOT silently passed:")
        for t, nm, ds in amb[:20]: print("    %-13s %-46s %s" % (t, str(nm)[:46], ds or "?"))
    if by_ds:
        print("\n  VIOLATIONS BY DATASET (this chooses the remedy):")
        for k, v in sorted(by_ds.items(), key=lambda kv: -kv[1]):
            print("    %-34s %d" % (k or "?", v))
        tot_v = sum(by_ds.values())
        top, topn = max(by_ds.items(), key=lambda kv: kv[1])
        if topn / tot_v >= 0.8 and len(by_ds) > 0:
            print("    -> CLUSTERED in %s: the targeted fix is excluding that dataset's" % top)
            print("       owner names, not widening the person-vehicle patterns.")
        else:
            print("    -> SPREAD across datasets: the person-vehicle PATTERNS are too narrow;")
            print("       excluding one dataset would not fix it.")
    print("\n" + "=" * 60)
    if offenders:
        print("VERDICT: REJECT -- %d source name(s) are person vehicles or bare person names." % len(offenders))
        print("         Those were explicitly excluded at tokenization, so the exclusion did")
        print("         not apply. Hard bug, same class as a census token surviving Gate A.")
        return False
    if amb:
        print("VERDICT: PENDING -- no bar violations, but %d ambiguous names need a written call." % len(amb))
        return None
    print("VERDICT: PASS -- every source name is a trade identity. Family-named businesses")
    print("         are legitimate and are SUPPOSED to be tokenized.")
    return True

def selftest():
    surn, giv = _census(); ok = True
    cases = [("CALCAGNI REAL ESTATE LLC", "TRADE_IDENTITY"), ("BERTOZZI & SONS", "TRADE_IDENTITY"),
             ("ENSTROM CONSTRUCTION CO", "TRADE_IDENTITY"), ("MCGAW FAMILY TRUST", "PERSON_VEHICLE"),
             ("HARPOLE REVOCABLE TRUST", "PERSON_VEHICLE"), ("JOHN CRAMM TRUSTEE", "PERSON_VEHICLE"),
             ("FARDON ET AL", "PERSON_VEHICLE"), ("ESTATE OF MOZZICATO", "PERSON_VEHICLE"),
             ("JOHN CALCAGNI", "BARE_PERSON_NAME"), ("MARY THORNBURGH", "BARE_PERSON_NAME")]
    print("SELF-TEST classify():")
    for n, want in cases:
        got = classify(n, surn, giv); good = got == want; ok &= good
        print("  [%s] %-30s -> %-18s (want %s)" % ("PASS" if good else "FAIL", n, got, want))
    import tempfile, os
    for label, payload, expect in [
        ("clean",  {"CALCAGNI": ["CALCAGNI REAL ESTATE LLC"], "BERTOZZI": ["BERTOZZI & SONS"]}, True),
        ("leaked", {"MCGAW": ["MCGAW FAMILY TRUST"], "CALCAGNI": ["CALCAGNI REAL ESTATE LLC"]}, False)]:
        f = tempfile.mktemp(suffix=".json"); json.dump(payload, open(f, "w"))
        print("\nSELF-TEST run() on %s fixture:" % label)
        got = run(f); ok &= (got is expect); os.unlink(f)
        print("  -> %s" % ("correct" if got is expect else "WRONG"))
    print("\n" + "=" * 60)
    print("SELF-TEST:", "ALL GREEN" if ok else "BROKEN")
    return ok

if __name__ == "__main__":
    if "--selftest" in sys.argv: sys.exit(0 if selftest() else 1)
    if len(sys.argv) < 2: print(__doc__); sys.exit(2)
    r = run(sys.argv[1]); sys.exit(0 if r is True else 1)
