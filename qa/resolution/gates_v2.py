"""
Gates A/B/C for token_df v2 (post-hybrid). READ-ONLY, offline.

Runs the PRE-REGISTERED bars fixed on 2026-08-26 BEFORE the v2 numbers existed:
  GATE A  census tokens in the lake-derived table  -> EXACTLY ZERO, any occurrence = REJECT
          (binary by construction: the hybrid LEFT JOINs census out, so a hit is a hard bug)
  GATE B  head (top 1000) GIVEN-name rate          -> REJECT if > 0.02
          belt against a silent no-op of the Gate A exclusion. Keyed on GIVEN names, not
          surnames: 20/20 sampled ordinary business words (GREEN/KING/WHITE/BROWN/HILL/
          STONE/CHURCH...) are census SURNAMES, so surname-thresholding false-rejects a
          clean table. A business is rarely named JOHN.
  GATE C  human read of a uniform random rare-tail sample -> WRITTEN verdict, no threshold.
          The ONLY check that can see the residual A is structurally blind to: rare surnames
          BELOW the 7,500-name list cutoff, which are not in the list being checked against.

usage: gates_v2.py <accept_input.json> [--audit N]   |   --selftest
"""
import os
import json, sys, importlib.util, re

GATE_B_MAX = 0.02

def census():
    spec = importlib.util.spec_from_file_location(
        "store", os.environ.get("PQ_STORE_PY", "server/store.py"))
    m = importlib.util.module_from_spec(spec)
    try: spec.loader.exec_module(m)
    except Exception as e: print("  (store warn %s)" % repr(e)[:50])
    return getattr(m, "_SURNAMES_COMMON", frozenset()), getattr(m, "_GIVEN_CLEAN", frozenset())

def gate_a(tokens, surn, giv, audit=None):
    hits = sorted({str(t).upper() for t in tokens if str(t).upper() in surn or str(t).upper() in giv})
    print("GATE A -- census tokens in lake-derived table (bar: EXACTLY ZERO)")
    audit_bad = False
    if audit is not None:
        print("  job's CENSUS-LEAK-AUDIT reports: %s" % audit)
        if int(audit) != 0:
            audit_bad = True
            print("  [FAIL] job's own audit is non-zero -> exclusion did not apply")
    print("  independent recount over supplied tokens: %d" % len(hits))
    if audit_bad and not hits:
        # DISAGREEMENT between the job's full-table audit and my slice recount.
        # Either the exclusion no-op'd (and my slice happens to miss the offenders),
        # or the audit is wrong. Both are disqualifying: a table whose own integrity
        # signal contradicts an independent count is not adoptable on either reading.
        print("  [FAIL] REJECT -- job audit says %s, my recount says 0. A table whose own" % audit)
        print("         audit disagrees with an independent count is not adoptable either way.")
        return False
    if hits:
        print("  offenders: %s" % ", ".join(hits[:20]))
        print("  [FAIL] REJECT -- a census token present means the LEFT JOIN exclusion no-op'd.")
        return False
    print("  [PASS] zero census tokens")
    return True

def gate_b(head, surn, giv):
    toks = [str(r["token"]).upper() for r in head]
    g = [t for t in toks if t in giv]
    s = [t for t in toks if t in surn]
    rate = len(g) / len(toks) if toks else 0.0
    print("\nGATE B -- head GIVEN-name rate (bar: <= %.2f)" % GATE_B_MAX)
    print("  head tokens=%d  given-name hits=%d (%.4f)  [surname hits=%d, informational only]"
          % (len(toks), len(g), rate, len(s)))
    if g: print("  given names present: %s" % ", ".join(sorted(set(g))[:20]))
    ok = rate <= GATE_B_MAX
    print("  [%s] %s" % ("PASS" if ok else "FAIL",
          "within bar" if ok else "REJECT -- given names in head indicate person records tokenized"))
    return ok

def gate_c(sample, surn, giv, seed=None):
    """Evidence for a WRITTEN call. Distinctive-surname shape is the signal; the census
    lists cannot judge it (these are BELOW the cutoff by definition), so a human reads."""
    toks = [str(r["token"] if isinstance(r, dict) else r).upper() for r in sample]
    print("\nGATE C -- human read, uniform random rare-tail sample (n=%d, seed=%s)" % (len(toks), seed))
    known = [t for t in toks if t in surn or t in giv]
    if known:
        print("  [!] %d sample tokens are census names -- should be impossible post-hybrid;" % len(known))
        print("      that is a GATE A failure surfacing here: %s" % ", ".join(sorted(set(known))[:15]))
    # heuristics are HINTS for the reader, never a verdict
    caps = [t for t in toks if re.fullmatch(r"[A-Z][A-Z'\-]{3,14}", t or "")]
    print("  %d/%d tokens are single alphabetic words (candidate name-shaped)" % (len(caps), len(toks)))
    print("\n  --- READ THESE (first 60 of the random sample) ---")
    for i in range(0, min(60, len(toks)), 6):
        print("   " + "  ".join("%-16s" % t for t in toks[i:i+6]))
    print("\n  Judgement: DISTINCTIVE personal surnames (ABERNATHY / KOWALCZYK / DELACRUZ)")
    print("  mean the trust/person-vehicle exclusion missed them -> REJECT.")
    print("  Odd business words, foreign terms, product names, abbreviations -> clean.")
    print("  This gate has NO threshold by design and returns no verdict: review writes one.")
    return None

def run(path, audit=None):
    surn, giv = census()
    d = json.load(open(path))
    head = d.get("head") or []
    sample = d.get("rare_tail_sample") or d.get("rare_tail") or []
    seed = (d.get("metadata") or {}).get("sample_seed") or d.get("seed")
    all_tok = [r["token"] for r in head] + [(r["token"] if isinstance(r, dict) else r) for r in sample]
    a = gate_a(all_tok, surn, giv, audit)
    b = gate_b(head, surn, giv)
    gate_c(sample, surn, giv, seed)
    print("\n" + "=" * 58)
    print("GATE A: %s   GATE B: %s   GATE C: written verdict required"
          % ("PASS" if a else "FAIL", "PASS" if b else "FAIL"))
    if not (a and b):
        print("VERDICT: REJECT -- do not adopt (a hard gate failed)")
        return False
    print("VERDICT: A and B PASS -- adoption BLOCKED pending review's written call on C")
    return True

def selftest():
    surn, giv = census()
    clean_head = [{"token": t} for t in ["HOLDINGS","PLUMBING","VENTURES","LOGISTICS","ROOFING"] * 200]
    dirty_head = [{"token": t} for t in ["HOLDINGS","JOHN","MARY","JAMES","ROBERT"] * 200]
    ok = True
    print("SELF-TEST A1 clean tokens"); ok &= gate_a([r["token"] for r in clean_head], surn, giv, audit=0) is True
    print("\nSELF-TEST A2 census token present (must FAIL)")
    ok &= gate_a(["HOLDINGS","SMITH"], surn, giv, audit=0) is False
    print("\nSELF-TEST B1 clean head"); ok &= gate_b(clean_head, surn, giv) is True
    print("\nSELF-TEST B2 given-name-laden head (must FAIL)"); ok &= gate_b(dirty_head, surn, giv) is False
    print("\nSELF-TEST A3 job audit non-zero is surfaced")
    gate_a(["HOLDINGS"], surn, giv, audit=7)
    print("\n" + "=" * 58)
    print("SELF-TEST:", "ALL GREEN -- gates fire on dirty, silent on clean" if ok else "BROKEN")
    return ok

if __name__ == "__main__":
    if "--selftest" in sys.argv: sys.exit(0 if selftest() else 1)
    if len(sys.argv) < 2: print(__doc__); sys.exit(2)
    au = sys.argv[sys.argv.index("--audit")+1] if "--audit" in sys.argv else None
    sys.exit(0 if run(sys.argv[1], au) else 1)
