"""
Acceptance gate for token_df.parquet, run BEFORE the table is adopted by anything.

Four checks, in the order that catches the expensive mistakes first:
  1. METADATA  -- snapshot/seed/classifier/normalizer + the TWO sample rates. Missing at
                  canary time is a cheap fix; missing in the final artifact is a second paid run.
  2. SCHEMA    -- loads, and IDF computes sanely.
  3. PERSON-LEAK -- the pre-registered gate (thresholds below), proving the business filter
                  WORKED rather than that it was intended.
  4. SANITY    -- distribution looks like business tokens, not noise.

PRE-REGISTERED THRESHOLDS (fixed BEFORE the data existed, deliberately, so the bar cannot
be chosen after seeing the result):
    person_token_rate = fraction of tokens present in _SURNAMES_COMMON or _GIVEN_CLEAN
    rare tail = DF 1..3        head = top 1000 tokens by DF
    REJECT if  rare_rate > 3.0 * head_rate   OR   rare_rate > 0.40 absolute

Rationale for the ratio (self-normalising): legitimate business names DO contain surnames
("SMITH PLUMBING"), but those tokens RECUR and land in the HEAD. A person-name leak produces
many near-unique surnames concentrated in the RARE tail. The absolute ceiling catches the
case where head and tail are both contaminated.

usage: accept_token_df.py <token_df.parquet|json> [--meta metadata.json]
       accept_token_df.py --selftest
"""
import os
import json, sys, os, importlib.util

RATIO_MAX = 3.0
ABS_MAX = 0.40
# The keys the Modal job ACTUALLY writes into the promoted _metadata.json (2026-08-27): this gate was
# written alongside the spec and had never been run against a real artifact — it expected lake_snapshot /
# sample_seed / token_normalizer_version and would have REJECTED 100% of real artifacts on the naming difference
# alone. Aligned to what exists (the artifact is promoted + live; renaming keys in the job would need a paid
# re-run and re-promote for a cosmetic diff). NO dual-name tolerance: there is exactly one artifact schema, and
# accepting both names would quietly mask a real schema change later. A gate that has only seen synthetic input
# is an untested assertion, not a gate — same "verified against a proxy" failure we hit at every layer this week.
REQUIRED_META = ["snapshot", "seed", "classifier_version",
                 "normalizer_version", "entity_sample_rate", "record_sample_rate"]

# CANONICAL IDF CONSTRUCTION (two independent reviewers, 2026-08-27). The gate that VALIDATES token_df is the one
# that CONSTRUCTS the resolver's weights from it — a single construction path, so the adoption gate and the
# scorer cannot build the IDF two different ways (the third-twin risk we've paid for twice). Reads the census
# from server/census_*.json DIRECTLY, never store.py's masking frozensets (a live tuning surface for a different
# problem — see test_census_source). Import build_token_idf from the recall harness; do not hand-roll it.
_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
_SURN = os.path.join(_ROOT, "server", "census_surnames_common_v1.json")
_GIVEN = os.path.join(_ROOT, "server", "census_given_names_v1.json")
CENSUS_TOKENS_EXPECTED = 11805   # = census_tokens_excluded in the promoted token_df metadata (test_census_source pin)


def _entity_resolve():
    spec = importlib.util.spec_from_file_location(
        "entity_resolve", os.path.join(_ROOT, "ingest", "entity_resolve.py"))
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def build_token_idf(dfmap, total_docs, *, expect_census=CENSUS_TOKENS_EXPECTED):
    """The ONE place the resolver's global IDF is built from an accepted token_df. Loads the census from the
    table's own source, checks its size against the pin (a census-file change trips here, same as
    test_census_source), and constructs the 4-case IDF via make_token_idf — which RAISES if any census token is
    present in token_df (the spec's hard bug). Returns the idf callable."""
    er = _entity_resolve()
    census = er._load_census_freq(_SURN, _GIVEN)
    if expect_census is not None and len(census) != int(expect_census):
        raise ValueError(f"census union {len(census)} != expected {expect_census} — the census files changed vs "
                         "the list that built token_df; every census-routed IDF weight would move. Do not adopt.")
    return er.make_token_idf(dfmap, total_docs, census)

def _census():
    spec = importlib.util.spec_from_file_location(
        "store", os.environ.get("PQ_STORE_PY", "server/store.py"))
    m = importlib.util.module_from_spec(spec)
    try:
        spec.loader.exec_module(m)
    except Exception as e:
        print("  (store load warn: %s)" % repr(e)[:60])
    return (getattr(m, "_SURNAMES_COMMON", frozenset()),
            getattr(m, "_GIVEN_CLEAN", frozenset()))

def person_rate(tokens, surn, giv):
    if not tokens:
        return None
    hits = sum(1 for t in tokens if str(t).upper() in surn or str(t).upper() in giv)
    return hits / len(tokens)

def check_metadata(meta):
    missing = [k for k in REQUIRED_META if not meta.get(k)]
    ok = not missing
    print("  [%s] metadata: %s" % ("PASS" if ok else "FAIL",
          "all present" if ok else "MISSING %s" % missing))
    if meta.get("entity_sample_rate") and meta.get("record_sample_rate"):
        same = meta["entity_sample_rate"] == meta["record_sample_rate"]
        print("  [%s] sample rates recorded SEPARATELY: entity=%s record=%s%s" % (
              "WARN" if same else "PASS", meta["entity_sample_rate"], meta["record_sample_rate"],
              "  <- identical; confirm these really are two populations" if same else ""))
    return ok

def _evidence(rare_tokens, surn, giv):
    """EVIDENCE, not a threshold. Does NOT change the verdict.

    The two pre-registered thresholds cover different regimes and leave a middle band:
    a HIGH head rate caps the ratio (head=0.40 means the ratio cannot exceed 2.5x even if
    the rare tail is 100% person names -- the absolute catches that), while a LOW head rate
    makes the ratio hypersensitive. A leak sitting between the two (e.g. rare=0.35, head=0.15)
    passes both. So print the matching tokens and let a human read them: the census lists
    contain many ORDINARY WORDS (CHURCH, POWER, SURFACE, PASS, JUDGE -- all real surnames),
    so a business table legitimately has a nonzero person-token rate. What a real leak looks
    like is DISTINCTIVE personal surnames. That distinction is obvious to a reader and
    invisible to a rate.
    """
    hits = [t for t in rare_tokens if str(t).upper() in surn or str(t).upper() in giv]
    if not hits:
        print("      evidence: no census-name tokens in the rare tail")
        return False
    print("      evidence -- rare-tail tokens matching census lists (%d):" % len(hits))
    print("        %s" % ", ".join(sorted(set(str(h).upper() for h in hits))[:25]))
    print("        READ THESE: ordinary words that happen to be surnames (CHURCH/POWER/PASS)")
    print("        are expected; distinctive personal surnames mean the filter leaked,")
    print("        regardless of whether either threshold fired.")
    return True


def check_person_leak_slices(rare_rows, head_rows, surn, giv):
    """Same PRE-REGISTERED gate, applied to a pre-sliced input. Thresholds unchanged."""
    rare = [r["token"] for r in rare_rows]
    head = [r["token"] for r in head_rows]
    rr, hr = person_rate(rare, surn, giv), person_rate(head, surn, giv)
    if rr is None or hr is None or hr == 0:
        print("  [WARN] cannot compute ratio (rare=%s head=%s)" % (len(rare), len(head)))
        if rr is not None and rr > ABS_MAX:
            print("  [FAIL] rare-tail absolute rate %.3f > %.2f" % (rr, ABS_MAX)); return False
        return rr is not None and rr <= ABS_MAX
    ratio = rr / hr
    bad = (ratio > RATIO_MAX) or (rr > ABS_MAX)
    print("  person-token rate  rare=%.3f  head=%.3f  ratio=%.2fx" % (rr, hr, ratio))
    print("  [%s] person-leak gate (reject if ratio>%.1f or rare>%.2f)" % (
          "FAIL" if bad else "PASS", RATIO_MAX, ABS_MAX))
    needs_read = _evidence(rare, surn, giv)
    if bad:
        print("      -> business filter LEAKED. REJECT -- do not adopt.")
        return "REJECT"
    return "CONDITIONAL" if needs_read else "PASS"


def check_person_leak(rows, surn, giv):
    rare = [r["token"] for r in rows if 1 <= int(r["df"]) <= 3]
    head = [r["token"] for r in sorted(rows, key=lambda r: -int(r["df"]))[:1000]]
    rr, hr = person_rate(rare, surn, giv), person_rate(head, surn, giv)
    if rr is None or hr is None or hr == 0:
        print("  [WARN] cannot compute rates (rare=%s head=%s)" % (len(rare), len(head)))
        if rr is not None and rr > ABS_MAX:
            print("  [FAIL] rare-tail absolute rate %.3f > %.2f" % (rr, ABS_MAX)); return False
        return rr is not None and rr <= ABS_MAX
    ratio = rr / hr
    bad = (ratio > RATIO_MAX) or (rr > ABS_MAX)
    print("  rare-tail tokens: %d  head tokens: %d" % (len(rare), len(head)))
    print("  person-token rate  rare=%.3f  head=%.3f  ratio=%.2fx" % (rr, hr, ratio))
    print("  [%s] person-leak gate (reject if ratio>%.1f or rare>%.2f)" % (
          "FAIL" if bad else "PASS", RATIO_MAX, ABS_MAX))
    if bad:
        print("      -> business filter LEAKED. This is a person-name frequency table")
        print("         wearing a business label. REJECT -- do not adopt.")
    return not bad

def load_accept_input(d):
    """Consume the job's _accept_input.json: {rare_tail:[{token,df}], head:[...], totals:{...}}.

    The job PICKS the slice; we still compute every rate ourselves against our own census
    lists and our own pre-registered thresholds. totals.df_histogram is the audit -- it lets
    us confirm the slice sizes are consistent with the distribution, so a buggy or convenient
    slice is visible rather than silently trusted.
    """
    rare = d.get("rare_tail") or []
    head = d.get("head") or []
    tot = d.get("totals") or {}
    hist = tot.get("df_histogram") or {}
    exp = sum(int(v) for k, v in hist.items() if str(k).isdigit() and 1 <= int(k) <= 3)
    print("  slice audit: rare_tail=%d head=%d n_tokens=%s total_docs=%s"
          % (len(rare), len(head), tot.get("n_tokens"), tot.get("total_docs")))
    if exp:
        agree = abs(len(rare) - exp) <= max(1, int(0.02 * exp))
        print("  [%s] rare_tail size vs df_histogram(1..3)=%d %s"
              % ("PASS" if agree else "FAIL", exp,
                 "" if agree else "<- SLICE INCONSISTENT with the distribution, do not trust it"))
        if not agree:
            return None, None
    else:
        print("  [WARN] df_histogram missing/unusable -- cannot audit the slice")
    if len(head) < 100:
        print("  [WARN] head has only %d tokens; ratio denominator will be noisy" % len(head))
    return rare, head


def load(path):
    if path.endswith(".json"):
        d = json.load(open(path))
        if isinstance(d, dict) and ("rare_tail" in d or "head" in d):
            return d          # handled by run()
        return d if isinstance(d, list) else d.get("rows", [])
    import duckdb
    return [dict(zip(("token", "df"), r)) for r in
            duckdb.connect().execute(
                "SELECT token, df FROM read_parquet(?)", [path]).fetchall()]

def run(path, metapath=None):
    surn, giv = _census()
    print("census lists: surnames=%d given=%d\n" % (len(surn), len(giv)))
    meta = {}
    if metapath and os.path.exists(metapath):
        meta = json.load(open(metapath))
    elif path.endswith(".json"):
        raw = json.load(open(path))
        if isinstance(raw, dict):
            meta = raw.get("metadata", {})
    print("CHECK 1 metadata"); m_ok = check_metadata(meta)
    rows = load(path)
    print("\nCHECK 2 schema")
    if isinstance(rows, dict):                      # _accept_input.json shape
        rare, head = load_accept_input(rows)
        if rare is None:
            print("  [FAIL] slice failed its own audit"); print("\nVERDICT: REJECT"); return False
        s_ok = bool(rare) or bool(head)
        print("  [%s] accept-input slice loaded" % ("PASS" if s_ok else "FAIL"))
        print("\nCHECK 3 person-leak gate")
        p_res = check_person_leak_slices(rare, head, surn, giv) if s_ok else "REJECT"
        p_ok = p_res in ("PASS", "CONDITIONAL")
        conditional = (p_res == "CONDITIONAL")
    else:
        s_ok = bool(rows) and all("token" in r and "df" in r for r in rows[:50])
        print("  [%s] %d rows, token/df present" % ("PASS" if s_ok else "FAIL", len(rows)))
        if s_ok:  # CHECK 2b: the IDF the resolver will use must CONSTRUCT from this table (single path)
            try:
                dfmap = {r["token"]: int(r["df"]) for r in rows}
                td = int(meta.get("token_df_total_docs") or 0) or max(dfmap.values(), default=1)
                build_token_idf(dfmap, td)
                print("  [PASS] IDF constructs via make_token_idf: census disjoint from token_df, census size pinned")
            except Exception as e:
                print("  [FAIL] IDF construction: %s" % repr(e)[:140]); s_ok = False
        print("\nCHECK 3 person-leak gate"); p_ok = check_person_leak(rows, surn, giv) if s_ok else False
        conditional = False
    ok = m_ok and s_ok and p_ok
    print("\n" + "=" * 56)
    if ok and conditional:
        # The pre-registered thresholds have a MIDDLE BAND (a leak with rare<0.40 and
        # ratio<3.0 passes both). Rather than retune numbers fixed before the data existed,
        # refuse to AUTO-pass when there is evidence a human must read.
        print("VERDICT: ADOPT-PENDING-HUMAN-READ -- thresholds passed, but census-name tokens")
        print("         are present in the rare tail. Read the evidence list above and decide.")
        print("         Do NOT adopt on the exit code alone.")
    else:
        print("VERDICT:", "ADOPT" if ok else "REJECT -- do not adopt this table")
    return ok

def selftest():
    """Clean AND dirty fixtures. A gate that only sees a clean table proves nothing."""
    surn, giv = _census()
    biz_head = [{"token": t, "df": 5000} for t in
                ["HOLDINGS","PROPERTIES","VENTURES","LOGISTICS","DENTAL","ROOFING",
                 "SMITH","JOHNSON"]] * 125          # surnames legitimately recur in the HEAD
    clean_tail = [{"token": t, "df": 2} for t in
                  ["ZYMOGEN","QUANTIFI","BOROSIL","TERRAFIRMA","XYLEM","KOMBUCHERIA",
                   "AEROTHERM","NUTRALLOY","VITRAGE","OBSIDIA"]]
    leaked_tail = [{"token": t, "df": 1} for t in
                   list(sorted(surn))[:40] + list(sorted(giv))[:40]]
    print("SELF-TEST A: clean business table (surnames present but only in the HEAD)")
    a = check_person_leak(biz_head + clean_tail, surn, giv)
    print("  expected PASS -> %s" % ("PASS" if a else "FAIL (self-test broken)"))
    print("\nSELF-TEST B: LEAKED table (rare tail full of census names)")
    b = check_person_leak(biz_head + leaked_tail, surn, giv)
    print("  expected FAIL -> %s" % ("FAIL correctly detected" if not b else "PASS (GATE IS BLIND)"))
    print("\nSELF-TEST C: metadata missing fields")
    c = check_metadata({"lake_snapshot": "x"})
    print("  expected FAIL -> %s" % ("FAIL correctly detected" if not c else "PASS (blind)"))
    print("\nSELF-TEST D: metadata complete")
    d = check_metadata({k: "v" for k in REQUIRED_META})
    print("  expected PASS -> %s" % ("PASS" if d else "FAIL (self-test broken)"))
    good = a and (not b) and (not c) and d
    print("\n" + "=" * 56)
    print("SELF-TEST:", "ALL GREEN -- gate fires on dirty, stays silent on clean" if good else "BROKEN")
    return good

if __name__ == "__main__":
    if "--selftest" in sys.argv:
        sys.exit(0 if selftest() else 1)
    if len(sys.argv) < 2:
        print(__doc__); sys.exit(2)
    mp = sys.argv[sys.argv.index("--meta") + 1] if "--meta" in sys.argv else None
    sys.exit(0 if run(sys.argv[1], mp) else 1)
