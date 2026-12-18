"""SERVE-ADDRESS DRIFT GUARD (2026-08-28).

server/store.py::at_address resolves /address by comparing the STORED address_base (written at INGEST time by
whichever adapter) against store.py's OWN base() computed at QUERY time:

    WHERE address_base = base(?)

So every adapter that writes address_base MUST compute base() byte-identically to store.py, or every record it
writes is SILENTLY unreachable via /address -- the empty-result class, indistinguishable from "no record here".
socrata_wave_ingest drifted exactly this way (4-suffix stdsuf + no extraction vs store's 9-suffix + extraction),
silently hiding up to 30% of the lake's /address lookups until review traced it.

This test extracts collapse/stdsuf/base from every module that defines base() and asserts each produces output
identical to store.py's over a probe corpus, so the NEXT adapter that ships a divergent base() fails CI instead
of silently hiding its rows. It is the build-time form of a positive control.

COVERAGE (review 2026-08-28, two holes closed):
  - PREFIXED copies of the serve rule (serve_base in modal_resolution_lake's drift scan) are checked TOO, and
    REGARDLESS of _EXCLUDE. _EXCLUDE is for a file's OWN intentionally-different base(), never for a renamed copy
    of the SERVE rule living beside it -- the backfill scan's validity rests on serve_base staying == store base.
  - the PROBE is derived, one row per suffix rule pulled from store's stdsuf chain, not 9 hand-picked strings that
    happened to exercise only 3 of 9 rules. This derives COVERAGE, not expected OUTPUT -- the oracle is still
    store.py::base -- so it is not the self-validating-check antipattern; it just guarantees every rule is exercised
    as the rule set grows.

EXCLUSIONS (deliberate; only for a module's OWN unprefixed base(), and asserted so a real serve base can't hide):
  - ingest/entity_resolve.py: no base() MACRO; addr_base_macro() carries a generator TEMPLATE that greps as one.
    Guarded separately by qa/resolution/test_addr_twin_generated.
  - ingest/modal_resolution_lake.py: its unprefixed base() is the RESOLUTION address key (keep-city, for T1
    clustering), intentionally NOT store's extract-to-suffix serve key. (Its serve_-prefixed copy IS still checked.)
  - ingest/modal_addr_corrob.py: a read-only 2026-08-30 corroboration PROBE whose base() is copied VERBATIM from
    modal_resolution_lake's RESOLUTION address key (same intentional serve-divergence). It writes no address_base to
    the served corpus, so it is not a serve adapter; excluded for the same reason as modal_resolution_lake.
"""
import os, re, glob, duckdb

_ROOT = os.path.join(os.path.dirname(__file__), "..")
_EXCLUDE = {"ingest/entity_resolve.py", "ingest/modal_resolution_lake.py", "ingest/modal_addr_corrob.py"}

def _macros(path, prefix=""):
    """Extract collapse/stdsuf/base (optionally serve_-prefixed) and rename prefixed -> bare so they execute."""
    t = open(path).read()
    out = {}
    for name in ("collapse", "stdsuf", "base"):
        m = re.search(r"CREATE OR REPLACE MACRO " + prefix + name + r"\(x\) AS\s.*?;", t, re.DOTALL)
        if m:
            s = m.group(0).replace(prefix + name + "(x)", name + "(x)", 1)
            for other in ("collapse", "stdsuf"):
                s = s.replace(prefix + other + "(", other + "(")
            out[name] = s
    return out

def _derived_probe():
    """One probe row per suffix rule base() actually reads, so every rule is exercised (review). base() depends
    on TWO lists and covering only the first leaves the second silently untested: (a) stdsuf's long->short WORDS
    (AVENUE, STREET, ...), 9 rules, and (b) base()'s EXTRACT suffix set (ST|AVE|AV|...|TRL|WALK), 22 entries. The
    derived stdsuf words only exercise the extract set for the abbreviations stdsuf happens to produce, so 12 of
    the 22 extract entries (AV|LN|WAY|HWY|SQ|PLZ|CIR|XING|ROW|PATH|TRL|WALK) could be dropped from a covered
    adapter undetected. Derive BOTH. Each assert also stops a future regex reshape from silently zeroing coverage
    while the test still greens -- COVERAGE derived, OUTPUT still oracled by store.py::base."""
    t = open(os.path.join(_ROOT, "server/store.py")).read()
    m = re.search(r"CREATE OR REPLACE MACRO stdsuf\(x\) AS\s.*?;", t, re.DOTALL)
    words = re.findall(r"\\b([A-Z]+)\\b'", m.group(0))          # (a) stdsuf long-form words: AVENUE, STREET, ...
    assert len(words) >= 8, f"expected the full stdsuf suffix set, derived only {len(words)} -- stdsuf extractor stale"
    mb = re.search(r"CREATE OR REPLACE MACRO base\(x\) AS\s.*?;", t, re.DOTALL)
    inner = re.search(r"\(\?:([A-Z|]+)\)", mb.group(0)) if mb else None
    abbrs = inner.group(1).split("|") if inner else []          # (b) base()'s extract set: ST|AVE|...|WALK
    assert len(abbrs) >= 15, f"expected base()'s extract suffix set, derived only {len(abbrs)} -- extract regex reshaped?"
    return [f"100 Sample {w} Springfield IL" for w in sorted(set(words) | set(abbrs))]

_PROBE = [
    "123 Main Street, Austin, TX 78701", "500 Brickell Ave, Miami, FL", "1 Hormel Pl",
    "0 PT LOTS 4", "70 W Hedding St Fl 2 San Jose", "C/O CT Corp 1209 Orange St Wilmington DE",
    "9 West 57th Street New York NY", "345 Park Avenue 16th Floor New York NY", "PO Box 42 Reno NV",
] + _derived_probe()

def _base_output(macros):
    c = duckdb.connect()
    for k in ("collapse", "stdsuf", "base"):
        if k in macros:
            c.execute(macros[k])
    return [c.execute("SELECT base(?)", [a]).fetchone()[0] for a in _PROBE]

def test_all_serve_base_agree_with_store():
    rel = lambda p: os.path.relpath(p, _ROOT).replace(os.sep, "/")
    store_out = _base_output(_macros(os.path.join(_ROOT, "server/store.py")))
    # RECURSIVE over ingest/ (review: ingest/*.py missed ingest/adapters/, the directory literally named
    # adapters, where "the next adapter shipping a divergent base()" would live) + all of server/.
    candidates = (glob.glob(os.path.join(_ROOT, "ingest/**/*.py"), recursive=True)
                  + glob.glob(os.path.join(_ROOT, "server/*.py")))
    # bare base() everywhere except _EXCLUDE, PLUS every serve_-prefixed copy regardless of _EXCLUDE
    targets = [(f, "") for f in candidates if "base" in _macros(f) and rel(f) not in _EXCLUDE]
    targets += [(f, "serve_") for f in candidates if "base" in _macros(f, "serve_")]
    assert len(targets) >= 15, f"expected many base()-defining modules, found {len(targets)} -- extractor broke"
    diverged = []
    for f, prefix in targets:
        try:
            out = _base_output(_macros(f, prefix))
        except Exception as e:
            out = f"ERROR: {e}"
        if out != store_out:
            diverged.append((rel(f) + (f" [{prefix}base]" if prefix else ""), out))
    assert not diverged, (
        "SERVE-ADDRESS DRIFT: these base() definitions no longer match server/store.py, so records written under "
        "them are SILENTLY unreachable via /address (or, for serve_ copies, the backfill scan would count drift "
        "against the wrong reference). Make base()/stdsuf/collapse byte-identical to store.py:\n  " +
        "\n  ".join(f"{f}: {o if isinstance(o, str) else 'output differs from store.py'}" for f, o in diverged))

if __name__ == "__main__":
    test_all_serve_base_agree_with_store()
    print(f"PASS: every ingest/serve base() (incl serve_ copies) matches server/store.py over {len(_PROBE)} probes")
