"""Staleness guard for norm_name case-fold parity (two independent reviewers, 2026-08-27).

ingest/entity_resolve.py::_simple_upper bakes the COMPLETE diff between DuckDB upper() (Unicode SIMPLE 1:1 case
mapping) and Python str.upper() (FULL mapping) — 129 entries, derived against the PINNED duckdb-1.1.3 that built
the live token_df and Python 3.14. The resolver looks its Python-tokenized names up in that token_df, so any
drift in this mapping silently shifts tokenization -> IDF weights.

Two pins, and only one is dangerous:
  - DuckDB upper() is VERSION-STABLE (measured 1.1.3 == 1.5.5, 0 differences). Not the risk.
  - Python str.upper() is NOT: a Python upgrade adds newly-cased characters (Garay grew class C from ~5 under
    3.11 to 27 under 3.14) and would silently enlarge the diff. That is the "rule change wearing a dependency's
    clothes" nobody thinks to check, because upgrading Python is routine.

This test regenerates the diff against the INSTALLED duckdb (any version — upper() is stable) and asserts
_simple_upper reproduces it over all Unicode. It FAILS on a Python bump (or an unexpected duckdb upper() change),
forcing a deliberate regeneration + twin re-verification instead of a silent IDF-weight shift.

Run: python qa/resolution/test_casemap_parity.py   (needs duckdb installed; version irrelevant for upper()).
Regenerate on failure: dump duckdb upper() over all Unicode, diff vs str.upper(), rebuild _SIMPLE_UPPER/_DDB_LEAVE
in entity_resolve.py, re-run the norm_name-vs-SQL-nname twin battery, and record the new Python version pin in the
"Entity Resolution Architecture (the moat)" MOC next to the rule-hash lineage.
"""
import os, sys, importlib.util

_HERE = os.path.dirname(os.path.abspath(__file__))
_ER = os.path.join(_HERE, "..", "..", "ingest", "entity_resolve.py")


def main() -> int:
    import duckdb
    spec = importlib.util.spec_from_file_location("entity_resolve", _ER)
    er = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(er)
    c = duckdb.connect()
    div = []
    for cp in range(0x110000):
        if 0xD800 <= cp <= 0xDFFF or cp == 0:  # surrogates / NUL are not castable as duckdb params
            continue
        ch = chr(cp)
        truth = c.execute("SELECT upper(?)", [ch]).fetchone()[0]
        got = er._simple_upper(ch)
        if got != truth:
            div.append((hex(cp), ch, got, truth))
    pyv, dv = sys.version.split()[0], duckdb.__version__
    if div:
        print(f"CASEMAP PARITY BROKEN: {len(div)} divergences vs installed duckdb {dv} / Python {pyv}")
        for h, ch, got, truth in div[:25]:
            print(f"  {h} {ch!r}  _simple_upper={got!r}  duckdb.upper()={truth!r}")
        print("\nThe case-fold map in ingest/entity_resolve.py is STALE (a Python upgrade likely grew the cased set).")
        print("Regenerate + re-verify the twin + record the new Python pin in the moat MOC before trusting IDF scores.")
        return 1
    print(f"CASEMAP PARITY OK: _simple_upper == duckdb {dv} upper() over all Unicode (Python {pyv}).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
