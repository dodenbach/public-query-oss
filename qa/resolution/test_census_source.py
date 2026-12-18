"""Census-source pin for the resolver's IDF (two independent reviewers, 2026-08-27).

make_token_idf routes census surnames/given names to their PUBLIC frequency (the hybrid-DF other half), so the
resolver never treats an absent-by-construction surname (SMITH) as maximally distinctive. That routing is only
sound if the census list the resolver reads is the SAME list that built the live token_df. Two hazards:

  1. WRONG SOURCE. store.py's _SURNAMES_COMMON/_GIVEN_CLEAN carry the SAME values today but exist to drive a
     person-name MASKING heuristic — a live tuning surface (relaxed/reverted over BARNES & NOBLE, GRACE LUTHERAN
     CHURCH, with an accepted residual FP). Coupling the resolver's IDF to it means a masking re-tune silently
     re-routes IDF weights and the disjointness assert starts checking a different set than built the table. So
     make_token_idf + accept_token_df read server/census_*.json DIRECTLY. This test proves they still match the
     canonical construction (all surname keys; given filtered on collision is None AND freq_pct >= 0.001) and,
     as an early warning only, that store.py has not drifted from those files.
  2. FILE DRIFT. If the census json files change, the union size moves, and every census-routed IDF weight moves
     with it — a data-file change is a rule change wearing a dependency's clothes (same lesson as the Python
     pin in test_casemap_parity). This test pins the union at 11,805 = census_tokens_excluded in the promoted
     token_df's metadata, so a file change TRIPS here instead of silently shifting weights.

Run: python qa/resolution/test_census_source.py
"""
import os, sys, json, importlib.util

_HERE = os.path.dirname(os.path.abspath(__file__))
_ROOT = os.path.join(_HERE, "..", "..")
_SURN = os.path.join(_ROOT, "server", "census_surnames_common_v1.json")
_GIVEN = os.path.join(_ROOT, "server", "census_given_names_v1.json")

# The pin: union of the two census lists, = census_tokens_excluded in the promoted token_df metadata.
CENSUS_TOKENS_EXPECTED = 11805


def _canonical_census():
    """The construction ingest.modal_resolution_lake._census_tokens() uses — the table's own source."""
    surn = {k.upper() for k in json.load(open(_SURN))["surnames"].keys()}
    givn = {n["name"].upper() for n in json.load(open(_GIVEN))["names"]
            if n.get("collision") is None and (n.get("freq_pct") or 0) >= 0.001}
    return surn | givn


def main() -> int:
    canon = _canonical_census()
    fails = []

    if len(canon) != CENSUS_TOKENS_EXPECTED:
        fails.append(f"census union size {len(canon)} != pinned {CENSUS_TOKENS_EXPECTED} "
                     "(= census_tokens_excluded in the live token_df metadata) — the census files CHANGED; every "
                     "census-routed IDF weight moved. Rebuild token_df against the new list or revert the files.")

    # the resolver's own loader must reproduce the canonical construction exactly
    spec = importlib.util.spec_from_file_location("entity_resolve", os.path.join(_ROOT, "ingest", "entity_resolve.py"))
    er = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(er)
    loaded = set(er._load_census_freq(_SURN, _GIVEN).keys())
    if loaded != canon:
        only_er = sorted(loaded - canon)[:5]
        only_canon = sorted(canon - loaded)[:5]
        fails.append(f"_load_census_freq membership != canonical: only-loader {only_er}, only-canonical {only_canon}")

    # early warning ONLY (not a coupling we depend on): store.py's masking frozensets vs the census files
    try:
        s = importlib.util.spec_from_file_location("store", os.path.join(_ROOT, "server", "store.py"))
        sm = importlib.util.module_from_spec(s)
        s.loader.exec_module(sm)
        store_union = set(getattr(sm, "_SURNAMES_COMMON", frozenset())) | set(getattr(sm, "_GIVEN_CLEAN", frozenset()))
        if store_union and store_union != canon:
            print(f"  [WARN] store.py masking frozensets have DRIFTED from the census files "
                  f"({len(store_union)} vs {len(canon)}) — not a failure (resolver reads the files directly), "
                  "but the masking heuristic and the table's census list are no longer the same set.")
        elif store_union:
            print("  [ok] store.py masking frozensets still coincide with the census files (not depended on).")
    except Exception as e:
        print(f"  [note] could not load store.py for the early-warning check: {repr(e)[:70]}")

    if fails:
        print("CENSUS-SOURCE PIN BROKEN:")
        for f in fails:
            print("  - " + f)
        return 1
    print(f"CENSUS-SOURCE OK: union = {len(canon)} = pinned {CENSUS_TOKENS_EXPECTED}; "
          "_load_census_freq reproduces the canonical construction exactly.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
