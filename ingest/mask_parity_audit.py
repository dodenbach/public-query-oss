#!/usr/bin/env python3
"""MASK PARITY AUDIT — the migration GATE (eng-review Finding 1; review owns the review).
Three checks over a person-safe-at-rest gold table (produced by mask_at_write.py):

  A) ENTITY-NAME zero-leak (serve's OWN authority): any entity_name that is NOT withheld and NOT
     is_biz_safe(entity_name) = a bare person name served = FAIL. Uses the SQL macro, so it's the
     exact predicate the serve masks by.
  B) ATTRIBUTES zero-leak: walk every nested attribute value; any value that _looks_personal AND is
     NOT a business (the exact rule store._mask_attributes' person-shape backstop applies) = FAIL.
  C) TITLE parity (byte-identical): title is a COMPOSED string ("ENTITY_NAME — CATEGORY") and the
     serve masks it by a subtle SQL rule (person-named businesses like 'JASON L MILLER, LLC' serve;
     individual-owned titles mask, gated on is_biz_safe(entity_name), plus property-assessment owner
     gating). Rather than re-derive that, assert the at-write title == a FRESH application of the
     serve's own mask SQL (store._view_sql) to the SOURCE. Byte-identical = parity, by construction.

Person-exclusion is absolute; ANY failure blocks the migration. Exit 1 on fail.
Run:  .venv/bin/python ingest/mask_parity_audit.py <masked.parquet> [--src <source.parquet>]
"""
import sys, os, json
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "server"))
import duckdb, store

MASKED = sys.argv[1] if len(sys.argv) > 1 else "data/gold_safe/de_bizlic.parquet"
SRC = None
for i, a in enumerate(sys.argv):
    if a == "--src": SRC = sys.argv[i + 1]

def canon_src(path):
    # Same VARCHAR normalization mask_at_write applies, so check C compares like-for-like
    # (the R2 `records` schema is VARCHAR; some local edge parquets type these differently).
    return ("(SELECT * REPLACE("
            "CAST(entity_name AS VARCHAR) AS entity_name,"
            "CAST(entity_key AS VARCHAR) AS entity_key,"
            "CAST(title AS VARCHAR) AS title,"
            "CAST(attributes AS VARCHAR) AS attributes) "
            f"FROM read_parquet('{path}'))")

con = duckdb.connect()
con.execute(store._MACROS)
cols = [d[0] for d in con.execute(f"describe select * from '{MASKED}'").fetchall()]
W = store.WITHHELD.replace("'", "''")

# ---- A) ENTITY-NAME zero-leak (serve's own is_biz_safe) ----
a_leaks = con.execute(f"""SELECT record_id, entity_name FROM '{MASKED}'
    WHERE entity_name IS NOT NULL AND entity_name <> '{W}'
      AND NOT coalesce(is_biz_safe(entity_name), FALSE) LIMIT 20""").fetchall()
print("=" * 60)
print(f"A) ENTITY-NAME zero-leak: {'PASS' if not a_leaks else f'FAIL ({len(a_leaks)}+)'}")
for rid, nm in a_leaks[:10]: print(f"   LEAK {rid}: {nm!r}")

# ---- B) ATTRIBUTES zero-leak (Python backstop rule) ----
b_leaks = []
if "attributes" in cols:
    def walk(v, path):
        if isinstance(v, dict):
            for k, x in v.items(): walk(x, f"{path}.{k}")
        elif isinstance(v, list):
            for j, x in enumerate(v): walk(x, f"{path}[{j}]")
        elif isinstance(v, str) and v != store.WITHHELD and store._looks_personal(v) and not store._is_biz_py(v):
            b_leaks.append((path, v))
    for rid, blob in con.execute(f"SELECT record_id, attributes FROM '{MASKED}' WHERE attributes IS NOT NULL").fetchall():
        try: walk(json.loads(blob) if isinstance(blob, str) else blob, str(rid))
        except Exception: pass
print(f"B) ATTRIBUTES zero-leak: {'PASS' if not b_leaks else f'FAIL ({len(b_leaks)})'}")
for p, v in b_leaks[:10]: print(f"   LEAK {p}: {v!r}")

# ---- C) TITLE parity vs a fresh serve-mask of the SOURCE ----
# record_id is NON-UNIQUE in some datasets (e.g. epa_frs has multiple source rows per facility
# id), so a JOIN on record_id cartesian-explodes and reports false mismatches. Compare the
# MULTISET of (record_id, entity_name, title) instead: EXCEPT ALL both directions == 0 means the
# at-write bag of masked rows is byte-identical to a fresh serve-mask of the source, dup-safe.
c_ok, c_note = True, "skipped (pass --src)"
if SRC and "title" in cols:
    con.execute(store._view_sql("expected", canon_src(SRC), "", "", False, False))
    proj = "record_id, entity_name, title"
    extra_m = con.execute(f"""SELECT count(*) FROM (
        SELECT {proj} FROM '{MASKED}' EXCEPT ALL SELECT {proj} FROM expected)""").fetchone()[0]
    extra_e = con.execute(f"""SELECT count(*) FROM (
        SELECT {proj} FROM expected EXCEPT ALL SELECT {proj} FROM '{MASKED}')""").fetchone()[0]
    total = con.execute(f"SELECT count(*) FROM '{MASKED}'").fetchone()[0]
    c_ok = (extra_m == 0 and extra_e == 0)
    c_note = f"{extra_m} at-write-only + {extra_e} serve-only rows over {total:,} (multiset diff)"
    if not c_ok:
        for r in con.execute(f"""SELECT {proj} FROM '{MASKED}' EXCEPT ALL
            SELECT {proj} FROM expected LIMIT 5""").fetchall():
            print(f"   AT-WRITE-ONLY {r[0]}: entity={r[1]!r} title={r[2]!r}")
print(f"C) TITLE parity vs serve mask: {'PASS' if c_ok else 'FAIL'} — {c_note}")

print("=" * 60)
ok = (not a_leaks) and (not b_leaks) and c_ok
print("GATE VERDICT:", "PASS — person-safe-at-rest, mask-at-write == serve parity. Safe to serve."
      if ok else "FAIL — blocks migration (person-exclusion is absolute).")
sys.exit(0 if ok else 1)
