"""Pin the person-safety sentinel.

WHY THIS EXISTS. The served table stores a literal sentinel string in place of a
withheld individual's name, and several SQL expressions in store.py compare against
it by BYTE EQUALITY, e.g.:

    CASE WHEN r.entity_name = '<sentinel>' THEN NULL ELSE m.canonical_entity_id END

Within a single build the write path and the compare path share the same constant,
so they always agree. The fragility is across versions: rows written under one
sentinel and read by a build with a different one stop matching, and those CASE
expressions then populate canonical_entity_id / entity_confidence / entity_link for
a record whose name IS withheld. That is a re-identification path, and it fails
SILENTLY because nothing raises.

The sentinel also contains a non-ASCII em dash (U+2014), which is exactly the kind
of character that gets normalized by a well-meaning editor, linter or copy-paste.

This test does not change behavior. It makes an unannounced change to the sentinel
fail loudly instead of quietly widening what is disclosed.

Run: python3 qa/test_withheld_sentinel.py
"""
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "server"))
import store

EXPECTED = "[INDIVIDUAL — NAME WITHHELD]"

def main():
    failures = []

    if store.WITHHELD != EXPECTED:
        failures.append(
            f"sentinel changed: {store.WITHHELD!r} != {EXPECTED!r}. Any row written "
            f"under the previous value will no longer match the equality comparisons "
            f"in store.py, which un-suppresses entity linkage for withheld records. "
            f"Migrate existing rows before changing this."
        )

    if "—" not in store.WITHHELD:
        failures.append(
            "the em dash (U+2014) is gone from the sentinel. It was probably "
            "normalized to a hyphen by an editor or formatter; that silently breaks "
            "byte-equality against already-written rows."
        )

    # The masking function must return exactly the sentinel for a person.
    name, kind = store._mask_owner("JAMES SMITH") if hasattr(store, "_mask_owner") else (None, None)
    if name is not None:
        if kind != "individual" or name != EXPECTED:
            failures.append(f"_mask_owner returned {(name, kind)!r} for a person-shaped name")

    for f in failures:
        print("FAIL:", f)
    if failures:
        return 1
    print("withheld sentinel: PINNED and intact")
    print(f"  value: {store.WITHHELD!r}")
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
