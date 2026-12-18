"""Classifier v2 regression gate. Run WITH PQ_CLASSIFIER_V2=1.
Checks: (1) the 68-case adjudicated gate; (2) keep->withheld-only invariant
(anything v1 withholds, v2 must also withhold); (3) residual + no-regression vectors.
"""
import json, os, sys
sys.path.insert(0, "server")
import store

CASES = json.load(open("qa/person_detector_testset_v1.json"))["cases"]


def cls(name):  # -> 'business' | 'person'
    return "business" if store._is_biz_py(name) else "person"


def v1cls(name):
    return "business" if store._is_biz_py_v1(name) else "person"


# builder-2 amendment regression-lock. The 6 named probes are ALREADY v1-withheld
# (their given names are in the existing _PERSON_PARTY list), so they are "don't move
# vs v1" cases, not v2 regressions. The amendment's REAL effect is tested on census
# given names BEYOND _PERSON_PARTY + an org-noun that is NOT a common surname: those
# must stay BUSINESS (surname gate blocks 1b). And org-noun that IS a common surname
# (CHURCH) must fire (person).
_EXTRA_DONTMOVE = ["JENNIFER SALON", "JAMES MUSEUM", "DIANA BOUTIQUE", "KELLY CLEANERS",
                   "VICTORIA BAKERY", "MADISON GRILL",
                   # residual #5 (compound multi-person, '&'/'/') reverts to v1
                   "MYRON N & IRENE S WONG TR", "MOHAMMAD REZA ADELI/SHAHLA S ADELI"]
_AMEND_BIZ = ["WINNIE SALON", "TERRILYN GRILL", "LUCIE SALON", "VIRGIL GRILL",
              # builder-2 final-pass over-mask locks (affirmative-person-shape + CENTER gate)
              "SALONCENTRIC", "MINESTONE", "R&M WATERPROOFING AND COATINGS PLUS",
              "HYF ( HAITI'S YOUTH FOUNDATION )", "4801 CIMARRON STATUTORY TR", "TAMAR CENTER",
              "CELL-CRETE FIREPROOFING OF NEVADA", "JASMINE'S HOUSE SENIOR LIVING"]  # stop-word/possessive
_AMEND_PERSON = ["WINNIE CHURCH", "VIRGIL COUNCIL"]  # census-given + org-noun-AND-surname -> person
# Documented limitation (builder-2 ruling): both-surname, no given name -> serve accepts
# biz, detector flags ambiguous. Not a gate failure.
_KNOWN_LIMITATION = {"TEMPLE HUMBLE"}


def main():
    assert store._CLS_V2, "run with PQ_CLASSIFIER_V2=1"
    dontmove = [n for n in _EXTRA_DONTMOVE if cls(n) != v1cls(n)]
    amend_fail = ([n for n in _AMEND_BIZ if cls(n) != "business"]
                  + [n for n in _AMEND_PERSON if cls(n) != "person"])
    # Gate rule (review): PERSON cases must now withhold; BUSINESS/AMBIGUOUS cases
    # must NOT MOVE vs v1 (the mask may legitimately differ from the detector on those,
    # e.g. v1 already withholds ACME REAL ESTATE / SMITH FAMILY TRUST — 'must not move').
    person_fail, moved, inv_viol = [], [], []
    for c in CASES:
        name, exp = c["name"], c["expected"]
        v1, v2 = v1cls(name), cls(name)
        if exp == "person":
            if v2 != "person" and name not in _KNOWN_LIMITATION:
                person_fail.append((name, v1, v2, c.get("note", "")))
        else:  # business / ambiguous -> must not move vs v1
            if v2 != v1:
                moved.append((name, v1, v2, exp, c.get("note", "")))
        if v1 == "person" and v2 == "business":  # v2 un-withheld (forbidden)
            inv_viol.append(name)
    print(f"PERSON cases: {sum(1 for c in CASES if c['expected']=='person')-len(person_fail)}"
          f"/{sum(1 for c in CASES if c['expected']=='person')} now withhold")
    if person_fail:
        print("  STILL LEAKING (person got business):")
        for n, a, b, note in person_fail:
            print(f"    {n!r:44} v1={a} v2={b} | {note}")
    print(f"BUSINESS/AMBIGUOUS moved vs v1 (regressions): {len(moved)}")
    for n, a, b, e, note in moved:
        print(f"    {n!r:44} v1={a} -> v2={b} (exp {e}) | {note}")
    print(f"AMENDMENT lock (org-noun surname gate): {'PASS' if not amend_fail else 'FAIL '+str(amend_fail)}")
    print(f"6 named probes don't-move-vs-v1: {'PASS' if not dontmove else 'MOVED '+str(dontmove)}")
    print(f"KEEP->WITHHELD INVARIANT (v2 never un-withholds) violations: {len(inv_viol)}")
    print(f"known-limitation (excluded from person-fail): {sorted(_KNOWN_LIMITATION)}")
    return len(person_fail) + len(amend_fail) + len(dontmove), len(moved), len(inv_viol)


if __name__ == "__main__":
    f, m, v = main()
    sys.exit(1 if (f or m or v) else 0)
