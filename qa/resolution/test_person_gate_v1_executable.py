"""EXECUTABLE person-gate test for the FLAG-OFF (v1) surface (2026-09-10).

The v2 twin (test_person_gate_executable.py) sets PQ_CLASSIFIER_V2=1 before import.
This one sets it to 0, so store composes the v1 DDL (no v2_person_override term)
and checks it against EXPECTED_PERSON_RULE_HASH_V1. Until that constant is pinned
(after review's independent review of PERSON_GATE_EQUIVALENCE_PROOF_V1.json)
the surface REFUSES by design, and this module SKIPS with that reason rather than
asserting anything about an unproven gate.

Run: PQ_CLASSIFIER_V2=0 pytest qa/resolution/test_person_gate_v1_executable.py
"""
import os
import pathlib
import sys

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[2]
os.environ["PQ_CLASSIFIER_V2"] = "0"
sys.path.insert(0, str(ROOT / "server"))
import store  # noqa: E402

duckdb = pytest.importorskip("duckdb")

pytestmark = pytest.mark.skipif(
    store.EXPECTED_PERSON_RULE_HASH_V1 is None,
    reason="v1 person gate has no pinned proof yet (EXPECTED_PERSON_RULE_HASH_V1 is None); "
           "pin after the independent review of PERSON_GATE_EQUIVALENCE_PROOF_V1.json")


@pytest.fixture(scope="module")
def gate():
    assert not store._CLS_V2 and "v2_person_override" not in store._MACROS
    ddl, digest = store.graph_person_surface()
    assert "v2_person_override" not in ddl, "v1 DDL must not name the v2 macro"
    con = duckdb.connect()
    con.execute(store._MACROS)
    con.execute(ddl)

    def is_person(name: str) -> bool:
        return bool(con.execute("SELECT graph_person(?)", [name]).fetchone()[0])
    is_person.digest = digest
    return is_person


PERSON_CONTROLS = ["CAROL JEAN WHEELER", "PRIYA SINGH", "JOHN A SMITH"]
BUSINESS_CONTROLS = ["WELLS FARGO ADVISORS", "KIA OF ALPHARETTA", "GRESHAM SMITH", "ACME HOLDINGS LLC",
                     "BARNES & NOBLE", "SMITH & WESSON", "CITY OF SMILEY",
                     "MALCOLM CUNNINGHAM CHEVROLET ALPHARETTA",
                     "SUWANEE PREP ACADEMY OF ALPHARETTA LLC", "ALPHARETTA DENTAL ASSOCIATES"]


@pytest.mark.parametrize("name", PERSON_CONTROLS)
def test_person_controls_are_caught_by_v1(gate, name):
    assert gate(name) is True, f"person leaked past the v1 gate: {name!r}"


def test_withheld_sentinel_is_caught_by_v1(gate):
    assert gate(store.WITHHELD) is True


@pytest.mark.parametrize("name", BUSINESS_CONTROLS)
def test_business_controls_pass_v1(gate, name):
    assert gate(name) is False, f"business over-masked by the v1 gate: {name!r}"


def test_v1_hash_is_the_pinned_one(gate):
    assert gate.digest == store.EXPECTED_PERSON_RULE_HASH_V1
    assert store.EXPECTED_PERSON_RULE_HASH_V2 == "c22c5e14ca0a"


def test_person_gate_state_names_v1(gate):
    st = store.person_gate_state()
    assert st["classifier"] == "v1" and st["person_rule_hash"] == gate.digest
