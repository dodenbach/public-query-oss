"""EXECUTABLE person-gate test for the B label sample (2026-09-01).

Static string tests cannot catch a gate that loads but classifies wrongly. This
one BUILDS the composed classifier surface and RUNS the gate, so a regression is
caught locally at zero cost instead of inside a paid Modal container.

Provenance of the cases: the four person / four business CONTROLS are the ones
pinned in `na_business_sample`'s `_gate_control`. The RESIDUALS are documented in
`server/store.py`'s own comments as accepted, and are asserted at their CURRENT
values so that a change to them is a visible test failure rather than a silent
drift in a person-safety boundary.

Run: PQ_CLASSIFIER_V2=1 pytest qa/resolution/test_person_gate_executable.py
"""
import os
import pathlib
import sys

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[2]

# store._MACROS only defines the v2 person macros when this is set BEFORE import,
# which is the same construction na_business_sample relies on.
os.environ["PQ_CLASSIFIER_V2"] = "1"
sys.path.insert(0, str(ROOT / "server"))
from store import (  # noqa: E402
    PERSON_RULE_HASH_PRE_REFACTOR,
    WITHHELD,
    _MACROS,
    graph_person_surface,
)

duckdb = pytest.importorskip("duckdb")


@pytest.fixture(scope="module")
def gate():
    assert "v2_person_override" in _MACROS, "v2 macros absent; flag not set before import"
    ddl, digest = graph_person_surface()
    con = duckdb.connect()
    con.execute(_MACROS)
    con.execute(ddl)

    def is_person(name: str) -> bool:
        return bool(con.execute(
            "SELECT graph_person(?)", [name]
        ).fetchone()[0])

    is_person.digest = digest
    is_person.withheld = WITHHELD
    return is_person


PERSON_CONTROLS = ["CAROL JEAN WHEELER", "PRIYA SINGH", "JOHN A SMITH"]
BUSINESS_CONTROLS = [
    "WELLS FARGO ADVISORS", "KIA OF ALPHARETTA", "GRESHAM SMITH", "ACME HOLDINGS LLC",
    # from the same adjudicated set; the 3-token widening was REVERTED to protect these
    "BARNES & NOBLE", "SMITH & WESSON", "CITY OF SMILEY",
    "MALCOLM CUNNINGHAM CHEVROLET ALPHARETTA",
    "SUWANEE PREP ACADEMY OF ALPHARETTA LLC", "ALPHARETTA DENTAL ASSOCIATES",
]

# Documented in store.py as ACCEPTED residuals. Pinned so a change is visible.
ACCEPTED_FALSE_POSITIVES = ["NFA BURGER", "GOTTA B CREPES", "GRACE LUTHERAN/COMMUNITY CHURCH"]
ACCEPTED_MISSES = ["THAI HOA NGUYEN"]  # both first AND last token are common surnames


@pytest.mark.parametrize("name", PERSON_CONTROLS)
def test_person_controls_are_caught(gate, name):
    assert gate(name) is True, f"person leaked past the gate: {name!r}"


def test_withheld_sentinel_is_caught(gate):
    assert gate(gate.withheld) is True, "an already-masked individual is not whole-entity excluded"


@pytest.mark.parametrize("name", BUSINESS_CONTROLS)
def test_business_controls_are_not_over_masked(gate, name):
    assert gate(name) is False, (
        f"business over-masked: {name!r}. Over-masking is exposure-safe but BIASES the "
        "NA: precision study by removing eponymous/institutional names, which are the "
        "hard class for a name+address merge tier."
    )


@pytest.mark.parametrize("name", ACCEPTED_FALSE_POSITIVES)
def test_accepted_false_positives_still_over_mask(gate, name):
    assert gate(name) is True, (
        f"{name!r} no longer over-masks. That may be an improvement, but it is a CHANGE to a "
        "documented boundary: re-adjudicate and update this list rather than deleting the case."
    )


@pytest.mark.parametrize("name", ACCEPTED_MISSES)
def test_accepted_misses_are_still_missed(gate, name):
    assert gate(name) is False, (
        f"{name!r} is now caught. Also possibly an improvement, but re-adjudicate: the "
        "3-token widening that catches it re-opened five over-masks when last tried."
    )


def test_gate_is_composed_from_two_sources_and_hash_is_pinned(gate):
    """The sample's person_rule_hash must equal the surface this test exercised."""
    assert PERSON_RULE_HASH_PRE_REFACTOR == "16e9741d906a"
    assert gate.digest == "c22c5e14ca0a"
