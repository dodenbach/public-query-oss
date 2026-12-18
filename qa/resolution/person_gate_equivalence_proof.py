"""Person-gate equivalence proof for ONE flag state (2026-09-10).

Run with the flag state you are proving:
    PQ_CLASSIFIER_V2=0 .venv/bin/python qa/resolution/person_gate_equivalence_proof.py
    PQ_CLASSIFIER_V2=1 .venv/bin/python qa/resolution/person_gate_equivalence_proof.py

What it proves: store's composed graph_person surface for this flag state is
behaviourally identical to an INDEPENDENT composition of the same term list
(assembled here, not copied from store's DDL string) over every DISTINCT owner
name in the local battery (data/owner_entity.parquet rep_name). Same method as
the 2026-09-03 proof for v2 (PERSON_GATE_EQUIVALENCE_PROOF.json).

What it does NOT do: pin anything. It writes PERSON_GATE_EQUIVALENCE_PROOF_<STATE>.json
and prints the composed hash. A human reads the JSON (disagreements must be 0 and the
flagged share must be explainable) and only then sets EXPECTED_PERSON_RULE_HASH_<STATE>
in store.py. The runner uses the unguarded composer because an unproven surface must be
observable to be proven; nothing else may.

Battery caveat (local slice is not production): the owner-name battery is the same
local file the v2 proof used, so the two proofs are comparable to each other; neither
is a claim about the production corpus.
"""
import json, os, sys, time, pathlib
ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "server"))
import duckdb  # noqa: E402
import store  # noqa: E402

STATE = "v2" if store._CLS_V2 else "v1"
BATTERY = ROOT / "data" / "owner_entity.parquet"
OUT = ROOT / "qa" / "resolution" / f"PERSON_GATE_EQUIVALENCE_PROOF_{STATE.upper()}.json"

# The term list, written here independently of store's DDL text. v2 adds exactly one term.
TERMS = ["is_person_vehicle(upper(x))", "looks_personal(x)", "person_shape(x)",
         "has_person_marker(x)", "junk_noise(x)", "surname_seg_person(x)"]
if store._CLS_V2:
    TERMS.append("v2_person_override(x)")
WITHHELD_SQL = store.WITHHELD.replace("'", "''")

def main():
    t0 = time.time()
    ddl, composed_hash, state = store._compose_graph_person(guard=False)
    assert state == STATE
    con = duckdb.connect()
    # MEMORY IS PINNED. DuckDB's default limit is a share of host RAM, and on a
    # host shared with other work the first run of this proof was killed for
    # memory at 13 minutes in. A pinned limit spills to disk instead.
    spill = pathlib.Path(os.environ.get("PQ_PROOF_SPILL", str(ROOT / "qa" / "runs" / "_spill")))
    spill.mkdir(parents=True, exist_ok=True)
    con.execute(f"SET memory_limit='{os.environ.get('PQ_PROOF_MEM', '2GB')}'")
    con.execute("SET threads=2")
    con.execute(f"SET temp_directory='{spill}'")
    con.execute(store._MACROS)
    con.execute(ddl)
    store._v2_setup_tables(con)
    # independent composition: a second macro from the term list, never from store's string
    indep = " OR ".join(TERMS) + f" OR x='{WITHHELD_SQL}'"
    con.execute(f"CREATE OR REPLACE MACRO graph_person_independent(x) AS ({indep})")
    # positive control for the comparator: the two macros MUST be able to disagree
    con.execute("CREATE OR REPLACE MACRO graph_person_broken(x) AS (looks_personal(x))")
    ctrl = con.execute("""SELECT count(*) FROM (SELECT unnest(['CAROL JEAN WHEELER','PRIYA SINGH','ACME HOLDINGS LLC']) AS x)
                          WHERE coalesce(graph_person(x),FALSE) <> coalesce(graph_person_broken(x),FALSE)""").fetchone()[0]
    assert ctrl > 0, "comparator positive control failed: a broken twin was not detected"
    con.execute(f"CREATE TABLE battery AS SELECT DISTINCT rep_name AS x FROM read_parquet('{BATTERY}') WHERE rep_name IS NOT NULL")
    n = con.execute("SELECT count(*) FROM battery").fetchone()[0]
    con.execute("""CREATE TABLE cmp AS SELECT x, coalesce(graph_person(x),FALSE) AS a,
                   coalesce(graph_person_independent(x),FALSE) AS b FROM battery""")
    dis = con.execute("SELECT count(*) FROM cmp WHERE a <> b").fetchone()[0]
    flagged = con.execute("SELECT count(*) FROM cmp WHERE a").fetchone()[0]
    examples = [r[0] for r in con.execute("SELECT x FROM cmp WHERE a <> b LIMIT 20").fetchall()]
    rec = {
        "test": f"graph_person equivalence proof, classifier {STATE}",
        "date": time.strftime("%Y-%m-%d"),
        "classifier_state": STATE,
        "composed_hash_observed": composed_hash,
        "pinned_by_this_run": False,
        "battery": f"{BATTERY.relative_to(ROOT)} rep_name, DISTINCT, local, free",
        "names_compared": n,
        "disagreements": dis,
        "disagreeing_examples": examples,
        "flagged_person": flagged,
        "flagged_share": round(flagged / n, 4) if n else None,
        "terms_independent": TERMS,
        "comparator_positive_control_disagreements": ctrl,
        "proves": "store's composed graph_person for this flag state equals an independent composition of the same term list over every distinct owner name in the local battery. Implementation-independent equivalence for THIS state; says nothing about production, and nothing about the other state.",
        "does_not_prove": "that the underlying term macros are unchanged (the pinned behavioural cases cover that), or that v1 and v2 agree (they should differ by exactly the v2_person_override term).",
        "wall_seconds": round(time.time() - t0, 1),
    }
    OUT.write_text(json.dumps(rec, indent=2))
    print(json.dumps({k: rec[k] for k in ("classifier_state", "composed_hash_observed", "names_compared", "disagreements", "flagged_person", "flagged_share", "wall_seconds")}))
    print("wrote", OUT)
    return 0 if dis == 0 else 1

if __name__ == "__main__":
    sys.exit(main())
