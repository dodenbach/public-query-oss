"""SQL-twin parity gate. Run WITH PQ_CLASSIFIER_V2=1.
Asserts the DuckDB is_biz_safe() SQL macro gives IDENTICAL verdicts to the Python
_is_biz_py() over the full 68-case gate + the WINNIE amendment vectors. A drifted
SQL twin is the exact divergence class the parity program exists to kill.
"""
import json, sys, duckdb
sys.path.insert(0, "server")
import store

CASES = [c["name"] for c in json.load(open("qa/person_detector_testset_v1.json"))["cases"]]
EXTRA = ["WINNIE SALON", "TERRILYN GRILL", "LUCIE SALON", "VIRGIL GRILL",
         "WINNIE CHURCH", "VIRGIL COUNCIL", "JENNIFER SALON", "MADISON GRILL",
         "SALONCENTRIC", "MINESTONE", "R&M WATERPROOFING AND COATINGS PLUS",
         "HYF ( HAITI'S YOUTH FOUNDATION )", "4801 CIMARRON STATUTORY TR", "TAMAR CENTER",
         "MYRON N & IRENE S WONG TR", "MOHAMMAD REZA ADELI/SHAHLA S ADELI",
         "CELL-CRETE FIREPROOFING OF NEVADA", "JASMINE'S HOUSE SENIOR LIVING"]


def main():
    assert store._CLS_V2, "run with PQ_CLASSIFIER_V2=1"
    con = duckdb.connect()
    con.execute(store._MACROS)
    store._v2_setup_tables(con)
    diverge = []
    for name in CASES + EXTRA:
        sql_biz = bool(con.execute("SELECT is_biz_safe(?)", [name]).fetchone()[0])
        py_biz = store._is_biz_py(name)
        if sql_biz != py_biz:
            diverge.append((name, f"py={'biz' if py_biz else 'person'}", f"sql={'biz' if sql_biz else 'person'}"))
    n = len(CASES) + len(EXTRA)
    print(f"PYTHON<->SQL PARITY: {n-len(diverge)}/{n} identical")
    for name, p, s in diverge:
        print(f"  DIVERGE {name!r:44} {p} {s}")
    return len(diverge)


if __name__ == "__main__":
    sys.exit(1 if main() else 0)
