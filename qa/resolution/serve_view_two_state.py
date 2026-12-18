"""Two-state serve-view control (2026-09-10, the external reviewer release sequence).

Builds the ONE served records view (store._view_sql) over a local fixture table
and reports, for the flag state this process was started with, what the view
shows for names that must be withheld and names that must show. Run once per
flag from the pytest wrapper (test_serve_view_two_state.py) or by hand:

    PQ_CLASSIFIER_V2=0 python qa/resolution/serve_view_two_state.py
    PQ_CLASSIFIER_V2=1 python qa/resolution/serve_view_two_state.py

Why it exists: the (c) review found fifteen real people whose composed license
titles showed while the graph gate missed them under both flags. They are NOT
gate controls (graph_person is FALSE for them by design); they are SERVE
controls: title AND entity_name must be WITHHELD in the records view under v1
and under v2. Zero cost, no data beyond the fixture, no network.
"""
import json, os, pathlib, sys
ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "server"))
import duckdb  # noqa: E402
import store  # noqa: E402

PEOPLE = ["AMI NIANG", "KANCHANA LAOCHAROEN", "SIVASHANKARI SHANMUGAM", "KIRAN KUMAR ARTHAM",
          "SHARAREH HASHEMI", "SIAMAK ROUSHANDEL", "SEMA ALNAKEEB", "RASHA FRANSIC",
          "SALVINIJA NORKEVICIENE", "HE HUARUI", "FARIDA ANWAR", "EDWARD PAUL HIGHTOWER",
          "KATIE COFFIELD", "NOAH ANTHONY JOHNSON", "MALLORIE FLANTZER",
          # the pinned gate controls, which must ALSO be withheld at serve
          "CAROL JEAN WHEELER", "PRIYA SINGH"]
# businesses that carry affirmative vocabulary: must SHOW in both states
SHOW = ["ACME HOLDINGS LLC", "SUWANEE PREP ACADEMY OF ALPHARETTA LLC", "ALPHARETTA DENTAL ASSOCIATES"]
# businesses is_biz_safe cannot affirm: WITHHELD in both states, consistently in title and
# entity_name (the accepted over-mask; the (c) revert restored this consistency)
OVERMASK = ["WELLS FARGO ADVISORS", "KIA OF ALPHARETTA", "GRESHAM SMITH"]
DATASET = "arc:alpharetta_georgia_business_licenses_all"


def main():
    con = duckdb.connect()
    con.execute(store._MACROS)
    ddl, gate_hash = store.graph_person_surface()
    con.execute(ddl)
    store._v2_setup_tables(con)
    con.execute("""CREATE TABLE records (record_id VARCHAR, dataset VARCHAR, source_dataset VARCHAR,
        dataset_type VARCHAR, entity_name VARCHAR, entity_key VARCHAR, title VARCHAR,
        parcel VARCHAR, address_base VARCHAR, address VARCHAR)""")
    rows = []
    for i, n in enumerate(PEOPLE + SHOW + OVERMASK):
        rows.append((f"r{i}", DATASET, DATASET, "business_license", n, n.lower(),
                     f"BUSINESS LICENSE — {n}", None, None, None))
    con.executemany("INSERT INTO records VALUES (?,?,?,?,?,?,?,?,?,?)", rows)
    sql = store._view_sql("served", "records", "", "", False, False)
    con.execute(sql)
    # POSITIVE CONTROL: the assertion below must be able to fail. Re-narrow the license
    # clause to the 2026-08-25 exact-sentinel form IN THE GENERATED SQL ONLY (store is
    # untouched) and prove that variant leaks the people through the title. If the clause
    # text is not found the control refuses loudly rather than passing vacuously.
    broad = "AND NOT coalesce(is_biz_safe(entity_name), FALSE)), FALSE)"
    narrow = f"AND entity_name = '{store.WITHHELD}'), FALSE)"
    lic_idx = sql.find("dataset_type IN ('business_license','license')")
    assert lic_idx > 0 and sql.find(broad, lic_idx) > 0, "license clause text not found; control cannot run"
    j = sql.find(broad, lic_idx)
    narrowed_sql = (sql[:j] + narrow + sql[j + len(broad):]).replace("VIEW served ", "VIEW served_narrowed ", 1)
    con.execute(narrowed_sql)
    out = {r[0]: {"entity_name": r[1], "title": r[2]} for r in
           con.execute("SELECT r.record_id, v.entity_name, v.title FROM records r "
                       "JOIN served v USING (record_id)").fetchall()}
    W = store.WITHHELD
    by_name = {rows[int(k[1:])][4]: v for k, v in out.items()}
    report = {"classifier": store.person_gate_state()["classifier"], "gate_hash": gate_hash,
              "withheld": W, "people": {n: by_name.get(n) for n in PEOPLE},
              "show": {n: by_name.get(n) for n in SHOW}, "overmask": {n: by_name.get(n) for n in OVERMASK}}
    leaks = [n for n in PEOPLE if not by_name.get(n) or by_name[n]["entity_name"] != W or by_name[n]["title"] != W]
    hidden_biz = [n for n in SHOW if not by_name.get(n) or by_name[n]["entity_name"] == W or by_name[n]["title"] == W]
    inconsistent = [n for n in OVERMASK if not by_name.get(n) or (by_name[n]["entity_name"] == W) != (by_name[n]["title"] == W)]
    W2 = store.WITHHELD
    ctrl = {r[0]: r[1] for r in con.execute("SELECT r.entity_name, v.title FROM records r "
                                            "JOIN served_narrowed v USING (record_id)").fetchall()}
    control_leaks = [n for n in PEOPLE if ctrl.get(n) is not None and ctrl[n] != W2]
    report.update({"leaks": leaks, "hidden_business": hidden_biz, "title_entity_inconsistent": inconsistent,
                   "control_narrowed_leaks": control_leaks,
                   "ok": not (leaks or hidden_biz or inconsistent) and len(control_leaks) > 0})
    print(json.dumps(report))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
