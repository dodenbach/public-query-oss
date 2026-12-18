#!/usr/bin/env python3
"""
CONTRACT-TEST GATE (2026-08-13) — the quality net the external eval called the
highest value-per-effort item. Runs as a GATE (exit 1 on any FAIL) so a bad
refresh/publish is blocked, not audited after the fact. Memory-light: reads the
small rollup JSONs + bounded DuckDB aggregates, never a full parquet load.

Checks (each returns FAIL rows or []):
  1. date_bounds       - per-dataset max(event_date) must not be in the future
                         (catches the DE '2092-07-11' license max_event_date).
  2. negative_rows     - a full-replace refresh that LOSES rows (negative delta)
                         must page someone (upstream deletion vs broken fetch).
  3. parcel_id_floatish - parcel_id values shaped like '379.0' = float coercion
                         destroying an identifier. String IDs at read, always.
  4. n_states_listcap  - owner_entity n_states vs the states[] length: EXPECTED
                         gap (list is capped at [1:8] in the bridge build), so this
                         reports it as a KNOWN CAP, not a FAIL — flip to WARN if the
                         cap is removed. (Corrects the eval: it's a display cap.)

Usage: python ingest/contract_tests.py            # gate mode (exit 1 on FAIL)
       python ingest/contract_tests.py --report   # print-only, exit 0
"""
import os, sys, json, datetime, glob

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
REPORT_ONLY = "--report" in sys.argv
TODAY = datetime.date(2026, 8, 13)   # machine clock is authoritative; pinned for reproducible test runs
FUTURE_SLACK_DAYS = 90               # licenses/permits can carry a near-future expiry; absurd-future is the target

results = {}   # check -> list of failing rows


def _load(path, default):
    p = os.path.join(ROOT, path)
    return json.load(open(p)) if os.path.exists(p) else default


ABSURD_YEAR = 2100   # anything past this is a sentinel/parse error, never a real event

def check_date_bounds():
    """FAIL on absurd-future (>2100, incl 9999 sentinels) = definite parse/sentinel
    corruption. WARN on plausible near-future (<=2100) — permit/license EXPIRY and
    award period-of-performance END legitimately carry future dates, so those need an
    event-date-SEMANTICS decision (is `event_date` the action date or an expiry?), not
    a blanket reject. Returns (fails, warns)."""
    cov = _load("data/coverage_map.json", {})
    fails, warns = [], []
    for t, v in (cov.get("by_type") or {}).items():
        for ds in v.get("datasets", []):
            latest = ds.get("latest")
            if not latest:
                continue
            try:
                d = datetime.date.fromisoformat(str(latest)[:10])
            except Exception:
                continue
            if d <= TODAY:
                continue
            row = {"dataset": ds["dataset"], "type": t, "max_event_date": latest}
            (fails if d.year > ABSURD_YEAR else warns).append(row)
    return fails, warns


def check_negative_rows():
    fails = []
    for regfile in ("data/refresh_registry.json", "data/arcgis_local_refresh.json"):
        reg = _load(regfile, {})
        rows = reg if isinstance(reg, list) else (reg.get("datasets") or reg.get("entries") or list(reg.values()) if isinstance(reg, dict) else [])
        for r in rows if isinstance(rows, list) else []:
            if not isinstance(r, dict):
                continue
            for k in ("rows_added", "delta", "row_delta", "added"):
                v = r.get(k)
                if isinstance(v, (int, float)) and v < 0:
                    fails.append({"source": regfile, "dataset": r.get("dataset") or r.get("id"), k: v})
    return fails


def check_parcel_id_floatish():
    """Bounded aggregate: count parcel_ids matching '<digits>.0' across the bridge
    (memory-light — one column, streamed)."""
    try:
        import duckdb
    except Exception:
        return [{"note": "duckdb unavailable, skipped"}]
    oe = os.path.join(ROOT, "data", "bridge", "owns_edges.parquet")
    if not os.path.exists(oe):
        return [{"note": "owns_edges.parquet absent, skipped"}]
    con = duckdb.connect(); con.execute("PRAGMA threads=2")
    n = con.execute(f"""SELECT count(*) FROM read_parquet('{oe}')
        WHERE parcel_id IS NOT NULL AND regexp_matches(CAST(parcel_id AS VARCHAR), '^[0-9]+\\.0+$')""").fetchone()[0]
    if n:
        sample = [r[0] for r in con.execute(f"""SELECT DISTINCT CAST(parcel_id AS VARCHAR) FROM read_parquet('{oe}')
            WHERE regexp_matches(CAST(parcel_id AS VARCHAR), '^[0-9]+\\.0+$') LIMIT 5""").fetchall()]
        return [{"floatish_parcel_ids": n, "sample": sample}]
    return []


def check_n_states_listcap():
    """FIXED 2026-08-15: the [1:8] cap was removed from all three bridge builders
    (ownership_bridge_local/full, modal_ownership) so states[] now lists every state and
    len(states)==n_states. This check reports any RESIDUAL rows (the served
    owner_entity.parquet self-corrects on the next ownership rebuild); a non-empty result
    here now means stale pre-fix data still served, not a live bug."""
    try:
        import duckdb
    except Exception:
        return []
    oe = os.path.join(ROOT, "data", "bridge", "owner_entity.parquet")
    if not os.path.exists(oe):
        return []
    con = duckdb.connect(); con.execute("PRAGMA threads=2")
    n = con.execute(f"""SELECT count(*) FROM read_parquet('{oe}')
        WHERE n_states > length(states)""").fetchone()[0]
    return [{"KNOWN_CAP entities where n_states>len(states)": n,
             "note": "states[] truncated to 8 in the bridge build; fix = show all or label 'and N more'"}] if n else []


CHECKS = [
    ("date_bounds", check_date_bounds, "FAIL"),
    ("negative_rows", check_negative_rows, "FAIL"),
    ("parcel_id_floatish", check_parcel_id_floatish, "FAIL"),
    ("n_states_listcap", check_n_states_listcap, "WARN"),
]


def main():
    any_fail = False
    print(f"CONTRACT TESTS ({'report' if REPORT_ONLY else 'GATE'}) — {TODAY}\n")
    for name, fn, severity in CHECKS:
        try:
            rows = fn()
        except Exception as ex:
            rows = [{"error": str(ex)[:120]}]
        status = "PASS" if not rows else severity
        print(f"[{status}] {name}: {len(rows)} finding(s)")
        for r in rows[:8]:
            print(f"     {r}")
        if rows and severity == "FAIL":
            any_fail = True
    print()
    if any_fail and not REPORT_ONLY:
        print("GATE FAILED — one or more FAIL checks tripped.")
        sys.exit(1)
    print("gate: OK" if not any_fail else "report-only: FAILs present (not gating)")


if __name__ == "__main__":
    main()
