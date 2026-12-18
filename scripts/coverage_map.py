#!/usr/bin/env python3
"""
HONEST COVERAGE MAP — the source of truth for every public coverage claim.

Reads the LIVE served surface (/datasets, i.e. after the license gate and
suppression, so it reflects what a customer can actually query — not the raw
store) and emits data/coverage_map.json plus a human summary.

The distinction that matters for marketing:
  NATIONWIDE-FEDERAL  a US-federal source covering all 50 states by construction
  STATEWIDE           a whole state (e.g. a Secretary of State registry)
  LOCAL               one city/county only
Anything that is not nationwide-federal is POCKETED: we have those specific
jurisdictions, not the country. Claims must say so.
"""
import json
import os
import re
import sys
from collections import defaultdict

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)

# canonical geography L1 resolver (ingest/jurisdiction_geo.py); degrade gracefully if absent
sys.path.insert(0, os.path.join(ROOT, "ingest"))
try:
    from jurisdiction_geo import resolve as _jg
    def _jgeo_resolve(j):
        return _jg(j)
except Exception:
    def _jgeo_resolve(j):
        return {"state_abbr": None, "state_fips": None, "scope": None}

STATE_NAMES = {
    "ALABAMA": "AL", "ALASKA": "AK", "ARIZONA": "AZ", "ARKANSAS": "AR", "CALIFORNIA": "CA",
    "COLORADO": "CO", "CONNECTICUT": "CT", "DELAWARE": "DE", "FLORIDA": "FL", "GEORGIA": "GA",
    "HAWAII": "HI", "IDAHO": "ID", "ILLINOIS": "IL", "INDIANA": "IN", "IOWA": "IA",
    "KANSAS": "KS", "KENTUCKY": "KY", "LOUISIANA": "LA", "MAINE": "ME", "MARYLAND": "MD",
    "MASSACHUSETTS": "MA", "MICHIGAN": "MI", "MINNESOTA": "MN", "MISSISSIPPI": "MS",
    "MISSOURI": "MO", "MONTANA": "MT", "NEBRASKA": "NE", "NEVADA": "NV",
    "NEW HAMPSHIRE": "NH", "NEW JERSEY": "NJ", "NEW MEXICO": "NM", "NEW YORK": "NY",
    "NORTH CAROLINA": "NC", "NORTH DAKOTA": "ND", "OHIO": "OH", "OKLAHOMA": "OK",
    "OREGON": "OR", "PENNSYLVANIA": "PA", "RHODE ISLAND": "RI", "SOUTH CAROLINA": "SC",
    "SOUTH DAKOTA": "SD", "TENNESSEE": "TN", "TEXAS": "TX", "UTAH": "UT", "VERMONT": "VT",
    "VIRGINIA": "VA", "WASHINGTON": "WA", "WEST VIRGINIA": "WV", "WISCONSIN": "WI",
    "WYOMING": "WY", "DISTRICT OF COLUMBIA": "DC",
}
# city/county datasets -> the state they sit in
LOCALITY_STATE = {
    "new york city": "NY", "nyc": "NY", "chicago": "IL", "san francisco": "CA",
    "los angeles": "CA", "cook county": "IL", "allegheny": "PA", "philadelphia": "PA",
    "houston": "TX", "dallas": "TX", "austin": "TX", "seattle": "WA", "boston": "MA",
    "baltimore": "MD", "montgomery county": "MD", "fulton county": "GA", "atlanta": "GA",
    "mesa": "AZ", "phoenix": "AZ", "cincinnati": "OH", "norfolk": "VA", "nola": "LA",
    "new orleans": "LA", "cambridge": "MA", "vermont": "VT", "hawaii": "HI",
    "wake county": "NC", "sioux falls": "SD",
}


def classify(dataset, jurisdiction):
    """-> (scope, state_or_None). scope in {nationwide_federal, statewide, local, other}."""
    j = (jurisdiction or "").strip()
    ju = j.upper()
    if ju.startswith("US FEDERAL") or ju == "US" or "FEDERAL" in ju:
        return "nationwide_federal", None
    # "US States (TX, OR)" style -> multi-state, treat each as statewide
    m = re.match(r"US STATES?\s*\(([^)]+)\)", ju)
    if m:
        sts = [s.strip()[:2] for s in m.group(1).split(",")]
        return "statewide", sts
    # A comma means "<place>, <state>" -> LOCAL in the state after the last comma.
    # This must be tested BEFORE the startswith check: "Kansas City, Missouri"
    # starts with the state name KANSAS and was being counted as statewide Kansas.
    if "," in ju:
        tail = ju.rsplit(",", 1)[-1].strip()
        for name, code in STATE_NAMES.items():
            if tail == name or tail.startswith(name + " "):
                return "local", [code]
    # "Florida (SoS)" / "Connecticut" / "CT (state)"
    for name, code in STATE_NAMES.items():
        if ju == name or ju.startswith(name + " (") or ju.startswith(name + " ("):
            return "statewide", [code]
    for name, code in STATE_NAMES.items():
        if ju.startswith(name) and (len(ju) == len(name) or not ju[len(name)].isalpha()):
            if ju[len(name):].strip(" ,").split(" ")[0:1] not in ([], ["CITY"], ["COUNTY"]):
                return "statewide", [code]
    m = re.match(r"^([A-Z]{2})\b", ju)
    if m and m.group(1) in set(STATE_NAMES.values()):
        return "statewide", [m.group(1)]
    # "Saint Paul, Minnesota" / "Baton Rouge, Louisiana" -> a LOCAL dataset in that
    # state. Matching only the START of the string missed every city-scoped
    # jurisdiction and silently under-counted the state list.
    for name, code in STATE_NAMES.items():
        if ju.endswith(", " + name) or ju.endswith(" " + name):
            return "local", [code]
    # dataset ids like state_sos:NY carry the state directly
    m = re.match(r"state_sos:([A-Z]{2})$", dataset or "")
    if m:
        return "statewide", [m.group(1)]
    jl = j.lower()
    for loc, code in LOCALITY_STATE.items():
        if loc in jl:
            return "local", [code]
    # portal-hostname datasets (data.cityofnewyork.us:xxxx) are single-locality
    if re.match(r"^[a-z0-9.-]+\.(gov|com|org):", dataset or ""):
        host = dataset.split(":")[0].lower()
        for loc, code in LOCALITY_STATE.items():
            if loc.replace(" ", "") in host.replace(".", ""):
                return "local", [code]
        return "local", None
    return "other", None


def build(rows):
    types = defaultdict(lambda: {"records": 0, "datasets": [], "nationwide_federal": False,
                                 "statewide": set(), "local_states": set(),
                                 "unclassified_jurisdictions": set()})
    for r in rows:
        t = r["dataset_type"]
        e = types[t]
        e["records"] += r["records"]
        scope, states = classify(r["dataset"], r["jurisdiction"])
        # canonical geography L1: resolve jurisdiction -> state/state_fips/geo_scope at the
        # SOURCE so the committed coverage_map.json carries them (the landing repo reads
        # the static file, not the live API — no build-time network dep). Prefer a value
        # already on the row (from /datasets), else resolve directly. (2026-08-13)
        _g = _jgeo_resolve(r.get("jurisdiction"))
        e["datasets"].append({"dataset": r["dataset"], "jurisdiction": r["jurisdiction"],
                              "records": r["records"], "scope": scope,
                              "earliest": r.get("earliest"), "latest": r.get("latest"),
                              "state": r.get("state") or _g["state_abbr"],
                              "state_fips": r.get("state_fips") or _g["state_fips"],
                              "geo_scope": r.get("geo_scope") or _g["scope"]})
        if scope == "nationwide_federal":
            e["nationwide_federal"] = True
        elif scope == "statewide" and states:
            e["statewide"].update(states)
        elif scope == "local" and states:
            e["local_states"].update(states)
        elif scope == "other":
            e["unclassified_jurisdictions"].add(r["jurisdiction"])
    out = {}
    for t, e in sorted(types.items(), key=lambda kv: -kv[1]["records"]):
        states = sorted(e["statewide"] | e["local_states"])
        fed_recs = sum(d["records"] for d in e["datasets"] if d["scope"] == "nationwide_federal")
        loc_recs = e["records"] - fed_recs
        # A type can be BOTH: e.g. business_entity has the federal SAM registry
        # (nationwide, but only federal-contractor registrants) AND state SoS
        # registries (all businesses, but only some states). Calling that
        # "nationwide" would badly overstate it, so it is scored MIXED and the
        # claim string spells out what each half really covers.
        if e["nationwide_federal"] and states:
            scope = "mixed"
            claim = (f"Nationwide for the federal source ({fed_recs:,} records); "
                     f"state/local coverage is {len(states)} state(s): {', '.join(states)} "
                     f"({loc_recs:,} records).")
        elif e["nationwide_federal"]:
            scope = "nationwide_federal"
            claim = f"Nationwide — US federal source ({fed_recs:,} records)."
        else:
            scope = "pocketed"
            claim = (f"{len(states)} state(s): {', '.join(states)} ({loc_recs:,} records). "
                     f"NOT nationwide." if states else "Pocketed; jurisdictions unclassified.")
        out[t] = {
            "records": e["records"],
            "scope": scope,
            "safe_claim": claim,
            "federal_records": fed_recs,
            "state_local_records": loc_recs,
            "coverage": ("nationwide (federal source)" if scope == "nationwide_federal"
                         else "mixed: nationwide-federal + state pockets" if scope == "mixed"
                         else f"pocketed: {len(states)} state(s)" if states else "pocketed"),
            "is_nationwide_federal": scope == "nationwide_federal",
            "statewide_states": sorted(e["statewide"]),
            "local_only_states": sorted(e["local_states"] - e["statewide"]),
            "states_touched": states,
            "n_datasets": len(e["datasets"]),
            "datasets": sorted(e["datasets"], key=lambda d: -d["records"]),
            "unclassified_jurisdictions": sorted(e["unclassified_jurisdictions"]),
        }
    return out


def main():
    src = sys.argv[1] if len(sys.argv) > 1 else "/tmp/live_datasets.json"
    d = json.load(open(src))
    rows = d.get("datasets", d if isinstance(d, list) else [])
    by_type = build(rows)
    nationwide = [t for t, v in by_type.items() if v["scope"] == "nationwide_federal"]
    mixed = [t for t, v in by_type.items() if v["scope"] == "mixed"]
    pocketed = [t for t, v in by_type.items() if v["scope"] == "pocketed"]
    all_states = sorted({s for v in by_type.values() for s in v["states_touched"]})
    doc = {
        "generated_from": "live served surface (/datasets — after license gate + suppression)",
        "total_records": sum(r["records"] for r in rows),
        "total_dataset_rows": len(rows),
        "types_total": len(by_type),
        "types_nationwide_federal": sorted(nationwide),
        "types_mixed_federal_plus_pockets": sorted(mixed),
        "types_pocketed": sorted(pocketed),
        "states_with_any_state_or_local_data": all_states,
        "n_states_with_any_state_or_local_data": len(all_states),
        "claim_guidance": {
            "safe": (f"Nationwide coverage for {len(nationwide)} federal record types. "
                     f"State and local record types cover {len(all_states)} states "
                     f"({', '.join(all_states)}) and are expanding."),
            "never_say": [
                "nationwide/50-state coverage for any state or local type (business "
                "licenses, permits, deeds, liens, evictions) — those are specific "
                "jurisdictions, not the country",
                "'nationwide business entity data' — the nationwide part is the federal "
                "SAM registry (federal-contractor registrants only); general business "
                "registrations are the state SoS registries and cover a handful of states",
            ],
            "mixed_types_need_care": sorted(mixed),
        },
        "by_type": by_type,
    }
    p = os.path.join(ROOT, "data", "coverage_map.json")
    json.dump(doc, open(p, "w"), indent=1)
    print(f"wrote {p}")
    print(f"\n{doc['total_records']:,} records | {len(by_type)} types | "
          f"{len(all_states)} states with state/local data")
    if mixed:
        print(f"\nMIXED types (nationwide-federal + state pockets) — CLAIM WITH CARE: {len(mixed)}")
        for t in sorted(mixed, key=lambda x: -by_type[x]["records"]):
            print(f"   {t:26} {by_type[t]['safe_claim']}")
    print(f"\nNATIONWIDE (federal) types: {len(nationwide)}")
    for t in sorted(nationwide):
        print(f"   {t:26} {by_type[t]['records']:>11,}")
    print(f"\nPOCKETED (state/local) types: {len(pocketed)}")
    for t in sorted(pocketed, key=lambda x: -by_type[x]["records"]):
        v = by_type[t]
        print(f"   {t:26} {v['records']:>11,}  states={','.join(v['states_touched']) or '-'}")
    unc = {j for v in by_type.values() for j in v["unclassified_jurisdictions"]}
    if unc:
        print(f"\nUNCLASSIFIED jurisdictions ({len(unc)}) — treated as pocketed:")
        for j in sorted(unc)[:12]:
            print(f"   {j}")


if __name__ == "__main__":
    main()
