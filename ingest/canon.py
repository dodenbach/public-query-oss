#!/usr/bin/env python3
"""
CANON normalization helpers (Phase-1 bitemporal + quality, 2026-08-13).

Shared, dependency-light functions every connector adopts at the point it writes
CANON so the fixes land at the SOURCE (and the next rebuild serves them clean),
not just as read-time band-aids. Two jobs:

  1. content_version(fields)  -> immutable per-record version = deterministic hash
     of the record's CANON CONTENT. Identical content -> identical version, so it
     doubles as a dedupe key AND the version axis for the future as_of query.
     Pairs with the temporal columns CANON already has: event_date = valid_time
     (when it happened), pulled_at = system_time (when we learned it). See
     [[Decision — PublicQuery bitemporal storage]].

  2. clean_parcel_id(x)  -> strip float-coercion ('18419.00000000' -> '18419')
     WITHOUT touching dashed/decimal/lettered APNs or leading zeros. Same rule the
     serve now applies at read (_RECAST); applied at ingest it fixes the stored value.

  3. sane_event_date(x)  -> action-date sanity: reject absurd-future sentinels
     (>2100, '9999-12-31') to NULL; leave plausible dates. (Distinguishing a real
     expiry from an action date is per-connector; this only kills the sentinels the
     contract gate flags as hard FAILs.)

SQL twins (for connectors that build in DuckDB) are exposed as strings so the exact
same logic runs in-query. Keep the Python and SQL twins in lockstep.
"""
import hashlib
import json
import datetime

# columns whose VALUES define a record's content (record_id is identity, not content;
# pulled_at is system_time, not content — excluded so a re-pull of identical data
# yields the same version).
_CONTENT_FIELDS = ("dataset", "dataset_type", "jurisdiction", "key_type", "title",
                   "event_date", "address", "parcel", "lat", "lon", "entity_name",
                   "entity_key", "status", "amount", "attributes", "source_url")

# null event dates more than this many years out — a real permit/award/license expiry
# sits well inside 40y; beyond it is a source sentinel (P17: 2068/2092/2098/2099 slipped
# through the old fixed 2100 cutoff). Keep in lockstep with the serve _RECAST in store.py.
_ABSURD_HORIZON_YEARS = 40


def content_version(fields: dict) -> str:
    """Deterministic 16-hex content hash over the CANON content fields."""
    payload = json.dumps({k: fields.get(k) for k in _CONTENT_FIELDS},
                         sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.md5(payload.encode("utf-8")).hexdigest()[:16]


def clean_parcel_id(x):
    if x is None:
        return None
    s = str(x)
    # float-coercion ONLY: all-digit integer + trailing zeros after a single dot.
    if s and s.replace(".", "", 1).isdigit() and "." in s:
        intpart, frac = s.split(".", 1)
        if intpart.isdigit() and frac and set(frac) == {"0"}:
            return intpart
    return s


def sane_event_date(x):
    """Return the date string if plausible, else None (kills absurd-future sentinels
    more than _ABSURD_HORIZON_YEARS out)."""
    if not x:
        return None
    try:
        d = datetime.date.fromisoformat(str(x)[:10])
    except Exception:
        return None
    horizon = datetime.date.today().year + _ABSURD_HORIZON_YEARS
    return None if d.year > horizon else str(x)


# ---- SQL twins (identical logic, for in-DuckDB CANON builds) --------------------
# content hash over the same fields (event_date cast to varchar for stability).
SQL_CONTENT_VERSION = (
    "substr(md5(concat_ws('|', dataset, dataset_type, jurisdiction, key_type, title, "
    "CAST(event_date AS VARCHAR), address, parcel, CAST(lat AS VARCHAR), CAST(lon AS VARCHAR), "
    "entity_name, entity_key, status, CAST(amount AS VARCHAR), attributes, source_url)), 1, 16)")

# parcel float-coercion strip (matches clean_parcel_id + the serve _RECAST).
SQL_CLEAN_PARCEL = (
    "CASE WHEN regexp_full_match(CAST(parcel AS VARCHAR),'[0-9]+\\.0+') "
    "THEN split_part(CAST(parcel AS VARCHAR),'.',1) ELSE CAST(parcel AS VARCHAR) END")

# event_date sentinel sanity (kills >2100).
SQL_SANE_EVENT_DATE = (
    "CASE WHEN TRY_CAST(event_date AS DATE) > (current_date + INTERVAL 40 YEAR) THEN NULL "
    "ELSE event_date END")


if __name__ == "__main__":
    # self-test
    assert clean_parcel_id("18419.00000000") == "18419"
    assert clean_parcel_id("379.0") == "379"
    assert clean_parcel_id("123-45-678") == "123-45-678"
    assert clean_parcel_id("123.456") == "123.456"
    assert clean_parcel_id("0450.0") == "0450"
    assert sane_event_date("9999-12-31") is None
    assert sane_event_date("2024-05-05") == "2024-05-05"
    v1 = content_version({"title": "A", "amount": 5})
    v2 = content_version({"title": "A", "amount": 5})
    v3 = content_version({"title": "B", "amount": 5})
    assert v1 == v2 and v1 != v3 and len(v1) == 16
    print("canon.py self-test PASS")
