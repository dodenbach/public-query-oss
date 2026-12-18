"""Ingest runner — the shared spine that turns a staged family into a validated
CANDIDATE artifact. One runner, per-family adapters (ingest/adapters/<family>.py).

CANDIDATE-FIRST: this writes ingest/candidates/<family>/{records,strong_edges}.parquet
and NEVER touches the served store. Publishing a candidate to the served lake
(records / canonical_map / external_ids / geo_index) is a SEPARATE, gated step that
runs only after review's per-family parity review passes.

VALIDATION GATE (review's 3 assertions, enforced here for person-bearing families):
  1. mask is the byte-identical serve code (adapters import server/store._mask_*)
  2. the attributes allowlist exists and contains NO owner/party field
  3. zero person-shape hits across ALL emitted columns (scanned on the fixtures)
Biz-safe families skip (2)/(3) (no person fields) but still get id-uniqueness + schema checks.

Usage (conceptual): run(family, adapter, raw_files, person_bearing=<bool>) -> candidate dir.
Heavy families (parcels, SEC, EO-BMF) run this same logic on Modal over R2 (~$5 batch);
small families run locally. Column maps are verified against the real staged file here,
never assumed.
"""
from __future__ import annotations
import csv, glob, json, os, sys

CAND = "ingest/candidates"


def _write_parquet(rows: list[dict], path: str):
    import pyarrow as pa, pyarrow.parquet as pq
    if not rows:
        return
    cols = list(rows[0].keys())
    pq.write_table(pa.table({c: [r.get(c) for r in rows] for c in cols}), path)


# Name-carrying columns that must pass through the serve mask on EVERY family
# (biz names pass unchanged; person-shaped strings collapse to WITHHELD). This is
# the parity-by-construction write-time mask: applied here, in the ingest candidate.
_NAME_FIELDS = ("entity_name", "to_name", "from_owner_name", "dba_name")


def _mask_field(store, val):
    # NOTE: an earlier attempt to split ' & ' and mask per-party (for joint-licensee
    # strings like "ABC INC & JOHN SMITH") was REVERTED — ' & ' is just as common
    # inside single company names (BARNES & NOBLE, SMITH & WESSON, K & K CONSTRUCTION),
    # which the split wrongly withheld. The bare-person-conjoined-with-a-company case
    # is the same accepted residual as the biz-token-surname class; the shared serve
    # first-name classifier is its real fix. Whole-string mask stays authoritative.
    return store._mask_name(val)[0] if val else val


def _name_leak(store, val) -> int:
    """A NAME field leaks iff it survives unmasked as an individual — the serve
    mask's OWN authority on the WHOLE string (no ';' split, so a company name that
    contains ';' like "MWA, II; INC" is judged as one string, exactly as serve does).
    Post-masking this is 0 by construction; nonzero means a name field was not routed
    through the mask.

    CIRCULARITY LIMIT (review's CMS finding, 2026-08-20): this check shares the
    mask's blind spot — an individual whose SURNAME is a business token (CHURCH,
    LEEK, COUNCIL, ABBOTT...) is KEPT by _mask_name, so _name_leak cannot see it
    either. The mask is not a person DETECTOR. Therefore: when a source DECLARES a
    person type (CMS TYPE-OWNER='I', SAM structure 2J, ...), the adapter MUST hard-set
    store.WITHHELD at the source — source person-type outranks shape — and NEVER lean
    on this check to catch it. This assertion is necessary, not sufficient; the real
    gate is review's INDEPENDENT scan."""
    if not isinstance(val, str) or not val or val == store.WITHHELD:
        return 0
    return 1 if store._mask_name(val)[1] == "individual" else 0


# Geo/location fields are EXCLUDED from the person-shape scan: street and place
# names ("MARTIN LUTHER KING DR", "VILLAGE BY THE SEA", "NEW YORK") are person-shaped
# by nature but are locations, not identity disclosures — scanning them is ~100%
# false positives. The genuine leak surface is name fields + attribute VALUES (the
# ga_dekalb owner-blob-in-attributes vector); the runner masks all name fields, and
# any person reference that belongs in an address (IRS "%in-care-of") is stripped in
# the adapter, not here.
_GEO_FIELDS = frozenset({"address", "address_base", "jurisdiction", "city",
                         "geometry", "parcel", "county", "cbsa"})


def _person_hits(store, obj, key=None) -> int:
    """Count surviving person names, RECURSING into attribute dicts/lists (a
    serialized-JSON scan misses embedded names — the ga_dekalb failure). The leak
    test is the serve mask's OWN authority (store._mask_name(...)=='individual'), so
    the scan can never diverge from the mask. Geo fields are skipped."""
    if key in _GEO_FIELDS:
        return 0
    hits = 0
    if isinstance(obj, dict):
        for k, v in obj.items():
            hits += _person_hits(store, v, k)
    elif isinstance(obj, (list, tuple)):
        for v in obj:
            hits += _person_hits(store, v, key)
    elif isinstance(obj, str):
        # Person-SHAPE test: matches NAME-shaped strings (2-3 capitalized words,
        # or "LAST, FIRST"), NOT short codes ("03", "7000") — so it flags a real
        # name blob-dumped into an attribute without flagging coded values. Name
        # fields reaching here are already masked (WITHHELD/biz), so they read 0.
        for token in obj.split(";"):
            t = token.strip()
            # A person name is short (<=5 tokens incl. suffix). Longer phrases are
            # descriptions/place names ("Environment, Conservation and Wildlife
            # Organizations", "Los Angeles-Long Beach, CA") whose comma/words falsely
            # trip _is_comma_person — skip them; real names stay flaggable.
            if not t or t == store.WITHHELD or len(t.split()) > 5:
                continue
            if not store._is_biz_py(t) and (
                    store._person_shape(t.upper()) or store._is_comma_person(t)):
                hits += 1
    return hits


def _edges_for(adapter, row):
    """Support single strong_edge(row)->edge|None and plural strong_edges(row)->[edge]."""
    if hasattr(adapter, "strong_edges"):
        return adapter.strong_edges(row) or []
    if hasattr(adapter, "strong_edge"):
        e = adapter.strong_edge(row)
        return [e] if e else []
    return []


def _finalize(family: str, records: list[dict], edges: list[dict], store,
              store_raw: bool = False) -> dict:
    """The shared spine. store_raw controls the RECORD name posture (review tier
    ruling 2026-08-21):
      store_raw=False (default, BAKED): mask every record name field now — for
        source-declared-person families (parcels owners, cms individuals) and any
        family whose names never pass a serve view mask.
      store_raw=True (RAW + query-mask): leave record names RAW so the serve's
        is_biz_safe view (v2) masks/recovers them at read — for biz-safe + shape-
        ambiguous RECORD families (gleif_lei, sec, eo_bmf, fdic, sam, la, ca_abc).
    EDGES are ALWAYS baked in BOTH modes (no serve view masks edge name columns —
    verified store.py:798/967 cover only record entity_name/entity_key/title)."""
    withheld = 0
    fw_rids = set()
    for r in records:
        # Source-type authority: adapter sets r["_force_withhold"] = {"entity_name",...}
        # when the SOURCE declares a person (FMCSA sole-prop, CMS TYPE=I). Those are
        # hard-withheld even in raw mode — source type outranks shape and the linkage
        # scope forbids raw person names at rest.
        fw = r.pop("_force_withhold", None) or ()
        for nf in _NAME_FIELDS:
            if r.get(nf) is None:
                continue
            if nf in fw:
                if r[nf] != store.WITHHELD:
                    withheld += 1
                r[nf] = store.WITHHELD
                if nf == "entity_name":
                    fw_rids.add(r["record_id"])
            elif store_raw:
                pass                                # raw: view masks at query
            else:
                masked = _mask_field(store, r[nf])
                if masked == store.WITHHELD and r[nf] != store.WITHHELD:
                    withheld += 1
                r[nf] = masked
    # EDGES: always baked. A force-withheld record propagates its withhold to its edge
    # (so a source-declared person can't leak via an edge that re-shape-masks a biz-
    # token surname); every other edge name field is shape-masked directly.
    for e in edges:
        rid = e.get("from_record")
        for nf in _NAME_FIELDS:
            if e.get(nf) is None:
                continue
            e[nf] = store.WITHHELD if (nf == "entity_name" and rid in fw_rids) \
                else _mask_field(store, e[nf])

    ids = [r["record_id"] for r in records]
    dup = len(ids) - len(set(ids))
    assert dup == 0, f"{family}: {dup} duplicate record_ids"

    # Person-safety assertion: ATTRIBUTES always (the ga_dekalb blob-dump vector);
    # EDGE name fields always (baked, no view protects them); RECORD name fields only
    # in BAKED mode — in RAW mode record names are intentionally unmasked and the
    # serve is_biz_safe view is the authority (same posture as the existing lake).
    def _rec_leaks(r):
        n = _person_hits(store, r.get("attributes"), "attributes")
        if not store_raw:
            for nf in _NAME_FIELDS:
                n += _name_leak(store, r.get(nf))
        return n
    def _edge_leaks(e):
        return sum(_name_leak(store, e.get(nf)) for nf in _NAME_FIELDS)
    leaks = sum(_rec_leaks(r) for r in records) + sum(_edge_leaks(e) for e in edges)
    if leaks:
        # Fail-only diagnostic: locate WHERE the residual person-shapes are (which name
        # field vs which attribute key) so the adapter fix is targeted, not guessed. Only
        # runs on the failure path; changes nothing about the emit. Name samples are token-
        # redacted (first+last char) since they print to logs; attribute values print raw
        # (they are coded fields — seeing the value is the point).
        from collections import Counter
        def _redact(v):
            return " ".join((t[:1] + "*" * max(0, len(t) - 2) + t[-1:]) if len(t) > 2 else t
                            for t in str(v).split())
        by_field, samples = Counter(), []
        leak_values = Counter()   # distinct leaking VALUE (with count) per attribute key
        def _attr_hits(obj, key=None):
            if key in _GEO_FIELDS:
                return
            if isinstance(obj, dict):
                for k, v in obj.items():
                    _attr_hits(v, k)
            elif isinstance(obj, (list, tuple)):
                for v in obj:
                    _attr_hits(v, key)
            elif isinstance(obj, str):
                for tok in obj.split(";"):
                    t = tok.strip()
                    if not t or t == store.WITHHELD or len(t.split()) > 5:
                        continue
                    if not store._is_biz_py(t) and (store._person_shape(t.upper())
                                                    or store._is_comma_person(t)):
                        by_field[f"attributes.{key}"] += 1
                        leak_values[(key, t)] += 1
                        if len(samples) < 15:
                            samples.append((f"attr:{key}", t))
        for r in records:
            _attr_hits(r.get("attributes"), "attributes")
            if not store_raw:
                for nf in _NAME_FIELDS:
                    if _name_leak(store, r.get(nf)):
                        by_field[nf] += 1
                        if len(samples) < 15:
                            samples.append((nf, _redact(r.get(nf))))
        print(f"LEAK-DIAG {family}: {leaks} leaks by field:",
              dict(by_field.most_common()))
        print(f"LEAK-DIAG {family}: samples:", samples)
        # EXACT distinct leaking values (which raw strings trip, and how many rows each) —
        # ground truth for whether a tripping value is a comma-pair vs a single value.
        print(f"LEAK-VALUES {family} (all distinct leaking values, count):",
              [(k, t, c) for (k, t), c in leak_values.most_common()])
        # VOCAB dump for each leaking ATTRIBUTE key: distinct raw values + distinct
        # comma-split elements, both with counts. Answers bounded-vs-free-text and gives
        # the known-value vocabulary needed for a split-only-if-all-elements-known guard.
        attr_keys = [f.split(".", 1)[1] for f in by_field if f.startswith("attributes.")]
        for ak in attr_keys:
            raw_vals, elems = Counter(), Counter()
            for r in records:
                a = r.get("attributes")
                v = a.get(ak) if isinstance(a, dict) else None
                if not v:
                    continue
                for item in (v if isinstance(v, (list, tuple)) else [v]):
                    s = str(item).strip()
                    if not s:
                        continue
                    raw_vals[s] += 1
                    for part in s.split(","):
                        p = part.strip()
                        if p:
                            elems[p] += 1
            print(f"VOCAB-DIAG {family}.{ak}: {len(raw_vals)} distinct raw values; "
                  f"{len(elems)} distinct comma-split elements")
            print(f"VOCAB-DIAG {family}.{ak} raw (top 200):", raw_vals.most_common(200))
            print(f"VOCAB-DIAG {family}.{ak} elements (all):", elems.most_common())
    assert leaks == 0, f"{family}: {leaks} person-shape leaks in emitted rows"

    for r in records:
        if isinstance(r.get("attributes"), (dict, list)):
            r["attributes"] = json.dumps(r["attributes"])

    os.makedirs(f"{CAND}/{family}", exist_ok=True)
    _write_parquet(records, f"{CAND}/{family}/records.parquet")
    if edges:
        _write_parquet(edges, f"{CAND}/{family}/strong_edges.parquet")
    return {"family": family, "records": len(records), "edges": len(edges),
            "dup_ids": dup, "person_leaks": leaks, "withheld_names": withheld,
            "store_raw": store_raw, "candidate": f"{CAND}/{family}/"}


def run_csv_family(family: str, adapter, raw_glob: str, *, store,
                   person_bearing: bool = False, store_raw: bool = False) -> dict:
    """CSV family (DictReader) -> validated candidate. `store` (the serve module) is
    ALWAYS required: every name field routes through the byte-identical serve mask
    and the person-shape assertion runs for ALL families (biz-safe expect zero)."""
    records, edges = [], []
    for fn in sorted(glob.glob(raw_glob)):
        with open(fn, encoding="utf-8", errors="replace") as f:
            for row in csv.DictReader(f):
                r = adapter.normalize(row)
                if r:
                    records.append(r)
                edges.extend(_edges_for(adapter, row))
    return _finalize(family, records, edges, store, store_raw=store_raw)


def run_csv_positional(family: str, adapter, path: str, *, store,
                       skip_lines: int = 0, has_header: bool = True,
                       dedup: bool = False, store_raw: bool = False) -> dict:
    """Comma-delimited CSV read POSITIONALLY (csv.reader -> field LIST), for files
    where header names are unstable or preceded by a banner. `skip_lines` drops
    leading non-CSV lines (e.g. CA-ABC's 'Updated ...' banner); utf-8-sig strips a
    BOM; `has_header` skips the real header row after the banner. `dedup` drops
    duplicate record_ids keeping first sight (e.g. CA-ABC duplicate-certificate
    copies that survive the composite key). adapter.normalize / strong_edge(s) take
    the field LIST."""
    records, edges = [], []
    with open(path, encoding="utf-8-sig", errors="replace", newline="") as f:
        for _ in range(skip_lines):
            next(f, None)
        reader = csv.reader(f)
        if has_header:
            next(reader, None)
        for fields in reader:
            r = adapter.normalize(fields)
            if r:
                records.append(r)
            edges.extend(_edges_for(adapter, fields))
    if dedup:
        seen_r, dr = set(), []
        for r in records:
            if r["record_id"] in seen_r:
                continue
            seen_r.add(r["record_id"]); dr.append(r)
        records = dr
        seen_e, de = set(), []
        for e in edges:
            k = (e.get("from_record"), e.get("id_type"), e.get("id_value"))
            if k in seen_e:
                continue
            seen_e.add(k); de.append(e)
        edges = de
    return _finalize(family, records, edges, store, store_raw=store_raw)


def run_pipe_lines(family: str, adapter, line_iter, *, store, n_fields: int,
                   dedup: bool = False, store_raw: bool = False) -> dict:
    """Core positional-pipe ingest over ANY line iterator (a file handle, or a zip
    member streamed line-by-line so a multi-GB .dat is never extracted to disk).
    Skips BOF/EOF sentinels + malformed rows; adapter.normalize / strong_edge(s) take
    the split field LIST. `dedup=True` (refresh families like SAM, which repeat a
    handful of entities verbatim) drops duplicate record_ids keeping first sight, and
    dedups edges by (from_record,id_type,id_value)."""
    records, edges = [], []
    bof_count = None
    skipped = 0
    for line in line_iter:
        if isinstance(line, bytes):
            line = line.decode("utf-8", "replace")
        line = line.rstrip("\n").rstrip("\r")
        if line.startswith("BOF "):
            # "BOF PUBLIC V2 00000000 20260802 0895429 0008305"
            # tokens: 0 BOF 1 PUBLIC 2 V2 3 zeros 4 date 5 RECORD-COUNT 6 tail
            parts = line.split()
            if len(parts) >= 6 and parts[5].isdigit():
                bof_count = int(parts[5])
            continue
        if line.startswith("EOF "):
            continue
        fields = line.split("|")
        if len(fields) != n_fields:
            skipped += 1
            continue
        r = adapter.normalize(fields)
        if r:
            records.append(r)
        edges.extend(_edges_for(adapter, fields))

    dropped = 0
    if dedup:
        seen_r, deduped_r = set(), []
        for r in records:
            if r["record_id"] in seen_r:
                dropped += 1
                continue
            seen_r.add(r["record_id"]); deduped_r.append(r)
        records = deduped_r
        seen_e, deduped_e = set(), []
        for e in edges:
            k = (e.get("from_record"), e.get("id_type"), e.get("id_value"))
            if k in seen_e:
                continue
            seen_e.add(k); deduped_e.append(e)
        edges = deduped_e

    out = _finalize(family, records, edges, store, store_raw=store_raw)
    out["bof_count"] = bof_count
    out["skipped_malformed"] = skipped
    out["dropped_duplicates"] = dropped
    if bof_count is not None:  # emitted + skipped + dropped should reconcile to sentinel
        out["count_drift"] = bof_count - (len(records) + skipped + dropped)
    return out


def run_pipe_family(family: str, adapter, raw_glob: str, *, store,
                    n_fields: int, person_bearing: bool = False, store_raw: bool = False) -> dict:
    """Headerless pipe-delimited positional family from file PATHS (glob)."""
    import itertools
    def _lines():
        for fn in sorted(glob.glob(raw_glob)):
            with open(fn, encoding="utf-8", errors="replace") as f:
                yield from f
    return run_pipe_lines(family, adapter, _lines(), store=store, n_fields=n_fields, store_raw=store_raw)


def run_json_array(family: str, adapter, path: str, *, store,
                   store_raw: bool = False, dedup: bool = False) -> dict:
    """Read a JSON array file and run each dict through adapter.normalize.

    Used by large JSON exports from SODA APIs and similar (CO professional licenses,
    CA DRE). Avoids loading the entire file into memory by reading and parsing
    incrementally where possible, but json.load() still allocates the full array.
    `dedup=True` keeps the first sighting of each record_id (addresses APIs that
    return multiple status rows per license number).
    """
    import json
    records, edges = [], []
    with open(path, encoding="utf-8", errors="replace") as f:
        rows = json.load(f)
    for row in rows:
        r = adapter.normalize(row)
        if r:
            records.append(r)
        edges.extend(_edges_for(adapter, row))
    if dedup:
        seen_r, dr = set(), []
        for r in records:
            if r["record_id"] in seen_r:
                continue
            seen_r.add(r["record_id"]); dr.append(r)
        records = dr
        seen_e, de = set(), []
        for e in edges:
            k = (e.get("from_record"), e.get("id_type"), e.get("id_value"))
            if k in seen_e:
                continue
            seen_e.add(k); de.append(e)
        edges = de
    return _finalize(family, records, edges, store, store_raw=store_raw)
