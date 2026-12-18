# Entity View Contract — the "single picture"

The output shape of `GET /entity/{id}` — what an agent retrieves instead of N disconnected rows.
Author: review, 2026-08-25, for review review. Grounded in the GREYSTAR/LINCOLN/CUSHMAN pilot
(ingest/entity_resolve.py) and the five pressure-tests. This is a TARGET the resolver + serve build toward.

## Hard invariants (each is a property, not a preference)
1. **Biz-safe by construction.** An entity view is only ever produced for a BUSINESS/organization
   entity. A person-shaped / withheld record is NEVER a resolvable entity, never carries an entity id,
   never appears as a node. (Live finding 2026-08-25: `canonical_entity_id = NA:md5(entity_key|address_base)`
   where entity_key is the NAME — for a withheld person that is a re-identification oracle. The view must
   never surface a resolution id, link, or confidence for a withheld record. Battery #4 enforces.)
2. **Opaque id.** `entity_id` is not a function of any withheld field (member-record-id-derived or a
   surrogate), so it can never be recomputed from a guessed name+address. "An entity id must not be a
   function of any withheld field" (review).
3. **Every merge is explainable.** Each record's membership carries the EDGE that justified it
   (tier + signal + evidence). Derivable, never materialized: the view is computed from edges, so a bad
   rule is fixed by re-deriving, not re-ingesting. (review #3)
4. **Confidence is first-class and filterable.** A caller can request strong-only (T0) or include T1/T2.
   Attachment (T2) confidence is **UNCALIBRATED until the lake** provides real cross-entity collision
   negatives — a calibration curve fitted on an all-positive corpus looks perfect and means nothing.
   Until then the entity view labels attachment confidence `"calibrated": false` rather than emit a
   number we can't justify (same honest-degradation instinct as the BUSY-not-empty work).
5. **Completeness is honest.** The view states which of its member records were UNREACHABLE at read
   time (the manifest/degraded rail), or "the single picture" silently lies. A partial picture must SAY so.

## Shape
```jsonc
{
  "entity_id": "ENT:<opaque>",              // inv#2 — opaque, member-derived, never name+addr
  "resolution": {
     "tier": "T0|T1|T2",                    // strongest edge that holds this entity together
     "confidence": 0.0-1.0,
     "cohesion": "clean|bridged",           // review #1 — clean=common key; bridged=transitive
     "member_record_count": 34,
     "unreachable_at_read": 0               // inv#5 — records that should be here but the shard was missing
  },
  "identity": {
     "primary_name": "GREYSTAR MANAGEMENT SERVICES LLC",   // most-frequent normalized legal name
     "name_variants": ["GREYSTAR MANAGEMENT SERVICES, LLC", "GREYSTAR MANAGEMENT SERVICES, LLC."],
     "strong_ids": {"CIK": ["1709693"], "EIN": [], "UEI": [], "LEI": []}   // all cross-source ids
  },
  "what": {                                  // records grouped by dataset_type
     "building_permit":   {"count": 19, "record_ids": ["..."], "date_range": ["2019-03","2024-11"]},
     "business_entity":   {"count": 3,  "record_ids": ["..."]},
     "professional_license": {"count": 5, "record_ids": ["..."]}
  },
  "when": {                                  // event timeline across all member records
     "earliest": "2011-06-01", "latest": "2025-02-27",
     "events": [{"date":"2024-11-02","dataset_type":"building_permit","record_id":"...","label":"permit issued"}]
  },
  "where": {                                 // LOCATIONS are a SET (multi-site is one entity, pilot finding)
     "locations": [
        {"address":"600 EAST LAS COLINAS BOULEVARD","role":"hq?","record_count":3,"parcel_id":null,
         "county_fips":"48113","lat":null,"lon":null}
     ]
  },
  "relationships": {                         // T3 — ATTACH, never merge identity
     "edges": [
        {"type":"parent|subsidiary|jv|shares_address|officer","to_entity_id":"ENT:...",
         "evidence":"shared officer JANE DOE","confidence":0.7}
     ]
  },
  "provenance": {                            // inv#3 — per-member justification, surfaced per link
     "members": [
        {"record_id":"...","tier":"T1","signal":"name+addr_norm",
         "justification":{"norm_name":"GREYSTAR MANAGEMENT SERVICES","norm_addr":"600 EAST LAS COLINAS BOULEVARD","addr_corpus_freq":3}}
     ]
  }
}
```

## Notes that the shape encodes (each earned in the pilot)
- **`where.locations` is a SET.** GREYSTAR PROPERTY MANAGEMENT appears at 3 real offices; that is ONE
  entity with three locations, not three entities. Address is an attribute of the entity, not its identity.
- **`identity.name_variants`** preserves what merged (LLC/LLC., &/AND) so a caller can see the collapse.
- **`resolution.cohesion`** exposes review's clean-vs-bridged so a consumer can distrust a bridged blob.
- **`relationships.edges`** hold the corporate family (funds, foreign subs, JVs) WITHOUT merging their
  identity — the T3 tier. `evidence` must never echo a withheld person name (inv#1).
- **`resolution.unreachable_at_read`** is the manifest rail surfaced to the caller (inv#5).

## Open questions for review
- `when` timeline: which per-dataset_type date is the canonical "event"? (event_date vs first_issue vs filing)
- `where` role inference (hq vs site) — heuristic or leave null until corroborated?
- T2 members: include in the default view or only when the caller opts into probable links?
