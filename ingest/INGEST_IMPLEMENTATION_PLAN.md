# Staged-corpus ingest — implementation plan

Turns review's ~57GB staged raw corpus (YOUR-R2-BUCKET `staging/raw/`) into served,
person-safe records/entities/edges/context in the existing model. Source of truth
for the corpus = `staging/second-reviewer/findings/SOURCE_COLLECTION_master.md` +
`INGEST_HANDOFF_2026-08-20.md`; per-family details in each `staging/raw/<family>/manifest.json`.

STATUS: PLAN. Graph ingest was frozen; this is the design to execute on the maintainer's go.
Nothing here writes to the served store until he greenlights + the person-safety
mask port passes review's parity review.

## 0. What we're ingesting (by ROLE in the served model, not by source)
| Role | Families | Lands in |
|---|---|---|
| **SPINE** (property backbone) | parcels/* (29 layer dirs, ~54.5GB) | `records` (property_assessment) + parcel spine + `geo_index` + owner→strong-ID bridge |
| **ID-CARRIER** (entity moat) | sam_entity, irs_eo_bmf, gleif_lei, gleif_rr, sec_companyfacts, fdic_locations | `external_ids` + `canonical_map` + `entity_index` (identifier edge FIRST, records second) |
| **OWNERSHIP EDGES** | cms_all_owners | edge/bridge tables (rarest primitive; joins NPPES/facility spine) |
| **EVENTS** | fec (masters), irs_527, fda_enforcement, openfema, noaa_storm_details, census_bfs, fhwa_nbi (YoY) | `records` (event_date-bearing) |
| **CONTEXT** | qcew, cbp, lodes, irs_soi_income/migration, pep, nass, fhfa, epa_sdwa/echo, eia_860, hifld, nces_ccd, tiger2025/gazetteer | context stack (area_context) + `geo_index` refresh |

## 1. The reusable ingest pattern (one pipeline, per-family adapters)
Every family runs the same spine; only the `read+normalize` adapter differs.
1. **Refresh-gate**: if the family is older than its cadence (`refresh_schedule.json`), re-pull first (review's refresh-before-ingest rule; all fresh as of 08-19/20).
2. **Read raw**: unzip → CSV / pipe-delimited / XML / geojson (format per manifest).
3. **Normalize** to the served row schema: `record_id, dataset, dataset_type, entity_name, jurisdiction, address, address_base, parcel, event_date, amount, geometry/wkt, attributes{}`.
4. **Person-safety mask AT WRITE** (`store._mask_attributes` on the RAW attributes, recurse nested, mask by value-shape) for PERSON-BEARING families (§3). Biz-safe families skip the individual mask but still get the institutional-title exemption pattern. **This mask port is the gate** — review's mask-parity review applies exactly as it did to the serve re-mask; `la_ebr` owner fields are the leak fixture.
5. **Identifier-edge-first** (ID-carriers): extract strong-ID edges (EIN/UEI/CAGE/LEI/CIK/FDIC-cert) into `external_ids`/`canonical_map` BEFORE emitting records, so entity resolution is keyed, not name-matched.
6. **Resolve + join**: canonical entity match (precision over recall, name alone never merges), parcel/address join to the spine, owner→strong-ID bridge.
7. **Publish** via the full chain (per `pq_publish_chain`): write parquet w/ `dataset` partition → R2 backup → register in catalog → gate → deploy → **FTS rebuild** if searchable text changed. Warm containers lag ~5min.
8. **Overlap discipline** (§5): UPSERT/ENRICH, never double-ingest.

## 2. Compute strategy (per cost guardrails: no heavy local, minimize Modal)
- **Parcels (~54.5GB geojson)** = the heavy job → Modal (or the R2/container batch lane), streamed, `dataset`-partitioned. This is the main compute spend — needs a cost estimate + the maintainer's go before the run.
- **Federal singles** (mostly <1GB; SEC 1.4GB + EPA ECHO 776MB the largest) → LOCAL incremental engine where they fit the 2GB streaming cap; Modal only for the few big ones. Reuse the existing local expansion engine + incremental FTS shard.
- **Mask + entity resolution + bridge** = reuse existing `store._mask`, the Splink/`external_ids`/owner-bridge pipelines (already built + LIVE) — extend, don't rebuild.

## 3. Person-safety at ingest (absolute; parity-reviewed)
- **PERSON-BEARING (mask individuals at ingest):** parcels owner fields (EXCEPT `la_county_nopii`), sam_entity sole-prop names, cms_all_owners individuals, fcc_asr owners, fara registrants, ntsb/noaa narratives, fec cn candidates (classify), irs_527 officers, nces_ccd admin contacts (check schema).
- **BIZ-SAFE by construction:** irs_eo_bmf, gleif_*, sec_companyfacts, fdic, eia_860, hifld, epa_*, usda_nass, bls_qcew, census_*, irs_soi_*, tiger, fhwa_nbi, nid, openfema, fhfa, fda_enforcement.
- **NEVER (policy hold, unstaged):** OFAC SDN, SAM exclusions, FEC individual donors. Do not ingest without the maintainer.

## 4. Phased execution (SPINE-first)
- **Phase 1 — PARCEL SPINE.** statewide (ct_cama, nj, mn, fl_dep refresh) → `la_county` (nopii geometry + owners join on parcel id) → 12 gap counties → owner rolls onto EXISTING spine parcels (miami_dade/harris/broward) → small closables. `cuyahoga cama2022` = VINTAGE (event-layer seed), NOT a dup. Biggest coverage + compute win; closes ~40M-people gap per the gap map.
- **Phase 2 — ID-CARRIER registries** (identifier-edge-first). sam_entity UPSERT into existing 753K; irs_eo_bmf ENRICH vs irs_990 1.98M; gleif full LEI graph + corporate hierarchy; sec_companyfacts CIK financials; fdic cert-keyed branches. Deepens the strong-ID moat.
- **Phase 3 — OWNERSHIP EDGES.** cms_all_owners → the graph (joins NPPES/facility spine).
- **Phase 4 — EVENTS.** fec masters (replace the 40-row stub), irs_527, fda, fema, noaa, bfs, nbi YoY condition-change.
- **Phase 5 — CONTEXT.** qcew, cbp, lodes, soi, pep, nass, fhfa, sdwa/echo, eia_860, hifld, nces, tiger/geo refresh.

## 5. Overlaps (do NOT double-ingest — manifests carry specifics)
sam_entity = REFRESH of served 753K · irs_eo_bmf = ENRICH vs irs_990 1.98M · bls_qcew/noaa/openfema = DETAIL behind existing context aggregates · fec cn/cm = replaces 40-row `federal:fec` stub · tiger = geo-index refresh.

## 6. Open decisions for the maintainer (before execution)
1. **Go / no-go to unfreeze graph ingest** and build the pipeline (this is a multi-phase program, not a one-shot).
2. **Scope of the first cut**: all 5 phases, or Phase 1 (parcels spine) + Phase 2 (entity moat) first for the coverage+moat win, defer events/context?
3. **Compute budget** for the parcel run (Modal one-off) — needs an estimate + explicit ok per the minimize-Modal rule.
4. **Serve target**: this appends to the SAME served store as gold.records_full — sequence vs the records_full material-six re-pull + cutover (don't tangle the two migrations).
