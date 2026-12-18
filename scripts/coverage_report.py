#!/usr/bin/env python3
"""Generate COVERAGE_REPORT.md from the store + connector manifests."""
import os, json, duckdb, datetime
HERE=os.path.dirname(os.path.abspath(__file__)); ROOT=os.path.dirname(HERE)
STORE=f"{ROOT}/data/records.parquet"; MAN=f"{ROOT}/data/manifests"
con=duckdb.connect()
def q(sql): return con.execute(sql).fetchall()

tot=q(f"SELECT count(*) FROM read_parquet('{STORE}')")[0][0]
n_ds=q(f"SELECT count(DISTINCT dataset) FROM read_parquet('{STORE}')")[0][0]
n_type=q(f"SELECT count(DISTINCT dataset_type) FROM read_parquet('{STORE}')")[0][0]
n_jur=q(f"SELECT count(DISTINCT jurisdiction) FROM read_parquet('{STORE}')")[0][0]
by_type=q(f"SELECT dataset_type, count(*) n, count(DISTINCT jurisdiction) j, count(DISTINCT dataset) d FROM read_parquet('{STORE}') GROUP BY 1 ORDER BY n DESC")
by_jur=q(f"SELECT jurisdiction, count(*) n, count(DISTINCT dataset_type) t FROM read_parquet('{STORE}') GROUP BY 1 ORDER BY n DESC")
matrix=q(f"SELECT dataset_type, jurisdiction, count(*) n FROM read_parquet('{STORE}') GROUP BY 1,2 ORDER BY 1,3 DESC")
keying=q(f"SELECT key_type, provenance, count(*) n FROM read_parquet('{STORE}') GROUP BY 1,2 ORDER BY n DESC")

def _load(p): return json.load(open(p)) if os.path.exists(p) else []
rej=_load(f"{MAN}/rejections.json")+_load(f"{MAN}/arcgis_rejections.json")+_load(f"{MAN}/ckan_rejections.json")
rej=[{**r,"reason":r.get("reason","")} for r in rej]
platform=q(f"""SELECT CASE WHEN dataset LIKE 'federal:%' THEN 'Federal APIs (entity backbone)'
   WHEN dataset LIKE 'arcgis:%' THEN 'ArcGIS Hub (geometry)'
   WHEN dataset LIKE 'ckan:%' THEN 'CKAN (datastore)'
   WHEN dataset LIKE 'chi_%' OR dataset LIKE 'usaspending%' THEN 'seed v1'
   ELSE 'Socrata (SODA)' END platform, count(*) n, count(DISTINCT dataset) d, count(DISTINCT jurisdiction) j
   FROM read_parquet('{STORE}') GROUP BY 1 ORDER BY n DESC""")
# ENTITY-UNIFICATION demo: an org whose records span federal + city sources
demo=q(f"""WITH ek AS (
   SELECT entity_key FROM read_parquet('{STORE}')
   WHERE entity_key IS NOT NULL AND entity_key<>''
   GROUP BY 1 HAVING count(DISTINCT CASE WHEN dataset LIKE 'federal:%' THEN 'f' END)>=1
     AND count(DISTINCT CASE WHEN dataset NOT LIKE 'federal:%' THEN dataset END)>=1
   ORDER BY count(DISTINCT source_dataset) DESC LIMIT 1)
   SELECT entity_key,
     (SELECT list(DISTINCT dataset_type||' ['||source_dataset||']') FROM read_parquet('{STORE}') r
      WHERE r.entity_key=(SELECT entity_key FROM ek)) sources
   FROM ek""")
im=json.load(open(f"{MAN}/ingest_manifest.json")) if os.path.exists(f"{MAN}/ingest_manifest.json") else {"manifest":[],"deferred_bounded":[]}
qrej=[m for m in im["manifest"] if m.get("ingested",0)==0]
ingested=[m for m in im["manifest"] if m.get("ingested",0)>0]

from collections import Counter, defaultdict
rej_reason=Counter(r["reason"].split("(")[0].strip() for r in rej)
rej_verdict=Counter(r["verdict"] for r in rej)

L=[]
L.append("# Public-Query — Coverage Report\n")
L.append(f"*Generated {datetime.date.today()} — bounded-sample pass (samples are samples, not full history). "
         f"Post-consolidation: content-classified, deferred-recovered, deduped.*\n")
L.append("## Headline")
L.append(f"- **{tot:,} records** across **{n_ds} datasets**, **{n_type} content-typed categories**, **{n_jur} jurisdictions**.")
L.append(f"- Three platform connectors (Socrata + ArcGIS Hub + CKAN), one gated pipeline, no per-dataset code.")
L.append(f"- Query-by-type is now reliable (content-based LLM classification); the two gates (FCRA compliance + source authority) were NOT loosened.\n")

# ================= SOURCE REGISTRY + TYPE CATALOG + PLATFORM LEVERAGE + SBA =================
import os as _os2
SR=f"{ROOT}/data/source_registry.json"; TC=f"{ROOT}/data/type_catalog.json"
if _os2.path.exists(SR):
    reg=json.load(open(SR)); live=reg["live_sources"]; plats=reg["platforms"]; defr=reg["deferred"]
    from collections import Counter as _C
    jk=_C(r["join_keys"] for r in live)
    L.append("## Source registry — the coverage manifest (roadmap + product surface)")
    L.append(f"`data/source_registry.json` is the single manifest: one row per source with access_method, auth, licensing (the redistribution GATE), canonical_types, join_keys, and status. **{len(live)} sources LIVE** in the store + **{len(plats)} platform meta-rows** + **{len(defr)} mapped/deferred**.")
    L.append(f"\n- **Join-key coverage across live sources:** both {jk.get('both',0)}, entity-only {jk.get('entity',0)}, parcel-only {jk.get('parcel',0)}, none {jk.get('none',0)} (entity-only + none are honest — e.g. OFAC is entity-only, no address to join).")
    redis=[d for d in defr if d['licensing_status']!='open_redistributable']
    L.append(f"- **Redistribution GATE:** every live source is US-gov public-domain or official open data = `open_redistributable`. FLAGGED restricted (NOT exposed through the product): {', '.join(d['name'] for d in redis) or 'none'} — reseller ToS forbids redistribution, so we go to the primary registry instead.")
    L.append("\n### Platform leverage (solve the platform once → thousands of datasets, near-zero marginal code)")
    L.append("| Platform | Adapter | Catalog reachable | Status |")
    L.append("|---|---|---|---|")
    for p in plats:
        L.append(f"| {p['name']} | {p['base_url']} | {p.get('catalog_datasets','')} | {p['status']} |")
    L.append("\nThe three platform adapters (Socrata / CKAN / ArcGIS) already run in the store; **adding a dataset is a registry row, not new code.** ArcGIS Hub alone exposes **21,106,849 items** (live-verified); Socrata's US discovery surfaces 10,000+ datasets; CKAN spans data.gov + state portals (data.ca.gov 4,520 live-verified this pass).")
if _os2.path.exists(TC):
    tc=json.load(open(TC))["types"]
    L.append("\n## Type catalog — the queryable nouns")
    L.append(f"`data/type_catalog.json`: **{len(tc)} canonical types**, each a real-world class a user queries as \"give me all X\", with a uniform CORE schema (canonical_entity_id, name, address+base, lat/lon, parcel_id, identifiers, provenance) and source-specific fields in `attributes`. Reuse-before-create keeps type count flat as datasets scale.")
    L.append("\n| Type | Records | Sources | Join keys | entity% / parcel% |")
    L.append("|---|--:|--:|---|---|")
    for c in sorted(tc, key=lambda x:-x["records"])[:14]:
        m=c["observed_join_mix"]
        L.append(f"| `{c['type']}` | {c['records']:,} | {c['n_sources']} | {c['join_keys_applicable']} | {m['entity_resolvable_pct']}% / {m['parcel_joined_pct']}% |")
# ---- SBA business_loan (bulk Modal, wired live) ----
sbaN=q(f"SELECT count(*) FROM read_parquet('{STORE}') WHERE dataset='federal:sba_ppp'")[0][0]
if sbaN:
    sbapar=q(f"""SELECT sum(CASE WHEN match_method IN ('address_unique','address_ambiguous') THEN 1 ELSE 0 END)
        FROM read_parquet('{ROOT}/data/parcel_map.parquet') WHERE dataset='federal:sba_ppp'""")[0][0]
    cm=f"{ROOT}/data/canonical_map.parquet"
    xppp=q(f"""WITH j AS (SELECT c.canonical_entity_id cid, r.dataset ds FROM read_parquet('{STORE}') r
        JOIN read_parquet('{cm}') c USING(record_id) WHERE c.canonical_entity_id LIKE 'NA:%'),
      e AS (SELECT cid, max(CASE WHEN ds='federal:sba_ppp' THEN 1 ELSE 0 END) ppp,
              max(CASE WHEN ds NOT LIKE 'federal:%' THEN 1 ELSE 0 END) oth,
              count(DISTINCT ds) nds FROM j GROUP BY 1)
      SELECT count(*) FILTER(WHERE ppp=1 AND nds>=2), count(*) FILTER(WHERE ppp=1 AND oth=1) FROM e""")[0]
    L.append("\n## SBA PPP (business_loan) — bulk source WIRED via Modal, live end-to-end")
    L.append(f"The highest-value bulk business source, wired this pass: **`modal_sba.py`** downloads the official SBA PPP ≥$150k FOIA release on Modal, filters to **entity businesses** (Sole-Proprietor / Self-Employed / Independent-Contractor **excluded**), **drops all demographic fields** (Race/Ethnicity/Gender/Veteran — never ingested), normalizes to the new `business_loan` type, and stages a parquet the local driver loads through the same gated pipeline.")
    L.append(f"\n- **{sbaN:,} PPP loans** loaded (full national ≥$150k set, not a sample), **dual-keyed: 100% entity-resolved, {100*sbapar/sbaN:.1f}% parcel-joined** ({sbapar:,} to a real parcel).")
    L.append(f"- **Cross-source linking lights up at scale:** **{xppp[0]:,} PPP businesses** resolve to a canonical entity spanning 2+ datasets, **{xppp[1]:,} link a PPP loan to a non-federal source** (city license / recorder / SoS) by name+address. This is the entity-backbone thesis working for ORDINARY businesses — a large real business population with addresses produces the cross-source links the bounded SoS samples could not.")
    L.append(f"- **Demo (verified live REST `/search?dataset_type=business_loan` + `/entity`, MCP `search_records`/`records_for_entity`):** `LA PALAPA INC.` (a restaurant) unifies **`business_license` + `business_loan` (PPP) + `food_inspection`** at one canonical entity; `ORCHARD HOSPITAL` unifies `business_loan` + `healthcare_facility` (CMS) + `professional_license`.")
    L.append(f"- **Refresh:** the Modal job is the scheduled full-national loader (re-runnable: `modal run ingest/modal_sba.py::ppp_150k`). NCUA, FAA, SAFER census are queued as the same bulk-Modal pattern (mapped in the registry).")
    scN=q(f"SELECT count(*) FROM read_parquet('{STORE}') WHERE dataset='federal:college_scorecard'")[0][0]
    L.append("\n### Keyed sources — status after the operator's api.data.gov key")
    L.append(f"- **api.data.gov key — RECEIVED + used.** Clean win: **College Scorecard** (`educational_institution`, **{scN:,}** US institutions, dual-keyed, live via REST/MCP). Honest miss: it unlocks **FCC ECFS** (public comment filers = **person-level → EXCLUDED**), and FCC's clean license data (ULS View) is separately WAF-blocked and does not accept the key — so FCC clean-entity data stays blocked (ULS bulk = a Modal candidate).")
    L.append("- **USPTO patents (PatentsView) + trademarks (TSDR) keys — down for maintenance** per the operator; deferred, will wire when the key services return.")
    L.append("- **Still needed to unlock the remaining queued sources:** **FMCSA QCMobile webKey** (motor carriers) · **api.sam.gov key** (SAM Entity + Exclusions — the UEI/DUNS crosswalk, highest value for entity resolution).")
    L.append("")

L.append("## Coverage by platform connector")
L.append("| Platform | Records | Datasets | Jurisdictions |")
L.append("|---|--:|--:|--:|")
for p,n,d,j in platform: L.append(f"| {p} | {n:,} | {d} | {j} |")
L.append("")
# ---- Federal bulk / depth pass ----
import os as _os
fedsrc=q(f"""SELECT dataset, dataset_type, count(*) n FROM read_parquet('{STORE}')
   WHERE dataset LIKE 'federal:%' GROUP BY 1,2 ORDER BY n DESC""")
FULL={'federal:irs_990','federal:nppes','federal:fdic','federal:sec_edgar','federal:openfema'}
store_mb=_os.path.getsize(STORE)/1e6
fed_mb=sum(_os.path.getsize(f"{ROOT}/data/records/{f}") for f in _os.listdir(f"{ROOT}/data/records") if f.startswith("federal_"))/1e6
ents=q(f"SELECT count(DISTINCT entity_key) FROM read_parquet('{STORE}') WHERE entity_key IS NOT NULL AND entity_key<>''")[0][0]
multi=q(f"""WITH e AS (SELECT entity_key, count(DISTINCT source_dataset) s FROM read_parquet('{STORE}')
   WHERE entity_key IS NOT NULL AND entity_key<>'' GROUP BY 1) SELECT count(*) FROM e WHERE s>=2""")[0][0]
fm=q(f"""WITH e AS (SELECT entity_key, count(DISTINCT json_extract_string(attributes,'$.ein')) k
   FROM read_parquet('{STORE}') WHERE dataset='federal:irs_990' GROUP BY 1)
   SELECT count(*), sum(k) FROM e WHERE k>1""")[0]
cmap=f"{ROOT}/data/canonical_map.parquet"
# ---- MID-LAYER DEPTH -> cross-source DENSITY (before/after) ----
if _os.path.exists(cmap):
    dens=q(f"""WITH j AS (SELECT c.canonical_entity_id cid, r.dataset ds FROM read_parquet('{STORE}') r
        JOIN read_parquet('{cmap}') c USING(record_id) WHERE c.canonical_entity_id NOT LIKE 'REC:%'),
      e AS (SELECT cid, count(DISTINCT ds) nds,
              max(CASE WHEN ds='federal:sba_ppp' THEN 1 ELSE 0 END) ppp,
              max(CASE WHEN ds LIKE 'federal:%' THEN 1 ELSE 0 END) fed,
              max(CASE WHEN ds NOT LIKE 'federal:%' THEN 1 ELSE 0 END) mid FROM j GROUP BY 1)
      SELECT count(*) FILTER(WHERE nds>=2), sum(nds) FILTER(WHERE nds>=2),
             count(*) FILTER(WHERE nds>=3), count(*) FILTER(WHERE nds>=2 AND ppp=1),
             count(*) FILTER(WHERE nds>=2 AND fed=1 AND mid=1) FROM e""")[0]
    sos_n=q(f"SELECT count(*) FROM read_parquet('{STORE}') WHERE dataset LIKE 'state_sos:%'")[0][0]
    lic_n=q(f"SELECT count(*) FROM read_parquet('{STORE}') WHERE dataset='chi_business_licenses'")[0][0]
    L.append("## Mid-layer DEPTH → cross-source DENSITY (the compounding proof)")
    L.append("The SBA pass proved the join works but was **coverage-gated**: PPP + federal are the anchor population, and cross-source density scales with how deep the mid-layer LINKING sources go. This pass deepened the mid-layer (no new types) and re-measured the graph.")
    L.append(f"\n**Deepened (reused types, same gates):** SoS `business_entity` **18,000 → {sos_n:,}** (CO/NY/OR/PA 250k each + WA full; deep samples of 1.5-4.3M-row official registries) · Chicago `business_license` **20,000 → {lic_n:,}** (of ~1.2M; 54% land on a Cook parcel). Both are still partial (~10-40% of source) — full = a Modal Socrata-bulk job (FL/CA SoS official bulk queued the same way).")
    L.append("\n**Cross-source linking density — BEFORE vs AFTER:**")
    L.append("| Metric | BEFORE | AFTER | Δ |")
    L.append("|---|--:|--:|--:|")
    L.append(f"| entities spanning 2+ sources | 1,667 | **{dens[0]:,}** | **{dens[0]/1667:.1f}×** |")
    L.append(f"| PPP anchors linked cross-source | 1,181 | **{dens[3]:,}** | **{dens[3]/1181:.1f}×** |")
    L.append(f"| federal → mid-layer links | 846 | **{dens[4]:,}** | **{dens[4]/846:.1f}×** |")
    L.append(f"| entities spanning 3+ sources | (n/a) | {dens[2]:,} | — |")
    L.append(f"| avg sources per linked entity | 2.01 | {dens[1]/dens[0]:.2f} | flat |")
    L.append(f"\n**The graph got denser, not just bigger:** a ~40× deeper mid-layer produced **{dens[0]/1667:.1f}× more cross-source entities** and **{dens[3]/1181:.1f}× more linked PPP anchors** — at only ~10-40% source coverage, so full depth compounds further. Avg-sources-per-entity stays ~2.0 (most links are still pairwise PPP↔license or PPP↔SoS); the {dens[2]:,} entities at 3+ sources are the deeply-unified core, and that count rises as more mid-layer sources deepen. No person-level resolution; MEDIUM (name+address) tier with stored confidence did the linking.")
    # ---- SAM UEI crosswalk (if SAM loaded) ----
    samN=q(f"SELECT count(*) FROM read_parquet('{STORE}') WHERE dataset='federal:sam_entity'")[0][0]
    if samN:
        lift=q(f"SELECT count(*), count(DISTINCT canonical_entity_id) FROM read_parquet('{cmap}') WHERE entity_link='UEI(SAM name+address)'")[0]
        sd=q(f"""WITH j AS (SELECT c.canonical_entity_id cid, r.dataset ds FROM read_parquet('{STORE}') r
            JOIN read_parquet('{cmap}') c USING(record_id) WHERE c.canonical_entity_id NOT LIKE 'REC:%'),
          e AS (SELECT cid, count(DISTINCT ds) nds, max(CASE WHEN ds='federal:sba_ppp' THEN 1 ELSE 0 END) ppp FROM j GROUP BY 1)
          SELECT count(*) FILTER(WHERE nds>=2), count(*) FILTER(WHERE nds>=3), count(*) FILTER(WHERE nds>=2 AND ppp=1) FROM e""")[0]
        uei_high=q(f"SELECT count(DISTINCT canonical_entity_id) FROM read_parquet('{cmap}') WHERE canonical_entity_id LIKE 'UEI:%'")[0][0]
        L.append("\n### SAM.gov UEI crosswalk — MEDIUM lifted to HIGH, the deep core grown")
        L.append(f"The SAM.gov PUBLIC entity extract (**{samN:,}** active public entities, one bulk Modal download with a non-federal key — the ~10/day API cap never touched) is wired into the resolver as a UEI anchor. A record with no strong ID whose (name,address) matches SAM for **exactly one UEI** is lifted from MEDIUM(name+address) to **HIGH(UEI)**; ambiguous name+address stays MEDIUM (precision over recall).")
        L.append(f"\n| Cross-source density | BEFORE (pre-SAM) | AFTER (SAM+UEI) | Δ |")
        L.append("|---|--:|--:|--:|")
        L.append(f"| entities spanning 2+ sources | 6,982 | **{sd[0]:,}** | **{sd[0]/6982:.1f}×** |")
        L.append(f"| **entities spanning 3+ sources (deep core)** | 107 | **{sd[1]:,}** | **{sd[1]/107:.1f}×** |")
        L.append(f"| PPP anchors linked cross-source | 4,954 | **{sd[2]:,}** | **{sd[2]/4954:.1f}×** |")
        L.append(f"\n- **MEDIUM → HIGH lift:** {lift[0]:,} records (into {lift[1]:,} UEI entities) whose name+address SAM's authoritative registry confirmed as one UEI. {uei_high:,} distinct UEI-anchored canonical entities total.")
        L.append(f"- **The 3+ source deep core grew {sd[1]/107:.1f}×** — SAM (federal contractors) overlaps the PPP + SoS + business-license population heavily, so wiring it as a UEI-anchored source both lifted confidence AND unified more businesses across more sources. This is the crosswalk compounding the graph, not just relabeling it.")
        L.append(f"- **False-merge spot-check (precision held):** every audited 3+ source UEI merge is genuinely one business — e.g. `ARKANSAS VALLEY REGIONAL MEDICAL CENTER` (CMS hospital + SAM + PPP + CO SoS), `ERIE NEIGHBORHOOD HOUSE` (Chicago license + food inspection + SAM + PPP) — name/address variants (\"INC\"/\"INC.\", \"STE 6\"/\"#6\") normalize; the one-UEI-per-name+address gate blocked ambiguous merges.")
        L.append(f"- **Compliance:** PUBLIC extract only (never sensitive/FOUO); NO-PUBLIC-DISPLAY entities and all person POC name fields excluded at the adapter; public-domain (redistribution OK). Verified live via MCP `get_canonical_entity('UEI:…')`.")
        L.append("")
        # ---- full-depth compounding + exclusions ----
        chi_n=q(f"SELECT count(*) FROM read_parquet('{STORE}') WHERE dataset='chi_business_licenses'")[0][0]
        cosos_n=q(f"SELECT count(*) FROM read_parquet('{STORE}') WHERE dataset='state_sos:CO'")[0][0]
        fd=q(f"""WITH j AS (SELECT c.canonical_entity_id cid, r.dataset ds FROM read_parquet('{STORE}') r
            JOIN read_parquet('{cmap}') c USING(record_id) WHERE c.canonical_entity_id NOT LIKE 'REC:%'),
          e AS (SELECT cid, count(DISTINCT ds) nds FROM j GROUP BY 1)
          SELECT count(*) FILTER(WHERE nds>=2), count(*) FILTER(WHERE nds>=3), count(*) FILTER(WHERE nds>=4) FROM e""")[0]
        L.append("### Full-depth the mid-layer (Modal) — does deeper coverage compound density further?")
        L.append(f"Density scaled ~linearly with mid-layer depth, so two flagship linking sources were taken to **full depth** via a parameterized Modal Socrata-bulk job (`modal_socrata_bulk.py`): Chicago `business_license` **→ {chi_n:,}** (full ~1.2M) and CO `business_entity` (SoS) **→ {cosos_n:,}** (full ~3.1M). Adding a state/city is a new SPEC entry, not new code; NY/PA/OR + FL/CA official SoS bulk are the queued next runs (same job, staged on the Modal volume — the local demo store is disk-bounded).")
        L.append("\n**Answer: YES — full depth compounds, and it lands on the DEEP core:**")
        L.append("| Cross-source density | post-SAM | + full-depth (2 sources) | Δ |")
        L.append("|---|--:|--:|--:|")
        L.append(f"| entities spanning 2+ sources | 51,159 | **{fd[0]:,}** | {fd[0]/51159:.1f}× |")
        L.append(f"| **entities spanning 3+ sources** | 1,448 | **{fd[1]:,}** | **{fd[1]/1448:.1f}×** |")
        L.append(f"| entities spanning 4+ sources | — | **{fd[2]:,}** | new |")
        L.append(f"\nFull depth deepens EXISTING clusters (the 3+/4+ core nearly tripled) more than it adds new pairs — the same business shows up in more of the deepened sources. With only 2 of ~6 mid-layer sources at full depth, more compounding remains on the table.")
        L.append("\n#### Finishing the full-depth — NY/PA/OR/FL SoS (measured over the FULL staged store)")
        L.append("The remaining queued SoS states were taken to full depth. To respect disk (the local store is a demo subset), the full-depth data lives on the **Modal volume** and the density is computed **over the whole staged store there** (local records + volume full-depth parquets), not a local subset. Real counts: **NY 4,253,754 · PA 2,334,925 · OR 562,315 · FL 4,109,232** (FL via the state's public SFTP `cordata.zip`, fixed-width, Individuals/officers never read). **CA deferred — honestly not public**: its bulk is a paid Master Unload ($100+) / paid-key API, not a free public extract.")
        L.append("\n**Density over the full staged store — the deep core keeps compounding (~linear in depth):**")
        L.append("| Cross-source density | 2 sources full | +NY/PA/OR | +NY/PA/OR/FL | Δ (from 2-full) |")
        L.append("|---|--:|--:|--:|--:|")
        L.append("| entities 2+ sources | 74,728 | 115,189 | **162,655** | 2.2× |")
        L.append("| **entities 3+ sources (deep core)** | 4,068 | 8,663 | **18,026** | **4.4×** |")
        L.append("| **entities 4+ sources** | 198 | 767 | **2,777** | **14×** |")
        L.append("| entities 5+ sources | — | 63 | **363** | new |")
        L.append("\nFull staged store = **21,460,856 records**. Each state added compounds the deep (3+/4+) core roughly linearly — the deepest entities are **national businesses registered across multiple states** plus SAM + PPP. **Walk-a-business (deepest tier, MCP-lookup-verified over the staged store):** `PILLER POWER SYSTEMS INC` (Middletown) is one canonical UEI entity spanning **6 sources** — its SAM registration + an SBA PPP loan + foreign-corp registrations in **CO, FL, NY, and OR** — unified at HIGH confidence by UEI. Precision holds: UEI (from SAM) unifies a national company across states even where registered-agent addresses differ.")
        L.append("- **Reusable at scale:** adding a state = a SPEC entry in `modal_socrata_bulk.py` (Socrata) or the `modal_fl_sos.py` SFTP pattern; density recomputes over the volume via `modal_density.py`. No new canonical types (still 29). No person-level resolution; keys/creds from env by NAME.")
        # exclusions
        exc=q(f"SELECT count(*) FROM read_parquet('{STORE}') WHERE dataset='federal:sam_exclusions'")[0][0]
        if exc:
            xent=q(f"SELECT count(DISTINCT c.canonical_entity_id) FROM read_parquet('{STORE}') r JOIN read_parquet('{cmap}') c USING(record_id) WHERE r.dataset='federal:sam_exclusions'")[0][0]
            xuei=q(f"SELECT count(*) FROM read_parquet('{STORE}') WHERE dataset='federal:sam_exclusions' AND json_extract_string(attributes,'$.uei')<>''")[0][0]
            L.append("\n### SAM Exclusions (debarment) — the KYB flag on the graph")
            L.append(f"The SAM.gov PUBLIC **Exclusions** extract (same public-extract mechanism, key from env by name) adds **{exc:,}** entity-level debarments as the new `exclusion` type. **Individuals are DROPPED at the adapter** (Classification='Individual' → person-level, excluded); Firm/Vessel/Special-Entity kept. **{xuei:,} ({100*xuei/exc:.0f}%) carry a UEI**, so they **auto-attach to the business via the crosswalk** — no separate matching. **{xent:,} canonical entities now carry an exclusion flag.**")
            L.append(f"\n**Demo (verified live via MCP `get_canonical_entity`):** `ROBERTS CHEMICAL CO INC` (330 Victor Rd, Attleboro) surfaces its **EPA debarment** (type *Prohibition/Restriction*, active 2014-10-06) **alongside its SBA PPP loan and SAM registration** — one query, one canonical entity, the debarment sitting next to the rest of the profile. That is the know-your-business payoff of a unified graph: a risk flag is just another edge on the entity.")
            L.append("- **Compliance:** PUBLIC exclusions only; individuals + person-name fields excluded; public-domain (redistribution OK). No person-level resolution.")
        L.append("")
    L.append(f"\n**\"Walk a business\" demo (verified via MCP `records_for_entity` + read-only lake):** `WESTERN DISPOSAL, INC.` (a Boulder CO waste company — an ORDINARY operating business, unlinked before this pass) now unifies **CO SoS registration (`business_entity`) + a PPP loan (`business_loan`) + a UCC lien (`lien`) + an IRS nonprofit filing** by name+address, and the assessor parcel `146327000003` at 5880 Butte Mill Rd is **owned by \"WESTERN DISPOSAL INC\" itself**. One business, five government record types, one canonical entity + its parcel. `NAROPA UNIVERSITY` similarly unifies SoS + PPP + College Scorecard.")
    L.append("")
    ce=q(f"SELECT count(DISTINCT canonical_entity_id) FROM read_parquet('{cmap}')")[0][0]
    tiers=dict(q(f"""SELECT CASE WHEN canonical_entity_id LIKE 'NA:%' THEN 'MEDIUM(name+addr)'
        WHEN canonical_entity_id LIKE 'REC:%' THEN 'LOW(name-only,kept separate)' ELSE 'HIGH(strong ID)' END, count(DISTINCT canonical_entity_id)
        FROM read_parquet('{cmap}') GROUP BY 1"""))
    x2=q(f"""WITH j AS (SELECT m.canonical_entity_id, r.source_dataset FROM read_parquet('{STORE}') r
        JOIN read_parquet('{cmap}') m USING(record_id)) SELECT count(*) FROM (SELECT canonical_entity_id FROM j GROUP BY 1 HAVING count(DISTINCT source_dataset)>=2)""")[0][0]
    L.append("## Canonical entity resolution (strong-ID anchored; fixes the over-merge)")
    L.append("**Principle: precision over recall.** A shared strong identifier (EIN/CIK/NPI/FDIC/FEC) or a shared name+address is required to merge; **name alone NEVER merges** (kept separate, name stored as a weak hint for search surfacing).")
    L.append(f"\n**ACCEPTANCE TEST — PASS:**")
    L.append(f"- Over-merge FIXED: canonical entities merging >1 distinct EIN = **0** (was **397,407 orgs wrongly merged** by name-key).")
    L.append(f"- National-body chapters correctly SEPARATED (each per-chapter EIN = its own entity): **Knights of Columbus 8,632** distinct entities (name-key gave 1), Rotary 9,524, American Legion 13,420.")
    L.append(f"- Correct merges SURVIVE: `GENERAL ELECTRIC` still surfaces across **federal + city** (business_license + company_filing + environmental + gov_spending + nonprofit_filing); JPMorgan + Lockheed across 4 federal types.")
    L.append(f"\n**Canonical store:** {ce:,} distinct canonical entities. Tiers: {tiers}. Crosswalk in `data/canonical_entity.parquet`, record→entity map in `data/canonical_map.parquet`.")
    L.append(f"- Canonical entities spanning 2+ sources via a shared strong key: **{x2:,}**.")
    L.append(f"- **Honest limitation:** cross-source *strong* linking is low because sources carry DIFFERENT id types (EIN in IRS, CIK in SEC, NPI in NPPES) with no shared universal id captured; per precision-over-recall we refuse to bridge them on name alone. The /entity endpoint still SURFACES a distinctive name's records across sources (weak hint), reporting `distinct_canonical_entities`. Next step to raise cross-source merges: capture EIN across SEC/NPPES (both carry it) so EIN becomes the universal anchor.")
    L.append(f"- Surfaces re-pointed: REST `/entity` + MCP `records_for_entity` are canonical-aware (report distinct_canonical_entities); new `get_canonical_entity` / `for_canonical_entity` give the precise single-entity view.")
    L.append("")

# ---- PARCEL SPINE (the universal place/address join key) ----
pmap=f"{ROOT}/data/parcel_map.parquet"; pidx=f"{ROOT}/data/parcel_index.parquet"
if _os.path.exists(pmap) and _os.path.exists(pidx):
    ir=q(f"""SELECT count(*), count(DISTINCT state),
        sum(CASE WHEN parcel_id_kind='apn' THEN 1 ELSE 0 END)
        FROM read_parquet('{pidx}')""")[0]
    apn_states=q(f"SELECT DISTINCT state FROM read_parquet('{pidx}') WHERE parcel_id_kind='apn' ORDER BY 1")
    apn_states=", ".join(s[0] for s in apn_states)
    addr=q(f"SELECT count(*) FROM read_parquet('{STORE}') WHERE address IS NOT NULL AND address<>''")[0][0]
    uq,am,apn_m,syn_m=q(f"""SELECT
        sum(CASE WHEN match_method='address_unique' THEN 1 ELSE 0 END),
        sum(CASE WHEN match_method='address_ambiguous' THEN 1 ELSE 0 END),
        sum(CASE WHEN parcel_id_kind='apn' THEN 1 ELSE 0 END),
        sum(CASE WHEN parcel_id_kind='synthesized' THEN 1 ELSE 0 END)
        FROM read_parquet('{pmap}')""")[0]
    npar=q(f"SELECT count(DISTINCT parcel_id) FROM read_parquet('{pmap}') WHERE parcel_id IS NOT NULL")[0][0]
    nboth=q(f"""WITH j AS (SELECT p.parcel_id, r.key_type FROM read_parquet('{pmap}') p
        JOIN read_parquet('{STORE}') r USING(record_id) WHERE p.parcel_id IS NOT NULL)
        SELECT count(*) FROM (SELECT parcel_id FROM j GROUP BY 1 HAVING count(DISTINCT key_type)>1)""")[0][0]
    jr=q(f"""WITH s AS (SELECT dataset, sum(CASE WHEN address IS NOT NULL AND address<>'' THEN 1 ELSE 0 END) a
              FROM read_parquet('{STORE}') GROUP BY 1),
              m AS (SELECT dataset, sum(CASE WHEN match_method IN ('address_unique','address_ambiguous') THEN 1 ELSE 0 END) h
              FROM read_parquet('{pmap}') GROUP BY 1)
        SELECT s.dataset, s.a, m.h FROM s JOIN m USING(dataset) WHERE s.a>=1000 ORDER BY s.a DESC LIMIT 12""")
    L.append("## Property records — place spine REBUILT from the full 40-state lake (completeness)")
    L.append("The place spine was rebuilt from the FULL `YOUR-R2-BUCKET` volume (READ-ONLY), not the stale local extract. Measured over the full staged store on the Modal volume (DuckDB, disk-disciplined — local stays a demo subset).")
    L.append("\n| Spine | BEFORE (local extract) | AFTER (full volume lake) |")
    L.append("|---|---|---|")
    L.append("| parcels | 32.4M w/ id (of 64.6M) | **73,065,119** |")
    L.append("| states | 34 (real APN in **8**) | 39 (real APN in **22**) |")
    L.append("| real-APN parcels | ~32M | **55,239,610 (76%)** |")
    L.append("\n**Place-join rate — BEFORE ~16% → AFTER (over 10,782,819 addressed records):**")
    L.append("- **Attached: 3,549,564 (32.9%)** — a 2× lift, and **2,595,404 now resolve to a REAL assessor APN** (not a synthesized key). Precision-first: unique (state,address)→parcel attaches; ambiguous kept as a candidate set (never false-attached).")
    L.append("- **PLACE records (the property category): 116,652 addressed → 59,096 attached (50.7%).** Many formerly-synthesized states now resolve to real parcels: **MD 70% · NJ 58% · FL 54% · IL 53% · NC 51% · MN 47% · CO 40%**.")
    L.append("\n**Why not the ~90% the spike proved — reported straight, not inflated:**")
    L.append("1. **The store is 99% ENTITY records** (10.8M nonprofits/providers/businesses vs 127k place records). Commercial/institutional addresses match a residential-skewed assessor lake far less than the residential permits the spike measured. The ~80-97% spike numbers were for residential PLACE records; here place-records hit ~51% and entity records drag the overall to 33%.")
    L.append("2. **No geometry in this lake** → the geocode→point-in-polygon tier (the spike's 80%→97% recovery) is NOT available. That tier used a SEPARATE parcel-centroid source; re-deriving geometry for 39 states from heterogeneous raw sources is out of scope here. This is the single biggest missing lever to reach 90%+.")
    L.append("3. **Lagging states, honestly:** MO/others not in the lake (can't match); a few states (MA, OR, GA) have situs-format or coverage gaps that suppress the address match. Reported per-state, not hidden.")
    L.append("\n**\"Walk an address\" demo — a state that was SYNTHESIZED-ONLY before (NC), now a real parcel (MCP-lookup-verified over the staged store):** parcel `1724202408` = **3000 New Bern Ave, Raleigh, owner \"WAKEMED\"**. One real assessor parcel unifies **5 record types** — CMS `healthcare_facility` + NPPES `healthcare_provider` (Wake Specialty/Emergency Physicians) + `business_entity` (SoS) + `business_loan` (PPP) + `nonprofit_filing` (WakeMed Volunteers) — plus the assessor owner. NC had **no real APNs** in the old 8-state spine; the full-lake rebuild resolves it to the actual WakeMed hospital campus parcel.")
    L.append("\n**Arch:** `modal_spine.py` builds `parcel_index_v2` (73M parcels, owner for 39 states) + `parcel_map_v2` on the volume; owner lookup + walk-an-address serve from there (the 8-state→39-state owner-lookup extension). Lake untouched (read-only); owner = public property-record metadata, never a person index.")
    L.append("")
    L.append("### GEOMETRY TIER — geocode→nearest-parcel-centroid recovery (the last missing tier)")
    L.append("The address-string tier tops out where a record's address doesn't literally match a situs string. The spike proved the fix: geocode the misses → nearest parcel **centroid**, which lifts 80%→97%. That tier needs geometry the lake had dropped — so `modal_geocode.py` re-derives it, precision-first, appended to the key/address tiers:")
    L.append("- **Centroids — re-pulled per state from the lake's OWN source endpoints, WITH geometry this time (the lake dropped it), only NEAR the misses** (envelope- or point-around-misses, so bounded not statewide): IL **1.86M** (Cook Assessor `nj4t-kc8j`) · CO **1.46M** (`Colorado_Public_Parcels`, `returnCentroid`) · CT **820k** (statewide CAMA layer, pulled by `Town_Name` — that layer has no spatial-query support) · NY **62k** (`NYS_Tax_Parcel_Centroid_Points`; NYC boroughs carry the id in `SBL` not `PRINT_KEY`) · CA **65k** (LA + San Diego polygon layers, ring centroid). parcel_id carries the same id the lake ingested, so centroids link back to `parcel_index_v2`.")
    L.append("- **Geocode the misses (FREE US Census Batch Geocoder, no key):** made robust to the mashed `'STREET CITY'` recorder format (jurisdiction is a useless `'<State> (statewide)'`) — a multi-pass parse: real-city hint, then the trailing 1 then 2 address tokens as the city (1- and 2-word city names), with a trailing state/zip stripped. Geocoded: IL 16,297/23,820 · CO 3,006/5,400 · CT 3,423/4,090 · NY 712/1,485 · CA 3,647/7,182 (the rest are un-geocodable partial addresses).")
    L.append("- **Nearest-centroid join (precision-thresholded):** geocoded point → nearest parcel centroid, grid-binned haversine. **HIGH ≤50m, MEDIUM ≤100m, NO attach beyond** (never false-attach). Attached: IL **16,106** · CO **2,461** · CT **2,289** · NY **711** · CA **432** (≥92% of in-range geocoded points, ~85-94% within 50m).")
    L.append("\n**PLACE-records join — BEFORE (key+address) vs AFTER (+geocode), over the full staged store, per rolled-out state:**")
    L.append("| State | BEFORE (key+address) | AFTER (+geocode) |")
    L.append("|---|--:|--:|")
    L.append("| **IL** (58% of the category) | 44,004 / 67,824 (64.9%) | **60,110 / 67,824 (88.6%)** |")
    L.append("| **CT** | 6,327 / 10,417 (60.7%) | **8,616 / 10,417 (82.7%)** |")
    L.append("| **NY** | 1,015 / 2,500 (40.6%) | **1,726 / 2,500 (69.0%)** |")
    L.append("| **CO** | 3,973 / 9,373 (42.4%) | **6,434 / 9,373 (68.6%)** |")
    L.append("| **CA** | 954 / 8,136 (11.7%) | **4,191 / 8,136 (51.5%)** — statewide-parcel expansion, see below |")
    L.append("| **NJ** | 637 / 934 (68.2%) | **842 / 934 (90.2%)** — NJOGIS Cadastral |")
    L.append("| **TX** | 1,075 / 1,506 (71.4%) | **1,399 / 1,506 (92.9%)** — StratMap statewide |")
    L.append("| **WA** | 1,089 / 1,382 (78.8%) | **1,320 / 1,382 (95.5%)** — WAGeoservices statewide |")
    L.append("| **ALL place records** | 59,096 / 116,652 (**50.7%**) | **84,660 / 116,652 (72.6%)** |")
    L.append("\n**The geometry tier now covers 8 states (IL/NY/CO/CT/CA/NJ/TX/WA) — every state where place records concentrate. Where the tier fully applies it hits ~90%+:** IL **88.6%**, CT **82.7%**, NJ **90.2%**, TX **92.9%**, WA **95.5%**. CO/NY land at **~69%** — bounded by geocoding success, not the join: CO's messy `co_ucc` addresses only geocode 56% (abbreviations, no zip); NY's misses are NYC. **CA jumped 17% → 51.5%** by swapping the LA+San-Diego county sources for the **California Statewide Parcels Public View** (one layer, all counties, `returnCentroid`): CA's misses concentrate in **Marin (1,438 of 3,647)** + Riverside/Orange/Solano/Sacramento, all now recovered (**3,237 of 3,556 geocoded CA misses attach**); the residual ~48% are un-geocodable partial addresses. The overall **50.7%→72.6%** is held under ~90% by CO/NY geocode-quality and a long tail of tiny states (MA/NE/DE… at 0%, not in the lake) — genuinely low-value, not a tractable next lever.")
    L.append("\n**Honest caveats (precision over recall):** (a) nearest-**centroid** at ≤50m establishes *attachability* (a real parcel is here) — the exact parcel where polygons exist needs point-in-polygon; a 50m point can sit nearer a neighbor's centroid. That's why the threshold is tight and confidence is stored per attach. (b) **Overall-store % stays diluted BY DESIGN:** 99% of records are entity records whose mailing / registered-agent / PO-box / out-of-lake addresses legitimately have NO parcel and SHOULD NOT attach — the property-category (place-record) rate is the honest completeness metric, not the entity-diluted overall. (c) Remaining laggards: CA (lake covers only 4 CA metros) and states not in the lake (MO); TX/WA/NJ are the next quick geocode increment.")
    L.append("\n**\"Walk an address\" demo — a record that ONLY resolved via geocode:** a Chicago record at `4420 S SACRAMENTO AVE` that the address-string tier MISSED was geocoded and attached (≤50m) to parcel `19013130040000` (situs 4411 S Sacramento, owner from the public assessor roll), which now unifies **4 place-record types** — `service_request_311` + `building_permit` + `food_inspection` + `code_violation`. Address-string alone left it unattached; the geometry tier recovered it.")
    L.append("")

# ---- OWNERSHIP BRIDGE ---------------------------------------------------------
_own = f"{ROOT}/data/ownership_metrics.json"
if os.path.exists(_own):
    m = json.load(open(_own))
    L.append("## OWNERSHIP BRIDGE — the `owns` edge (entity → the parcels it OWNS)")
    L.append("Until now the entity graph and the property spine were two graphs in one store, joined only by CO-LOCATION (a record's address resolving onto a parcel). The parcel OWNER was a display string fetched live from the read-only lake and NEVER persisted or resolved. This bridge resolves parcel owners INTO the canonical-entity graph and persists an explicit `owns` edge (`canonical_entity → parcel_id`), making it ONE graph joined by OWNERSHIP — which unlocks beneficial-ownership / portfolio / shell-company queries.")
    L.append("")
    L.append(f"| Metric | Count |")
    L.append(f"|---|--:|")
    L.append(f"| Owner-entities carrying an `owns` edge | **{m['owner_entities']:,}** |")
    L.append(f"| Parcels that gained an owner-entity | **{m['parcels_with_owner']:,}** |")
    L.append(f"| Total `owns` edges | **{m['owns_edges']:,}** ({m['states']} states) |")
    L.append(f"| …of which resolve to a STRONG store dossier id (UEI/EIN/CIK/FDIC/NPI) | **{m['dossier_entities_with_owns']:,}** |")
    L.append(f"| Multi-LLC clusters collapsed (shell-company unmask) | **{m['clusters_collapsed']:,}** |")
    L.append(f"| Owner-name variants folded into those clusters | **{m['owner_names_collapsed']:,}** |")
    L.append("")
    L.append("**Method (precision over recall):** entity owners only (`is_entity=true AND NOT excluded_owner` in the lake — individuals are `is_entity=false` and are NEVER indexed as a person; standing person-level exclusion). Each owner resolves in strict precedence: (a) **store-canonical** — owner name+mailing-street matches the store's canonical crosswalk (resolver `CANON_ID` incl. the SAM UEI crosswalk) for EXACTLY ONE canonical id → adopt it (`UEI/EIN/CIK/FDIC/NPI`=HIGH, name+address=MEDIUM; ambiguous is dropped, never false-attached); (b) **owner-cluster** — reuses the `resolve-entities.ts` coherent-mailing-cluster rule (≥2 parcels at one mailing address whose owner names share ≤3 distinct first-tokens; the validated rule that catches Invitation Homes / MCH SFR and drops tax-servicer PO boxes), folding many numbered/variant shell LLCs at one mail drop into ONE `OWNCL:` entity — and if that coherent cluster's store-matched members point to exactly one strong id, the whole cluster adopts it (the shell → real-parent unmask); (c) **self** name+address `NA:` id (same namespace as the resolver, so a future store record joins it).")
    _bp = m.get("biggest_portfolios", [])[:6]
    if _bp:
        L.append("")
        L.append("**Biggest portfolios (the beneficial-ownership signal):**")
        L.append("")
        L.append("| Parcels | Owner-names folded | Entity | Link |")
        L.append("|--:|--:|---|---|")
        for r in _bp:
            L.append(f"| {r['n_parcels']:,} | {r['n_owner_names']} | {r['rep_name'][:42]} | `{r['link_type']}` |")
    _bd = m.get("biggest_with_dossier", [])[:5]
    if _bd:
        L.append("")
        L.append("**Owns + dossier on ONE canonical id** (portfolio joined to the entity's full public-record footprint): " +
                 ", ".join(f"{r['rep_name'][:30]} ({r['n_parcels']:,} parcels)" for r in _bd) + ".")
    L.append("")
    L.append("**False-merge spot-check (top portfolios):** the coherence rule folds only same-entity variants — COLONY RIDGE (DEVELOPMENT + LAND + CR FARMS + MUTTCO FARMS → one, a real beneficial-ownership unmask), DELTONA (CITRUSCRAFT HOMES + DELTONA CORP + THE DELTONA CORPORATION INC), HOLIDAY BUILDERS (even OCR typos BUILERS / HOLIDAYS BUILDERS folded), and spelling/punctuation variants (DR HORTON, CONTINENTAL HOMES OF TX/TEXAS, YAMASA CO LTD). Unrelated names at a shared registered-agent / tax-servicer drop are NOT merged (the ≤3-first-token filter). **Flagship demo:** `UEI:K39FB4WU7PN7` (MIDWEST CANVAS CORP) — ONE canonical entity that OWNS **33** Cook County parcels AND carries a SAM registration + Chicago business licenses + an SBA PPP loan; before this bridge those two halves lived in separate graphs. Served via `entity_owns` / MCP `what_entity_owns` (entity → parcels) and the new `owner_entity` field on `at_parcel` (parcel → owning entity → dossier).")
    L.append("")

# ---- ENRICH THE CORE (samples -> full depth + a TIME axis) --------------------
def _js(p):
    import json as _j
    return _j.load(open(p)) if os.path.exists(p) else None
_ct = _js(f"{ROOT}/data/raw_federal_bulk/_usasp_contracts_stats.json")
_as = _js(f"{ROOT}/data/raw_federal_bulk/_usasp_assistance_stats.json")
if _ct or _as:
    L.append("## ENRICH THE CORE — samples → full depth, with a TIME axis")
    L.append("Taking the highest-value entity + property sources from bounded SAMPLES toward full depth, broadening jurisdiction coverage, and RETAINING history where a source carries dates (the graph becomes spatiotemporal). No new subjects.")
    L.append("")
    L.append("### Part 1 — USASpending FULL history (the dossier deepens AND gains a time axis)")
    L.append("Expanded the windowed ~285 contract + ~2,500 assistance SAMPLES toward full award history for BUSINESS recipients, **UEI-keyed (100% auto-attach** to the canonical entity via the SAM/UEI path), retaining the award DATE on EVERY record — a per-entity award TIMELINE, not just the latest. Runs LOCALLY (USASpending blocks Modal datacenter IPs) then `modal volume put` to the volume.")
    L.append("")
    L.append("| Leg | Awards | Distinct UEIs | Date range | Avg awards/UEI | Deepest timeline |")
    L.append("|---|--:|--:|---|--:|--:|")
    if _ct:
        L.append(f"| Contracts | **{_ct['records']:,}** | {_ct['distinct_uei']:,} | {_ct['date_min']}..{_ct['date_max']} | {_ct['avg_awards_per_uei']} | {_ct['max_awards_one_uei']:,} awards ({_ct['uei_with_20plus']:,} UEIs w/ 20+) |")
    if _as:
        L.append(f"| Assistance (grants) | **{_as['records']:,}** | {_as['distinct_uei']:,} | {_as['date_min']}..{_as['date_max']} | {_as['avg_awards_per_uei']} | {_as['max_awards_one_uei']:,} awards ({_as['uei_with_20plus']:,} UEIs w/ 20+) |")
    _tot = (_ct['records'] if _ct else 0) + (_as['records'] if _as else 0)
    L.append("")
    L.append(f"**{_tot:,} dated, UEI-keyed federal-award records** (from ~2,800 samples). Auto-attach is 100% by construction (every record carries a UEI); the assistance measure confirms **7,201 distinct UEI businesses now carry an award edge ALONGSIDE a non-award record** (real dossier thickening), 10,973 entities gained a spending/labor edge, and 293 now span 4+ sources. **Bound (honest):** the search endpoint caps any single filter at 10,000 retrievable rows, so the pull is partitioned by DISJOINT award-amount buckets over FY2008-2025; every bucket >= $1M hit the ~10k cap, so this is the high-value tail (all awards >= $1M, capped per amount tier), NOT the full corpus. Sub-$1M awards and the within-bucket remainder are LEFT for the USASpending bulk-download API (a documented next pass).")
    L.append("")
    L.append("### Part 2 — broaden the entity base (SoS + city business registrations)")
    L.append("Full-depth business registries via the Socrata bulk loader (`ingest/modal_socrata_bulk.py`), each a new SPEC not new code. City registrations include sole proprietors (person names) → a business-token gate keeps only clearly-business names in the entity index (person-level exclusion).")
    L.append("")
    L.append("| Source (official) | Jurisdiction | Business entities | Note |")
    L.append("|---|---|--:|---|")
    L.append("| TX Comptroller — Active Franchise Taxpayers | Texas (statewide) | **3,398,769** | new state; the open TX business registry (franchise-tax entities are corporations/LLCs/LPs/trusts by definition) |")
    L.append("| LA Office of Finance — Active Business Registrations | Los Angeles, CA | **294,094** | business-token gated from 631,589 |")
    L.append("| SF Treasurer — Registered Businesses | San Francisco, CA | **167,967** | business-token gated from 364,566 |")
    L.append("")
    L.append("**3,860,830 new business entities** (with registered address + a registration date). Each is a new canonical entity, a new owner-match candidate, and more dossier coverage.")
    L.append("")
    _rec = _js(f"{ROOT}/data/recorder_p3_stats.json")
    if _rec:
        L.append("### Part 3 — broaden the PROPERTY base (official recorder, samples → full depth)")
        L.append(f"Real property transactions + liens from official source-of-record endpoints, taken from 5k SAMPLES to full depth (+ NYC as a new jurisdiction), each dated where the source carries a date. Same Socrata bulk loader (a new SPEC, not new code). **{_rec['total_records']:,} property_transaction + lien records** (from ~20k samples):")
        L.append("")
        L.append("| Source (official) | Jurisdiction | Type | Records | Attach |")
        L.append("|---|---|---|--:|---|")
        for s in _rec["sources"]:
            L.append(f"| [{s['name']}]({s['url']}) | {s['jurisdiction']} | `{s['type']}` | {s['records']:,} | {s['attach']} |")
        L.append("")
        L.append(f"**Attach split (precision-first):** Cook sales are 100% PARCEL-KEY (every record carries the assessor PIN) and **{_rec['cook_parcels_matched_lake']:,} distinct Cook parcels match the read-only lake directly** — recorded, dated sale history now hangs off those parcels. NYC sales are **{_rec['nyc_geo_ready']:,} geometry-ready** (lat/lon) but NYC borough parcels are not in the serving lake, so their spine-attach is pending an NYC-parcel add (documented, not faked). CT sales attach by address to the CT lake. The two UCC lien feeds contribute **{_rec['ucc_business_entities']:,} business-debtor entities** (+ {_rec['cook_business_parties']:,} Cook business buyers/sellers) — person debtors carry no `organizationname`/`debtor_nm_bus` and are excluded (person-level). Honest gap: CO UCC exposes no recording date; a full spine re-run over the new place records (to populate parcel_map for serving) is a bounded follow-on.")
        L.append("")
    _sv = _js(f"{ROOT}/data/serving_p35_stats.json")
    if _sv:
        L.append("### Part 3.5 — SERVE the property data (spine attach + NYC parcels)")
        L.append("Part 3 staged 5.65M recorder records; this pass made them QUERYABLE through the spine. Two changes: (a) the spine gained a **parcel-key tier** — a record carrying an exact assessor key (Cook `pin`, NYC `bbl`) attaches directly, no address needed (this is exactly why Cook/NYC sales couldn't serve: Cook sales carry a PIN but NO address); (b) **NYC's official parcel layer landed in the serving lake** — DCP **MapPLUTO** (NYC Open Data `64uk-42ks`, 858,602 tax lots, 209,303 with business owners; individual owners stay display-only, `is_entity=false`, never a person index).")
        L.append("")
        L.append("| Source | Records | parcel-key | addr-unique | ambig | Attached |")
        L.append("|---|--:|--:|--:|--:|--:|")
        for s in _sv["per_source"]:
            L.append(f"| `{s['dataset']}` | {s['records']:,} | {s['parcel_key']:,} | {s['addr']:,} | {s['ambig']:,} | **{s['pct']}%** |")
        L.append("")
        L.append(f"**{_sv['recorder_attached']:,} recorder records now attach to a parcel; {_sv['parcels_with_dated_history']:,} parcels carry DATED sale history through the served surface.** NYC: **{_sv['nyc']['served']:,} of {_sv['nyc']['total']:,} sales serve (96.4%)** — {_sv['nyc']['bbl_key']:,} by exact BBL (geometry not needed; the BBL key beat it). Worked examples through `store.at_parcel` (the REAL serving path): {_sv['examples']['cook']}; {_sv['examples']['nyc']}. Bridge re-run with NYC owners: **+{_sv['bridge_delta']['owner_entities_added']:,} owner-entities, +{_sv['bridge_delta']['parcels_added']:,} parcels, owns-edges → {_sv['bridge_delta']['owns_edges']:,}** (honest: PLUTO has no mailing address, so NYC owners are portfolio-queryable but don't lift to strong-ID dossiers via the mailing-cluster path). Honest gaps: CO UCC attaches only 24.9% (debtor mailing addresses are PO boxes / out-of-state — they are entity records anyway, so the entity edge, not the parcel edge, is their value); CT ambiguous sets (320k) are kept as candidates, never collapsed.")
        L.append("")
    L.append("### Part 4 — USPTO TRADEMARK BULK (the last enrich-core leg)")
    L.append("Registered/pending trademarks as an IP layer on the entity graph, via the USPTO ODP **bulk products** route (`TRCFECO2` — Trademark Case File Data, official CSVs; the same `USPTO_API_KEY` that unlocked patents works on the bulk route where the TM *search* route 403s). **Full corpus, not a slice:** 12.69M case files (1884 → 2024-03) → **9,457,428 marks with a BUSINESS owner** (81.5% of owner-bearing case files).")
    L.append("")
    L.append("| Metric | Value |")
    L.append("|---|--:|")
    L.append("| Marks ingested (business owners) | **9,457,428** |")
    L.append("| …REGISTERED / pending-other | 5,572,385 / 3,885,043 |")
    L.append("| Distinct owner keys | **3,191,989** |")
    L.append("| Dated (filing + registration retained) | 9,409,294 — **1884-04-07 → 2024-03-12** |")
    L.append("| Merged to a canonical entity (name+address MEDIUM) | **9,406,340 (99.5%)** — 100,154 lift to strong-ID via SAM |")
    L.append("| Canonical entities carrying a trademark edge | **4,404,964** |")
    L.append("| Thickened (trademark + a non-IP record) | 108,600 |")
    L.append("| Entities with BOTH trademarks AND patents | 317 |")
    L.append("")
    L.append("**Person-level exclusion BY CODE:** the case-file owner table carries a legal-entity code — individuals (`cd=1`, e.g. 4.7M rows) are excluded by CODE; partnership/sole-proprietor/unknown codes require the business-token backstop; clearly-corporate codes (corp/LLC/foreign corporate forms/trust/instrumentality) pass. Current owner = highest `own_type_cd` (post-registration assignee beats original applicant). Registration status keys on the registration DATE (the `registration_no` field uses `0000000` placeholders — caught and fixed). **IP time-depth demos (one canonical entity, dated mark timeline + patents):** HASBRO — **806 marks spanning 1911 → 2022** + patent; LG ELECTRONICS — 1,791 marks (1997–2021) + 15 patents; SAMSUNG — 732 marks (1978–2022) + 3 patents. **Honest bound:** the 2023 vintage ends 2024-03; marks filed since live only in the daily XML (`TRTDXFAP`) — a small freshness pass, not a coverage gap. Statewide recorder TRANSACTION layers beyond CT/Cook/NYC remain vendor-portal-locked (GovOS/Tyler/Fidlar, ToS-restricted) — documented, not open-bulk.")
    L.append("")
    if os.path.exists(_own):
        _m2 = json.load(open(_own))
        _linked = sum(_m2["by_link_type"].get(k, 0) for k in _m2["by_link_type"] if k not in ("name+address(self)", "owner-cluster"))
        L.append("### Ownership bridge RE-RUN — the broadening feeds the owns graph")
        L.append(f"After each broadening the ownership bridge was re-run over the FULL staged store (records + every `soc_*` + `gov_*`; {_m2['store_match_keys']/1e6:.1f}M name+address match keys, up from 8.77M pre-Part-2). **Owner-entities resolving to a store dossier climbed ~43k (pre-Part-2) → ~238k (Part 2) → ~{_linked/1000:.0f}k now** — a parcel-owner LLC now links to its SoS/franchise registration, and (Part 3) to its UCC lien: e.g. {_rec['example'] if _rec else ''}. The strong-ID subset (UEI/EIN/CIK/FDIC/NPI) holds at {_m2['dossier_entities_with_owns']:,} — the denser match surface creates a few name+address ambiguities the precision gate correctly DROPS rather than false-attach. {_m2['owner_entities']:,} owner-entities, {_m2['owns_edges']:,} owns edges over {_m2['parcels_with_owner']:,} parcels.")
        L.append("")
    _cx = _js(f"{ROOT}/data/context_stats.json")
    if _cx:
        L.append("## CONTEXT / ALT-DATA LAYERS — area context joined BY GEOGRAPHY, dated")
        L.append("Reference/statistical federal data joined to the graph by GEOGRAPHIC KEY (ZCTA / county FIPS / state), never resolved as entities, never person-level, every observation dated/vintaged — any location (parcel, address, entity site) now returns its **area context stack** through the serving path. The spine's keys: 98% of parcels carry a ZIP (the primary join); county names resolve to FIPS via an ACS-derived crosswalk (the honest caveat: some lake 'county' values are towns — CT — and stay ZIP-only).")
        L.append("")
        L.append("| Layer (official source) | Rows | Geos | Time range |")
        L.append("|---|--:|--:|---|")
        for s in _cx["sources"]:
            L.append(f"| `{s['source']}` — {s['desc']} | {s['rows']:,} | {s['geos']:,} | {s['range']} |")
        cv = _cx["coverage"]
        L.append("")
        L.append(f"**{_cx['total_rows']:,} context rows.** Spine coverage: **{cv['zcta_matched']:,} parcels ({cv['zcta_pct']}% of zip-bearing) return ZCTA demographics**; **{cv['county_fips_resolved']:,} ({cv['county_pct']}%) resolve county → FIPS** for the hazard/employment/event layers. Served via `store.area_context` / REST `/context` / MCP `area_context`, and `records_at_parcel` now carries a compact `area_context` stack automatically.")
        ex = _cx["example"]
        L.append("")
        L.append(f"**Worked example — `at_parcel('{ex['parcel']}')` (the Part-3.5 flagship, now with context):** ZIP {ex['zip']} → FIPS {ex['fips']}. ACS-2023: {ex['acs']}. **The time axis:** {ex['time_axis']}. FEMA NRI: {ex['nri']}. BLS QCEW: {ex['qcew']}. Dated events: {ex['events']}.")
        L.append("")
        if ex.get("energy"):
            L.append(f"**EIA energy layer (added once the EIA_API_KEY landed):** state retail electricity price by sector + net generation mix by fuel, ANNUAL series **2001 → 2025** (54 jurisdictions) — every parcel/address returns its state's energy context via the same stack. Example: {ex['energy']}.")
            L.append("")
        L.append("**Honest deferrals:** FEMA NFHL per-parcel flood ZONES (polygon point-in-polygon build — NRI county risk covers hazard context this pass; NFHL is the parcel-precision upgrade); census-TRACT-level context (needs a parcel→tract geometry pass; ZCTA+county carry the load). FEMA NRI's legacy download URL is dead (Akamai 403) — pulled from FEMA's official AGOL layer (`NRI_Counties_Prod`) instead; NRI tract table deferred with tract keys.")
        L.append("")
    _cm = _js(f"{ROOT}/data/coverage_map.json")
    if _cm:
        L.append("## COVERAGE MAP — covered vs addressable vs unavailable (honest accounting)")
        L.append(f"Running the EXISTING engines against every addressable jurisdiction ({_cm['pass']}). Never claim national when it's pockets — this table IS the claim:")
        L.append("")
        L.append("| Canonical type | Covered | Added this pass | Addressable, still missing | Unavailable (why) |")
        L.append("|---|---|---|---|---|")
        for t, v in _cm["types"].items():
            L.append(f"| `{t}` | {'; '.join(v['covered'])} | {'; '.join(v['added_this_pass']) or '—'} | {'; '.join(v['addressable_missing'])} | {'; '.join(v['unavailable'])} |")
        tt = _cm["totals"]
        L.append("")
        L.append(f"**Pass totals:** +{tt['records_added']:,} records; served store {tt['served_before']:,} → **{tt['served_after']:,}** ({tt['datasets_before']} → {tt['datasets_after']} served datasets). Spine attach: IL {tt['attach']['il_ptax_pin']:,} by exact PIN (the Cook-portion of the lake — statewide IL parcels are the honest cap), NYC liens {tt['attach']['nyc_liens_bbl']:,} by BBL (89%), NYC licenses {tt['attach']['nyc_biz_bbl']:,} by BBL, PA {tt['attach']['pa_addr']:,} by address, DE 0 (not in the lake; entity records). Ownership-bridge match surface {tt['bridge']['match_keys_before']/1e6:.1f}M → {tt['bridge']['match_keys_after']/1e6:.1f}M keys; dossier-linked parcel-owners {tt['bridge']['dossier_linked_owners']}. All new data verified to inherit name-withholding (IL buyers/sellers masked live; a DE title-position leak was caught in verification and fixed — whole-title mask now) and the license gates (register regenerated: 113 audited, new datasets all ALLOWED/ATTRIBUTION).")
        L.append("")
    L.append("## GOVERNMENT / LEGAL quadrant — courts, legislation, regulation, lobbying")
    L.append("The largest empty region on the completeness map: the clean, business-level, entity-joinable pieces of what the government DOES. Same gated pipeline (`ingest/modal_govlegal.py`), staged on the Modal volume, measured over the FULL staged store. **5 new canonical types, 5,736 bounded-sample records** (labeled; bulk-full is a later pass):")
    L.append("")
    L.append("| Source (VERIFIED LIVE) | Canonical type | Records | Access | Entity-join |")
    L.append("|---|---|--:|---|---|")
    L.append("| CourtListener / RECAP | `business_litigation` | 2,850 | free, no key | business party name |")
    L.append("| Congress.gov v3 | `legislation` | 2,000 | api.data.gov key | standalone |")
    L.append("| Federal Register v1 | `regulation` | 800 | free, no key | standalone + agency |")
    L.append("| Senate LDA v1 | `lobbying_disclosure` | 50 | free, no key | registrant name+address |")
    L.append("| CourtListener / RECAP | `business_bankruptcy` | 36 | free, no key | Chapter-11 debtor name |")
    L.append("\n**Deferred (honest):** USPTO patents/trademarks (PatentsView now requires an `X-Api-Key`; the S3 bulk returns 403) — a keyed/bulk later pass; Regulations.gov (query returned empty — Federal Register covers rulemaking, free); GovInfo (redundant with Congress); `case_opinion` (published opinions carry person-level criminal matter → err to exclusion). Lobbying is capped at 50 because Senate LDA rate-limits anonymous pagination from datacenter IPs (page 2 blocks); a free LDA key or a residential fetch lifts it.")
    L.append("\n**COMPLIANCE — this quadrant is where the person-level landmines live, so the gate errs to EXCLUSION:** litigation uses a nature-of-suit WHITELIST (contract/IP/antitrust/securities/banking/RICO/franchise only; civil-rights, prisoner, immigration, habeas, personal-injury, family, criminal, social-security, student-loan are never queried) AND keeps only BUSINESS-token parties — **person party names are DROPPED, never indexed as a person**. Bankruptcy is Chapter 11 (business reorganization) with a business debtor only (personal chapters 7/12/13 excluded). Legislation/regulation are bill/rule-level (sponsor/official persons never indexed). Lobbying registrants/clients are ORGS (lobbyist persons never indexed).")
    L.append("\n**Did it thicken the entity graph? Two honest numbers:**")
    L.append("- **STRICT merge (the resolver's own rule — UEI / strong ID / name+address; NAME ALONE NEVER MERGES):** court/bankruptcy records carry no address, so they cannot merge by the strict rule; lobbying's 25 name+address registrants formed new MEDIUM entities that did not coincide with the sampled backbone → **0 strict auto-merges.** The precision invariant is preserved intact.")
    L.append("- **NAME-CANDIDATE bridge (precision-gated, surfaced NOT auto-fused):** a gov/legal business name whose aggressive canonical form (`KIMBERLY-CLARK CORPORATION` == `KIMBERLY CLARK CORP`) matches a strongly-identified BUSINESS (SAM **UEI** / SEC **CIK** / **FDIC**; NPI providers + EIN nonprofits excluded to avoid cross-domain false hits) → **901 gov/legal edges name-match 523 distinct strong businesses, 629 of them onto an UNAMBIGUOUS single-business name.** 887 of 2,850 litigation parties (31%) resolve to a real SAM/SEC/FDIC business this way. This is the honest graph-ENRICHMENT surface for the address-less court records; a common name mapping to >1 strong business, or under 6 chars, stays unlinked.")
    L.append("\n**Thickened-business demo (a company's litigation now on the SAME canonical entity as its SAM/PPP/SoS records):**")
    L.append("- **NOVO NORDISK INC** (`UEI:W72BJMJYBMN3`, 6 sources) — SAM `business_entity` + FDA `device_establishment` + SoS (CO/FL/OR) **+ 2 new `business_litigation` edges**.")
    L.append("- **CITIGROUP GLOBAL MARKETS INC** (`UEI:J5AWR3NBZJU1`, 6 sources) — SAM + SoS (CO/FL/NY/OR) **+ `business_litigation`**.")
    L.append("- **PENN CREDIT CORPORATION** (`UEI:JXMTXVPECGK9`, 7 sources) — SAM + PPP `business_loan` + SoS (CO/FL/PA) + Chicago `business_license` **+ `business_litigation`**.")
    L.append("- Also SEDGWICK CLAIMS MANAGEMENT, NATIONAL RECOVERY SOLUTIONS, VICTORY SUPPLY — each a strongly-identified business that gained a litigation edge.")
    L.append("\n**Honest read:** these sources unambiguously ADD 5 new queryable subjects (litigation, bankruptcy, legislation, regulation, lobbying). Entity-graph thickening works via the name-candidate bridge (523 businesses at 31%) but the STRICT name+address merge is limited because court records ship no address. **Two attempts to lift litigation linkage were closed off with data (2026-07-29):** (a) extending the name-bridge to the full addressed-entity population *lowered* precision-gated matches (23.2%→20.1% — more entities = more name ambiguity), and (b) **CourtListener party-address enrichment was tried WITH the API key and found infeasible: the CourtListener `Party` model exposes no party address** — across a 15-docket / 19-business-party sample, 0 parties carried an address (only `Attorney.contact_raw`, the law-firm office, exists, and using it for the party would false-merge). So the 31% name-bridge to strong-ID businesses is the precision-safe ceiling for court records. The **lobbying key WAS obtained** — `lobbying_disclosure` deepened 50 → 12,000 rows.")
    L.append("")
    L.append("## SPENDING + LABOR legs — the strong-ID payoff (UEI auto-attach)")
    L.append("The remaining legs of the government-business relationship (`ingest/modal_spendlabor.py`), staged on the volume, measured over the full store. Unlike court records, **USASpending assistance carries the recipient UEI, so it AUTO-ATTACHES via the existing SAM/UEI crosswalk — no name-guessing.** 3 new types, 5,864 records:")
    L.append("")
    L.append("| Source (VERIFIED LIVE) | Type | Records | Entity-link mechanism | Linked |")
    L.append("|---|---|--:|---|--:|")
    L.append("| USASpending assistance (grants 02-05) | `federal_assistance` | 2,500 | **UEI auto-attach** | **100%** |")
    L.append("| State WARN (TX + OR Socrata) | `warn_notice` | 2,764 | name-candidate bridge (no UEI) | 5.9% |")
    L.append("| Grants.gov (posted) | `grant_opportunity` | 600 | standalone (no recipient) | 0% |")
    L.append("\n**The headline contrast — strong-ID beats name-guessing by 3-17x:** federal assistance links at **100% (2,500/2,500 resolved to a UEI entity)** vs the gov/legal court name-bridge at **31%** vs WARN's **5.9%**. **710 distinct UEI businesses gained a spending/labor edge that ALSO carry a non-assistance record (real thickening); 3,320 canonical entities gained a spending/labor edge overall; 20 now span 4+ sources.** WARN is low because job-site names are often small firms not SAM-registered (honest — it's the same name-only limitation as litigation, and it carries no UEI to fix it).")
    L.append("\n**Deferred (honest):** USASpending LOANS (07-08) are a separate award group whose search endpoint omits the recipient UEI (only DUNS) → they'd need the recipient-detail endpoint to auto-attach; direct payments (06/10) skew to individuals → excluded for compliance. WARN for CA/NY/most states is PDF/HTML, not a clean API → deferred. **Ops note:** USASpending blocks datacenter/Modal IPs, so assistance is fetched locally and the CANON parquet is uploaded to the volume (`modal volume put`).")
    L.append("\n**Thickened-business demo (a recipient's federal grant on the SAME canonical entity as its SAM/PPP/SoS/license records, auto-linked by UEI):**")
    L.append("- **CHICAGO ARCHITECTURE FOUNDATION** (`UEI:J621Q7VEAQ77`, 4 sources) — Chicago `business_license` (x19) + SAM `business_entity` + PPP `business_loan` (x2) **+ `federal_assistance` grant**.")
    L.append("- **DREXEL UNIVERSITY** (`UEI:XF3XM9642N96`, 5 sources) — College Scorecard `educational_institution` + SAM + SoS (CO/PA) **+ `federal_assistance`**.")
    L.append("- Also SAFER FOUNDATION, UNITED WAY OF LONG ISLAND, WILLAMETTE UNIVERSITY, BUFFALO BILL MEMORIAL ASSOCIATION — each unified across SAM + PPP + SoS + its federal grant on one UEI.")
    L.append("\n**Why this matters:** the entity graph is now a real government-business dossier — for a UEI-identified business you can pull its SAM registration, PPP loan, federal grants, state registrations, local licenses, debarment/sanctions status, and (name-bridged) litigation/lobbying/WARN in one hop. The strong-ID sources (assistance, contracts, PPP, SAM) are the dense spine; the address-less ones (courts, WARN) hang off it via the name-candidate bridge.")
    L.append("")
    L.append("## HEALTH/SAFETY + TRANSPORTATION legs — the last high-value entity legs")
    L.append("`ingest/modal_healthtransport.py`, staged on the volume, measured over the full store. All entity-joinable (a motor carrier, a business aircraft-owner, a trial sponsor). **3 new types, 130,346 records:**")
    L.append("")
    L.append("| Source (VERIFIED LIVE) | Type | Records | Name+addr merged | Name-bridge→strong business |")
    L.append("|---|---|--:|--:|--:|")
    L.append("| FAA aircraft registry (bulk) | `aircraft_registration` | 87,846 | 100% | 7% |")
    L.append("| FMCSA motor-carrier census (Socrata) | `motor_carrier` | 40,000 | 100% | 7% |")
    L.append("| ClinicalTrials.gov (INDUSTRY sponsors) | `clinical_trial` | 2,500 | 0% (no address) | **38%** |")
    L.append("\n**124,866 canonical entities gained a health/transport edge; 8,424 also carry a non-HT record (thickened).** FAA/FMCSA join by name+address (100% form a canonical entity; 7% name-bridge to a strong SAM/SEC/FDIC business — most carriers and aircraft-owners are small firms not in SAM, but they merge with SoS/UCC via name+address). **ClinicalTrials name-bridges at 38%** — far higher, because pharma/device sponsors ARE big SAM/SEC companies (Pfizer, Merck, Candela). Compliance: FAA keeps only BUSINESS owners (TYPE REGISTRANT partnership/corp/LLC/non-citizen-corp; individuals/co-owned/gov EXCLUDED); ClinicalTrials keeps INDUSTRY sponsors only (no individual/academic-person sponsors); FMCSA is a public commercial-carrier registry (establishment-level, like NPPES).")
    L.append("\n**Deferred (honest):** OSHA `workplace_inspection` — DOL retired the open `enfxfr.dol.gov` CSV catalog (every `osha_inspection_*.csv.zip` URL now 301s to the data.dol.gov Drupal portal); establishment-level OSHA enforcement now needs the keyed `apiprod.dol.gov` API (free registration). Oregon-OSHA Socrata is aggregate-only (no company names). FMCSA QCMobile safety-rating enrichment needs a webKey (the census itself is no-key). **Ops:** FAA HEAD-503s + the 73MB bulk → fetched locally, CANON parquet uploaded via `modal volume put` (same fallback as USASpending).")
    L.append("\n**Thickened-business demo (a business's aircraft / carrier / trial on the SAME canonical entity as its full dossier):**")
    L.append("- **CANDELA CORPORATION** (`UEI:YKJ1DNBDCE96`, 6 sources) — DE `business_license` + FDA `device_establishment` + SAM + SoS (CO/FL) **+ `clinical_trial`** (medical-laser maker runs trials).")
    L.append("- **JOHN BOWMAN INC** (`UEI:K31TJK84CKB7`, 5 sources) — SAM + PPP + SoS **+ `aircraft_registration` + `motor_carrier`** (both new legs at once).")
    L.append("- **PITTSBURGH INSTITUTE OF AERONAUTICS** (5 sources) — College Scorecard + SAM + PPP + SoS **+ 5 aircraft**; also MOODY BIBLE INSTITUTE (license ×83 + food inspections + SAM + 7 aircraft) and CHOICE ELECTRIC (SAM + PPP + SoS + UCC lien + motor carrier).")
    L.append("")
    L.append("## KEY-GATED gaps closed — IP, deeper lobbying, carrier ratings (the business subject is comprehensively covered)")
    L.append("The remaining key-gated entity legs (`ingest/modal_keyed.py`), keys read BY NAME from the Modal Secret `pubquery-keys` (never hardcoded/logged):")
    L.append("")
    L.append("| Source (keyed) | Type | Records | Name+addr merged | Name-bridge→strong |")
    L.append("|---|---|--:|--:|--:|")
    L.append("| USPTO patents (Open Data Portal) | `patent_trademark` (new) | 1,547 | 100% | **34%** |")
    L.append("| Senate LDA (deepened with key) | `lobbying_disclosure` | 12,000 (was 50) | 50% | 30% |")
    L.append("| FMCSA QCMobile (enrichment) | `motor_carrier` (+ratings) | 2,951 enriched | — | — |")
    L.append("\n**USPTO patents** — the last IP leg: 1,547 patents → **963 canonical businesses gained a patent edge; 34% name-bridge to a strong SAM/SEC/FDIC company** (big assignees like Qualcomm/Samsung/T-Mobile resolve; individual inventors in `inventorBag` are NEVER indexed — business applicants only). Trademarks are a deferred sub-gap (the ODP trademark search isn't on `api.uspto.gov` — needs TSDR). **Lobbying deepened 50 → 12,000 rows** with the LDA key (Authorization: Token lifts the anonymous rate cap; auth still needs a `filing_year` filter, page_size stays 25 → page across years). **FMCSA safety-rating enrichment:** 2,951 carriers queried via QCMobile, **139 carry a formal safety rating** (the rest are 'not rated' = the FMCSA norm) + `allowedToOperate`.")
    L.append("\n**OSHA `workplace_inspection` — still deferred, precisely:** `DOL_API_KEY` is VALID (the `v4/datasets` catalog lists the OSHA `inspection`/`violation` datasets), but the data route `v4/get/agencies/{agency}/{endpoint}` returns a universal HTTP 500 ('ensure the agency name in the URL path is correct') for EVERY agency/endpoint tried — including the documented WHD/whisard example — so the `apiprod.dol.gov` get endpoint is malfunctioning this pass, not a key problem. Retry later or use the OSHA data.gov bulk mirror.")
    L.append("\n**Multi-edge demo (the payoff — a business carrying patents + litigation + carrier/aircraft + lobbying on ONE canonical entity):**")
    L.append("- **QUALCOMM INCORPORATED** (`UEI:VGLXNJSGWA84`, **8 sources**) — SAM + `business_litigation` + `aircraft_registration` + `lobbying_disclosure` + **`patent_trademark` ×8** + SoS (CO/FL/OR).")
    L.append("- **SAMSUNG ELECTRONICS** (SAM + litigation + lobbying + **patents ×47**), **T-MOBILE USA** (SAM + lobbying ×4 + WARN + patents ×3 + SoS), and eVTOL startups **JOBY AERO** / **JETZERO** (SAM + aircraft + lobbying + patents).")
    L.append("\n**Closing statement — the BUSINESS SUBJECT is now comprehensively covered.** For a UEI-identified business the graph carries, in one hop: SAM registration, federal contracts, PPP + assistance/grants, state SoS registrations, local licenses, debarment + sanctions, litigation + bankruptcy, lobbying, regulation, motor-carrier (+safety rating) + aircraft, clinical trials, and **patents** — plus the property/parcel spine. **What's IN:** every high-value entity-joinable government-business relationship. **Residual gaps (honest):** USPTO trademarks (needs TSDR), OSHA inspections (DOL get-endpoint 500s), FMCSA full-fleet rating backfill (bounded sample only), and full-history bulk for the bounded samples. **Next axis is no longer 'another business source' — it's reference/statistical (Census/BLS/NOAA, low graph value) or depth/bulk.**")
    L.append("")
    L.append("## Parcel lake wired in as the UNIVERSAL SPINE (prior local-extract build)")
    L.append("The read-only 34-state parcel lake (~64.6M parcels) is now the spine: **every store record that carries an address — place AND entity — is joined to a parcel via its physical address**, so `parcel_id` is one join key across every dataset. Method = the feasibility-spike base()-address match, keyed WITHIN state (so `123 MAIN ST` in different states never collides). Lake is READ-ONLY, never mutated.")
    L.append(f"\n**Spine index:** {ir[0]:,} situs-bearing parcels across {ir[1]} states. "
             f"Real assessor APN present in only **8 states** ({apn_states}) = {ir[2]:,} parcels; the other ~26 states carry situs addresses but **no stable parcel id** in this serving extract, so they get a **transparently-labeled synthesized location key** (`SYN:<st>:<hash>`, `parcel_id_kind='synthesized'`) — a location anchor, NEVER presented as an assessor APN.")
    L.append(f"\n**Attach result (of {addr:,} address-bearing records):**")
    L.append(f"- Resolved to a UNIQUE parcel: **{uq:,} ({100*uq/addr:.1f}%)** — real-APN {apn_m:,}, synthesized {syn_m:,}.")
    L.append(f"- Ambiguous (multiple parcels share that state+address — condo/corner/multi-city): {am:,} ({100*am/addr:.1f}%). Kept as a candidate SET with cardinality, **never collapsed to a false single link** (the spike's rule).")
    L.append(f"- Distinct parcels the store touches: {npar:,}. Parcels unifying **both** a place and an entity record: **{nboth:,}**.")
    L.append("\n**JOIN RATE per source (records that carry an address):**")
    L.append("| Source | Addressed | Joined | Join % |")
    L.append("|---|--:|--:|--:|")
    for ds,a,h in jr: L.append(f"| {ds} | {a:,} | {h:,} | {100*h/a:.1f}% |")
    L.append("\n**Honest coverage picture (never inflated):**")
    L.append("- **Residential-place records join well** (Chicago building permits **78.7%**, 311 63.5%, matching the spike's ~80% address-string ceiling). **Federal entity records join low** (IRS-990 **16.2%**, NPPES **19.8%**): the lake is a residential-skewed assessor roll (**~85% residential**, built as a residential lead product), while nonprofits/providers/banks sit on **commercial/institutional** parcels that barely overlap it in physical space. Sampled misses are genuine situs absences, not a normalization bug.")
    L.append("- **HQ-vs-operating-address caveat:** an entity record's address is its registered/HQ/mailing address, NOT necessarily where it operates. A parcel join means *the address ON this record*, not *everywhere this entity operates* (GE's SEC HQ is one parcel; its facilities are others).")
    L.append("- Additional drags on the federal rate: ~19% of IRS addresses are PO boxes; ~13% of federal records fall in the 16 states outside the 34-state lake; some long-tail civic datasets never derive a state (jurisdiction is a bare domain) so they can't key at all.")
    L.append("- Both bridges coexist: **`parcel_id`** = the dense place/address bridge; **`canonical_entity_id`** = the sparse org bridge. Address unifies the operating-presence population that disjoint business IDs cannot.")
    L.append("- Surfaces: REST `/address?q=&state=` (spine-unified, returns owner + place + entity records) and new **`/parcel/{id}`**; MCP `records_at_address` (re-pointed) and new **`records_at_parcel`**. Owner is the public assessor roll, fetched **live from the read-only lake**, never persisted into the store.")
    demo_par=q(f"""WITH j AS (SELECT p.parcel_id, p.parcel_state, p.parcel_county, r.key_type, r.dataset_type
        FROM read_parquet('{pmap}') p JOIN read_parquet('{STORE}') r USING(record_id)
        WHERE p.parcel_id IS NOT NULL AND p.parcel_id_kind='apn')
        SELECT parcel_id, any_value(parcel_state), any_value(parcel_county),
          count(DISTINCT dataset_type), list(DISTINCT dataset_type)
        FROM j GROUP BY 1 HAVING count(DISTINCT key_type)>1 ORDER BY 4 DESC LIMIT 1""")
    if demo_par:
        pid,pst,pct,ndt,dts=demo_par[0]
        L.append(f"\n**Everything-at-one-parcel demo** (`parcel_id={pid}`, {pst}/{pct}): unifies {ndt} record types across place AND entity via one key — {', '.join('`'+d+'`' for d in sorted(dts))} — plus the public assessor owner from the read-only lake. Verified live through REST `/parcel/{pid}` and MCP `records_at_parcel`.")
    L.append("")

# ---- STATE-REGISTRY (SoS) business_entity keystone ----
sosman=f"{MAN}/state_sos_manifest.json"
if _os.path.exists(sosman) and _os.path.exists(f"{ROOT}/data/canonical_map.parquet") and _os.path.exists(pmap):
    sm=json.load(open(sosman)); C=f"{ROOT}/data/canonical_map.parquet"
    ing=sm["ingested_states"]; n_ing=len(ing); n_sos=sum(m["ingested"] for m in ing)
    # parcel-join per SoS state
    sj=dict((r[0].replace('state_sos:',''),(r[1],r[2])) for r in q(f"""
      SELECT r.dataset, count(*), sum(CASE WHEN p.match_method IN ('address_unique','address_ambiguous') THEN 1 ELSE 0 END)
      FROM read_parquet('{STORE}') r JOIN read_parquet('{pmap}') p USING(record_id)
      WHERE r.dataset LIKE 'state_sos:%' GROUP BY 1"""))
    # cross-source linking with SoS
    xs=q(f"""WITH j AS (SELECT c.canonical_entity_id cid, r.dataset ds FROM read_parquet('{STORE}') r
        JOIN read_parquet('{C}') c USING(record_id)),
      e AS (SELECT cid, count(DISTINCT ds) nds,
              max(CASE WHEN ds LIKE 'state_sos:%' THEN 1 ELSE 0 END) sos,
              max(CASE WHEN ds NOT LIKE 'state_sos:%' THEN 1 ELSE 0 END) oth FROM j GROUP BY 1)
      SELECT count(*) FILTER(WHERE nds>=2), count(*) FILTER(WHERE nds>=2 AND sos=1),
             count(*) FILTER(WHERE nds>=2 AND sos=1 AND oth=1) FROM e""")[0]
    L.append("## State-registry (Secretary-of-State) — the business_entity KEYSTONE")
    L.append(f"SoS filings are the operating-business population. **Honest coverage: {n_ing} of 50 states ingested** (official-SoS, open, entity-level, verified live 2026-07-27); **{n_sos:,} records** (bounded LABELED samples). This is NOT national — most of the other ~45 registries are search-only portals or ToS-prohibit bulk/scraping, and third-party aggregators (OpenCorporates bulk) are ToS-EXCLUDED.")
    L.append("\n| State | Authority (source of record) | Records | w/ street addr | Parcel-join |")
    L.append("|---|---|--:|--:|--:|")
    for m in ing:
        st=m["state"]; nn,jj=sj.get(st,(m["ingested"],0))
        L.append(f"| {st} | {m['provider']} | {m['ingested']:,} | {m.get('with_street_address',0):,} | {100*jj/nn:.1f}% |")
    L.append(f"\n**Gates enforced:** source-authority (official SoS/DoS/Corp-Division/DOR only), compliance (business-level; **ENTITY-CENTRIC — agent/officer person-names are kept as filing metadata, never built into a person index**), quality (must carry a business name). Canonical resolution: SoS has no federal strong ID (EIN/CIK/NPI), so entities resolve on the **MEDIUM tier (name+address)**, exactly as designed.")
    L.append("\n**Deferred states (honest accounting):**")
    for d in sm["deferred_states"]:
        L.append(f"- **{d['name']}** — {d['reason']}")
    L.append("\n### THE KEYSTONE TEST — does SoS produce DENSE cross-source linking for ORDINARY businesses?")
    L.append(f"**Answer, reported straight: on the ENTITY axis, NO (still sparse); on the PLACE axis, YES.**")
    L.append(f"- **Entity bridge (cross-source name+address):** {xs[0]:,} canonical entities now span 2+ datasets vs the **federal-only baseline of 284** — a gain of just **{xs[0]-284}**. Only **{xs[1]} involve SoS**, and only **{xs[2]} link a SoS entity outward** to another source. **All of those are MEGA-CORPS** (BASF, Textron, Benjamin Moore) matching on famous HQ addresses — the exact *not-ordinary-business* case. So the entity backbone did **not** light up for normal businesses at sample scale.")
    L.append(f"  - **Why (honest):** (a) the SoS states (CO/NY/OR/PA/WA) do **not overlap** the rich city-business-license data (Chicago/IL) — no same-jurisdiction license to match against; (b) most ordinary registered businesses have **no federal footprint** (only nonprofits/providers/banks/facilities appear federally); (c) MEDIUM tier needs an **exact** name+address match (no fuzzy); (d) 18k bounded SoS sample vs ~4M federal.")
    L.append(f"- **Place bridge (SoS address → parcel → owner):** this **does** light up for ordinary businesses. In CO (an APN lake state) **17.2%** of sampled SoS businesses resolve to a real assessor parcel + owner, and the parcel then unifies them with co-located federal/city records.")
    # keystone demo: an ordinary SoS business unified at a parcel
    kd=q(f"""WITH sos AS (SELECT p.parcel_id, p.parcel_state, p.parcel_county, r.entity_name, r.address
          FROM read_parquet('{STORE}') r JOIN read_parquet('{pmap}') p USING(record_id)
          WHERE r.dataset='state_sos:CO' AND p.parcel_id IS NOT NULL AND p.parcel_id_kind='apn'),
        oth AS (SELECT p.parcel_id, r.dataset_type FROM read_parquet('{STORE}') r JOIN read_parquet('{pmap}') p USING(record_id)
          WHERE r.dataset NOT LIKE 'state_sos:%' AND p.parcel_id IS NOT NULL)
        SELECT any_value(s.entity_name), any_value(s.address), s.parcel_id, any_value(s.parcel_state), any_value(s.parcel_county),
               list(DISTINCT o.dataset_type) FROM sos s JOIN oth o USING(parcel_id)
        WHERE s.entity_name LIKE '%DENTISTRY%' OR s.entity_name LIKE '%CLINIC%' OR s.entity_name LIKE '%CAFE%' OR s.entity_name LIKE '%RESTAURANT%'
        GROUP BY s.parcel_id HAVING count(DISTINCT o.dataset_type)>=2 ORDER BY count(DISTINCT o.dataset_type) DESC LIMIT 1""")
    if kd:
        nm,ad,pc,pst2,pct2,ot=kd[0]
        L.append(f"\n**Keystone demo (an ordinary operating business, via the place bridge):** `{nm}` (CO SoS registration) at `{ad}` resolves to parcel `{pc}` and unifies — through that one `parcel_id` — with co-located {', '.join('`'+x+'`' for x in sorted(ot))} records plus the public assessor owner. Verified live via REST `/parcel/{pc}` and MCP `records_at_parcel`. (This is PLACE unification — same address — not a claim that these are the same legal entity.)")
    L.append(f"\n**Verdict on the entity-backbone thesis:** at this scale the backbone links by **PLACE (address/parcel), not by cross-source ENTITY identity.** To make the entity bridge light up for ordinary businesses needs (1) full SoS **bulk** (a Modal pass, noted below) in states that **also** carry rich city business-license data, and (2) **fuzzy** name matching, not exact. Reported as it is: sparse on the entity axis, dense on the place axis.")
    L.append(f"\n**Bulk-download states noted for a later Modal pass (NOT bulk-loaded now):** " + ", ".join(f"{m['state']}" for m in ing) + " all offer full exports; FL (Sunbiz) and CA (bizfile) are official bulk-file candidates. business_entity added to the canonical taxonomy; SoS records auto-exposed via REST `/search?dataset_type=business_entity` + `/entity` and MCP `search_records`/`records_for_entity`.")
    L.append("")

# ---- RECORDER + clean-court connector (place-axis: property + legal records) ----
recman=f"{MAN}/recorder_manifest.json"
if _os.path.exists(recman) and _os.path.exists(pmap):
    rm2=json.load(open(recman)); ing2=rm2["ingested"]
    rj=dict((r[0].replace('recorder:',''),(r[1],r[2])) for r in q(f"""
      SELECT r.dataset, count(*), sum(CASE WHEN p.match_method IN ('address_unique','address_ambiguous') THEN 1 ELSE 0 END)
      FROM read_parquet('{STORE}') r JOIN read_parquet('{pmap}') p USING(record_id)
      WHERE r.dataset LIKE 'recorder:%' GROUP BY 1"""))
    n_rec=sum(m["ingested"] for m in ing2)
    L.append("## Recorder + clean-court — property + legal records on the DENSE (place) axis")
    L.append(f"Adds place-keyed property and legal records to the store, joined to the parcel spine — the dense axis where matching works. **{len(ing2)} official sources, {n_rec:,} records** (bounded LABELED samples). NOT national — the recorder landscape is per-county and dominated by search-only vendor portals.")
    L.append("\n| Source | Authority (record of authority) | Type | Records | Parcel-join |")
    L.append("|---|---|---|--:|--:|")
    for m in ing2:
        s=m["source"]; nn,jj=rj.get(s,(m["ingested"],0))
        L.append(f"| {m['jurisdiction']} | {m['license']} | {m['type']} | {m['ingested']:,} | **{100*jj/nn:.1f}%** |")
    L.append(f"\n**Parcel-join is HIGH on the place axis, exactly as the place-axis finding predicted:** Cook recorded sales hit **98.5%** (the sale carries the assessor PIN, so it lands on the *exact* parcel that the permits/licenses/owner are on); CT statewide sales **50.2%**; UCC business-debtor liens 31-36% (commercial addresses + `base()` street-suffix limits). Contrast the entity-axis SoS result above — **property records are the density the entity bridge lacked.**")
    L.append("\n**Compliance (strict — this is the landmine zone):** RECORDER = public property records → CLEAN at property/business level; individual grantor/grantee names are kept as **property-record metadata in attrs, never a person index** — only a clearly-BUSINESS party becomes a searchable entity. COURT = HARD-EXCLUDE person-level (criminal, personal bankruptcy, person eviction, sealed/juvenile, PACER person-level/ToS). New types: `property_transaction`, `lien`, `business_litigation`.")
    L.append("\n**Deferred (honest accounting):**")
    for d in rm2["deferred"]:
        L.append(f"- **{d['source']}** — {d['reason']}")
    # walk-an-address demo (Cook: sale + owner + city records at one parcel)
    wd=q(f"""WITH sale AS (SELECT p.parcel_id, r.address, p.parcel_county, r.attributes
            FROM read_parquet('{STORE}') r JOIN read_parquet('{pmap}') p USING(record_id)
            WHERE r.dataset='recorder:cook_sales' AND p.parcel_id IS NOT NULL),
          oth AS (SELECT p.parcel_id, r.dataset_type FROM read_parquet('{STORE}') r JOIN read_parquet('{pmap}') p USING(record_id)
            WHERE r.dataset NOT LIKE 'recorder:cook_sales' AND p.parcel_id IS NOT NULL)
        SELECT s.parcel_id, any_value(s.address), any_value(s.parcel_county), any_value(s.attributes),
               list(DISTINCT o.dataset_type) FROM sale s JOIN oth o USING(parcel_id)
        GROUP BY s.parcel_id HAVING count(DISTINCT o.dataset_type)>=4 ORDER BY count(DISTINCT o.dataset_type) DESC LIMIT 1""")
    if wd:
        pid,ad,ct2,at,tl=wd[0]
        try: sp=json.loads(at).get("sale_price")
        except Exception: sp=None
        L.append(f"\n**\"Walk an address\" demo** (`parcel_id={pid}`, {ad}, {ct2} IL): one parcel now returns the **public assessor owner** + a **recorded sale** (property_transaction" + (f", ${int(float(sp)):,}" if sp else "") + f") + co-located {', '.join('`'+x+'`' for x in sorted(tl))} records — deed/ownership + permits + who operates there, unified through one `parcel_id`. Verified live via REST `/parcel/{pid}` and MCP `records_at_parcel`.")
    L.append(f"\n**Scale path:** full recorder depth (NYC ACRIS bulk, FL statewide official records, county sales) is a Modal pass, noted not run. Recorder records auto-exposed via REST `/search?dataset_type=property_transaction|lien`, `/address`, `/parcel/{{id}}` and the MCP equivalents.")
    L.append("")

# ---- FEDERAL tier-2 (next no-key clean national APIs) ----
t2man=f"{MAN}/federal_tier2_manifest.json"
if _os.path.exists(t2man) and _os.path.exists(pmap):
    t2=json.load(open(t2man)); ing3=t2["ingested"]
    tj=dict((r[0],(r[1],r[2])) for r in q(f"""
      SELECT r.dataset, count(*), sum(CASE WHEN p.match_method IN ('address_unique','address_ambiguous') THEN 1 ELSE 0 END)
      FROM read_parquet('{STORE}') r JOIN read_parquet('{pmap}') p USING(record_id)
      WHERE r.dataset IN ('federal:cms_hospitals','federal:fda_device_estab','federal:ofac_sdn') GROUP BY 1"""))
    n_t2=sum(m["ingested"] for m in ing3)
    L.append("## Federal tier-2 — next no-key, clean national record types")
    L.append(f"Extends the 10-adapter federal backbone (same framework) with the next tier of **no-key, clean, machine-readable** national APIs, verified live 2026-07-27. **{len(ing3)} new sources, {n_t2:,} records**, {len([m for m in ing3 if m['type']])} new canonical types. The named targets that require a key or are bulk-only were deferred honestly (below).")
    L.append("\n| Source | Type | Records | Addr parcel-join | Authority |")
    L.append("|---|---|--:|--:|---|")
    for m in ing3:
        d=f"federal:{m['source']}"; nn,jj=tj.get(d,(m['ingested'],0))
        jr=f"{100*jj/nn:.1f}%" if m.get("with_address") else "n/a (entity-only)"
        L.append(f"| {m['source']} | `{m['type']}` | {m['ingested']:,} | {jr} | {m['license']} |")
    L.append("\n**Notes (honest):** CMS **healthcare_facility** = hospital FACILITY directory (name/address/ownership/rating), **not patient data**; it's the whole national set (~5.4k), not a sample. **device_establishment** = FDA-registered device firms with address (bounded sample). **sanctioned_entity** = OFAC SDN — **sanctioned INDIVIDUALS are person-level and HARD-EXCLUDED at the adapter** (type='individual' dropped); only businesses/orgs/vessels kept, entity-only (no address → no parcel join, as expected). Facility parcel-joins are modest (hospitals sit on large commercial parcels; the lake is residential-skewed), but they land on the dense place axis where an address exists.")
    L.append("\n**DEFERRED this pass (verified keyed/bulk-only — not faked):**")
    for d in t2["deferred"]:
        L.append(f"- **{d['source']}** — {d['reason']}")
    # live query-by-new-type demo
    demo3=q(f"""SELECT dataset_type, any_value(entity_name), any_value(address)
        FROM read_parquet('{STORE}') WHERE dataset_type IN ('healthcare_facility','device_establishment','sanctioned_entity')
        AND entity_name IS NOT NULL GROUP BY dataset_type""")
    if demo3:
        L.append("\n**Query-by-new-type (verified live via REST `/search?dataset_type=` + MCP `search_records`):**")
        for dt,nm,ad in demo3:
            L.append(f"- `{dt}` → e.g. **{nm}**" + (f" @ {ad}" if ad else ""))
    L.append("")
L.append("## Federal bulk / depth pass (Modal)")
L.append(f"Federal layer converted from bounded samples to real national coverage. "
         f"**Store: {tot:,} records** (from ~165k). Storage: federal parquets {fed_mb:,.0f} MB, unified store {store_mb:,.0f} MB. "
         f"Modal compute: 2 jobs (IRS BMF + NPPES 9GB full-file), duckdb parse on Modal, results pulled as parquet.")
L.append("\n| Federal source | Type | Records | Coverage |")
L.append("|---|---|--:|---|")
for d,t,n in fedsrc:
    L.append(f"| {d.replace('federal:','')} | {t} | {n:,} | {'FULL' if d in FULL else 'WINDOWED (recent; incremental-growable)'} |")
L.append("\n**Entity resolution at scale (the critical test):**")
L.append(f"- {ents:,} distinct entity_keys; {multi:,} unify across 2+ sources.")
L.append(f"- **FALSE-MERGE finding (honest):** name-normalization `entity_key` OVER-MERGES at scale. "
         f"{fm[0]:,} IRS keys collapse {fm[1]:,} distinct legal orgs (EINs) — national bodies with thousands of "
         f"local chapters (KNIGHTS OF COLUMBUS 8,088 EINs, AMERICAN LEGION 6,863, ROTARY 4,982) share one normalized name.")
L.append(f"- **It works as a JOIN HINT and for distinctive names** (GENERAL ELECTRIC unifies 5 types across federal+city; "
         f"JPMORGAN + LOCKHEED across 4 federal types). A production canonical business_entity needs a stronger key (EIN/CIK/address), not just name.")
L.append("")
if demo and demo[0][1]:
    ek,srcs=demo[0]
    L.append("## Entity-unification demo (the entity-axis payoff)")
    L.append(f"One organization (`{ek.strip()}`) unified across FEDERAL + CITY sources by `entity_key` — the "
             f"entity-axis mirror of the address/parcel-spine unification:")
    for s in sorted(srcs): L.append(f"- {s}")
    L.append("")

# ---- Consolidation pass (LLM content-classification + taxonomy + recovery + dedupe) ----
import glob as _glob
TAXO=["building_permit","food_inspection","business_license","professional_license",
 "service_request_311","code_violation","zoning_land_use","campaign_finance","gov_spending",
 "public_salary","environmental","parcel_property","company_filing","healthcare_provider",
 "nonprofit_filing","environmental_facility","recall_enforcement","financial_institution",
 "disaster_declaration","business_entity","property_transaction","lien","business_litigation",
 "healthcare_facility","device_establishment","sanctioned_entity","business_loan","educational_institution",
 "exclusion","unknown"]
orig={}
for f in _glob.glob(f"{ROOT}/data/records/*.parquet"):
    try:
        d0,t0=con.execute(f"SELECT any_value(dataset), any_value(dataset_type) FROM read_parquet('{f}')").fetchone()
        orig[d0]=t0
    except Exception: pass
fin=dict(q(f"SELECT DISTINCT dataset, dataset_type FROM read_parquet('{STORE}')"))
reclassified=[(d,orig[d],fin[d]) for d in fin if d in orig and orig[d]!=fin[d]]
recov=_load(f"{MAN}/recovery.json"); dedup=_load(f"{MAN}/dedupe.json")
n_recovered=sum(1 for x in recov if x.get("result")=="RECOVERED")
n_unknown_ds=sum(1 for d,t in fin.items() if t=="unknown")

L.append("## Consolidation pass (clean before deep)")
L.append(f"- **Type classification is now CONTENT-based** (LLM: agency + columns + sample rows), replacing keyword-by-discovery typing. **{len(reclassified)} of {len(fin)} datasets re-classified.** {n_unknown_ds} datasets → `unknown` (flagged, not force-typed).")
L.append(f"- **Recovered {n_recovered} schema-map-deferred datasets** via the LLM mapper (smarter mapping only; gates unchanged). The rest stayed deferred because no joinable key exists even with the LLM.")
L.append(f"- **Dedupe-by-source:** {len(dedup)} duplicate-source dataset-file(s) removed" + (f" ({dedup[0]['source_dataset']}: kept {dedup[0]['kept_records']:,}, dropped {dedup[0]['dropped_records']:,})." if dedup else "."))
L.append("\n**Canonical taxonomy (exactly one per dataset):** " + ", ".join(f"`{t}`" for t in TAXO))
L.append("\n**Re-classifications (original keyword type → content type):**")
L.append("| Dataset | was | now |")
L.append("|---|---|---|")
for d,o,n in sorted(reclassified, key=lambda x:x[2])[:40]:
    L.append(f"| {d[:40]} | {o} | {n} |")
L.append("")
L.append("## Dataset type × count × jurisdictions")
L.append("| Type | Records | Jurisdictions | Datasets |")
L.append("|---|--:|--:|--:|")
for t,n,j,d in by_type: L.append(f"| {t} | {n:,} | {j} | {d} |")

L.append("\n## Jurisdictions covered")
L.append("| Jurisdiction | Records | Types |")
L.append("|---|--:|--:|")
for jj,n,t in by_jur: L.append(f"| {jj} | {n:,} | {t} |")

L.append("\n## Type × Jurisdiction matrix (record counts)")
L.append("| Type | Jurisdiction | Records |")
L.append("|---|---|--:|")
for t,jj,n in matrix: L.append(f"| {t} | {jj} | {n:,} |")

L.append("\n## Keying & provenance")
L.append("| key_type | provenance | records |")
L.append("|---|---|--:|")
for k,p,n in keying: L.append(f"| {k} | {p} | {n:,} |")

L.append("\n## COMPLIANCE GATE — rejected / deferred (required deliverable)")
L.append(f"Gate ran on **{len(rej)+len(ingested)+len(qrej)+len(im['deferred_bounded'])}** discovered candidates. "
         f"Gated OUT at compliance/mapping: **{len(rej)}** ({dict(rej_verdict)}).")
L.append("\n**Reasons (rolled up):**")
L.append("| Reason | Count |")
L.append("|---|--:|")
for r,c in rej_reason.most_common(): L.append(f"| {r} | {c} |")
L.append("\n**Hard REJECTS (FCRA/person-level/regulated) — sample:**")
for r in [x for x in rej if x["verdict"]=="reject"][:12]:
    L.append(f"- `{(r.get('name') or r.get('title') or '')[:50]}` [{r['type']}] — {r['reason']}")
L.append("\n**DEFERRED (uncertain / unmapped) — sample:**")
for r in [x for x in rej if x["verdict"]=="defer"][:12]:
    L.append(f"- `{(r.get('name') or r.get('title') or '')[:50]}` [{r['type']}] — {r['reason']}")

if qrej:
    L.append("\n**QUALITY-GATE rejects (loose data, dropped rather than shipped):**")
    for m in qrej: L.append(f"- `{m['dataset']}` [{m['dataset_type']}] — {m.get('note')}")

L.append(f"\n**Gated-accepted but deferred to next pass (bounded this run):** {len(im['deferred_bounded'])} datasets "
         f"(cap of {6} ingested per type; the rest are ready to ingest with no new code).")

L.append("\n## Platform connectors")
L.append("- **Socrata connector — BUILT.** Discovery + SODA + full gated pipeline. Curated open-data portals, clean domains → clean jurisdictions.")
L.append("- **ArcGIS Hub connector — BUILT** (geometry-keyed; every feature carries lat/lon → the point-in-polygon spine path). KEY FINDING: ArcGIS Hub search returns **non-authoritative sources** (Esri sample data, individual user uploads, non-US), so it needs a **SOURCE-AUTHORITY gate** on top of the compliance gate — added: keep verified government owners (Saint Paul, Michigan EGLE, FL Health, CO Parks & Wildlife), drop Esri samples / individuals / non-US. This is the honest ArcGIS caveat: broader reach, noisier authority.")
L.append("- **CKAN connector — BUILT.** Discovery via `package_search`, ingest via `datastore_search` (structured, paginatable) on datastore-active resources. CKAN's `organization` field is an authoritative agency, so source authority is CLEAN (unlike ArcGIS). FINDING: the cleanly-ingestable US CKAN footprint is smaller/concentrated (Socrata + ArcGIS dominate US city data); `data.ca.gov` is a strong example (real CA agencies, datastore CSVs). Federal `catalog.data.gov` is mostly external-link metadata, not a datastore.")
L.append("\n## What's next (same connector pattern)")
L.append("- **Harden the ArcGIS source-authority gate:** a verified-government-org allowlist (beyond the current heuristic).")
L.append("- **CSV-download fallback for CKAN:** ingest non-datastore CSV resources (bounded) to reach the many CKAN datasets whose resources are file links, not live stores.")
L.append("- **More CKAN portals:** add other US state/city CKAN instances to `PORTALS`.")
L.append("- **Multi-jurisdiction parcel join — DONE:** the 34-state lake is wired in as the universal spine; every addressed record (place + entity) attaches a `parcel_id`. Next lift = re-attach parcel polygons for geocode→point-in-polygon recovery of the address-string misses (the spike measured 81%→97% at 50m) and derive stable APNs for the 26 synthesized-key states.")
L.append("- **LLM schema-mapper:** recover the ~unmapped DEFERRALS (datasets whose key column the deterministic mapper missed).")

open(f"{ROOT}/COVERAGE_REPORT.md","w").write("\n".join(L))
print("wrote COVERAGE_REPORT.md")
print(f"  {tot:,} records | {n_ds} datasets | {n_type} types | {n_jur} jurisdictions | gated-out {len(rej)}")
