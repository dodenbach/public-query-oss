#!/usr/bin/env python3
"""
SOURCE REGISTRY — the ingestion roadmap AND the product coverage manifest.
One row per source: how we reach it, what it produces, whether it joins, whether
it's redistributable, and its status. Auto-derives LIVE rows from the actual store
(so the manifest can't drift from reality), then appends the platform meta-rows and
the honest DEFERRALS. Emits data/source_registry.json.

Fields (per the platform conventions):
  name, provider, access_method{no_key_rest|platform_api|keyed_rest|bulk_download|
    scrape_waf}, auth, base_url, platform, dataset_id, refresh_cadence,
  licensing_status{open_redistributable|restricted|unknown}  <- REDISTRIBUTION GATE,
  canonical_types, join_keys{entity|parcel|both|none}, status{mapped|wired|live}, notes
"""
import os, json, duckdb
HERE=os.path.dirname(os.path.abspath(__file__)); ROOT=os.path.dirname(HERE)
STORE=f"{ROOT}/data/records.parquet"; PMAP=f"{ROOT}/data/parcel_map.parquet"; DATA=f"{ROOT}/data"; MAN=f"{DATA}/manifests"

# access_method + provider + refresh per dataset-prefix (LIVE rows are derived from the store)
def _classify(dataset):
    if dataset.startswith("federal:"):
        src=dataset.split(":",1)[1]
        bulk={"irs_990","nppes","fdic","sec_edgar","sba_ppp","sam_entity","sam_exclusions"}
        keyed={"college_scorecard"}
        return ("US Federal agency",
                "bulk_download" if src in bulk else "keyed_rest" if src in keyed else "no_key_rest",
                "api.data.gov key" if src in keyed else "none",
                "live", "US-government public-domain (17 USC 105)")
    if dataset.startswith("state_sos:"):
        return ("State Secretary of State / business registry","platform_api","none","live","Official SoS open data (Socrata-hosted)")
    if dataset.startswith("recorder:"):
        return ("County/State recorder or assessor","platform_api","none","live","Official recorder/assessor open data")
    if dataset.startswith("arcgis:"):
        return ("ArcGIS Hub (Esri) — gov owner","platform_api","none","live","ArcGIS Hub open data (source-authority gated)")
    if dataset.startswith("ckan:"):
        return ("CKAN portal (state/agency)","platform_api","none","live","CKAN open data portal")
    # socrata city/state
    return ("Socrata (Tyler Data & Insights) portal","platform_api","none","live","Socrata open data portal")

def derive_live():
    con=duckdb.connect()
    # join_keys per dataset: does it resolve to a parcel and/or an entity?
    rows=con.execute(f"""
      WITH r AS (SELECT dataset, any_value(dataset_type) dtype, count(*) n,
                        any_value(source_license) lic, any_value(source_url) url,
                        sum(CASE WHEN entity_key IS NOT NULL AND entity_key<>'' THEN 1 ELSE 0 END) ent
                 FROM read_parquet('{STORE}') GROUP BY dataset),
           p AS (SELECT dataset, sum(CASE WHEN parcel_id IS NOT NULL THEN 1 ELSE 0 END) par
                 FROM read_parquet('{PMAP}') GROUP BY dataset)
      SELECT r.dataset, r.dtype, r.n, r.lic, r.url, r.ent, coalesce(p.par,0) par
      FROM r LEFT JOIN p USING(dataset) ORDER BY r.n DESC""").fetchall()
    out=[]
    for ds,dtype,n,lic,url,ent,par in rows:
        provider,access,_jk,status,note=_classify(ds)
        jk = "both" if (ent>0 and par>0) else "parcel" if par>0 else "entity" if ent>0 else "none"
        out.append({"name":ds,"provider":provider,"access_method":access,"auth":"none",
            "base_url":url,"platform":("Socrata" if access=="platform_api" and ds.count(":")>=1 and not ds.startswith(("state_sos","recorder")) else None),
            "dataset_id":ds.split(":")[-1] if ":" in ds else None,"refresh_cadence":"on-demand pull (bounded sample)" if n<=6000 and not ds.startswith("federal:") else "live",
            "licensing_status":"open_redistributable","canonical_types":[dtype],
            "join_keys":jk,"status":status,"records":n,"notes":note})
    return out

# ---- PLATFORM meta-rows (the leverage): one adapter -> thousands of datasets ----
PLATFORMS=[
 {"name":"Socrata (Tyler Data & Insights)","provider":"Tyler Technologies + gov publishers","access_method":"platform_api",
  "auth":"none (app token optional for rate)","base_url":"https://api.us.socrata.com/api/catalog/v1","platform":"Socrata","dataset_id":None,
  "refresh_cadence":"live (SODA per dataset)","licensing_status":"open_redistributable","canonical_types":["*"],"join_keys":"both",
  "status":"live","catalog_datasets":"10,000+ (US discovery API; caps display at 10k/query)","notes":"Adapter LIVE (socrata_connector.py). Add a dataset = a registry row, no new code."},
 {"name":"CKAN","provider":"data.gov + state/agency CKAN portals","access_method":"platform_api",
  "auth":"none","base_url":"/api/3/action/package_search + datastore_search","platform":"CKAN","dataset_id":None,
  "refresh_cadence":"live (datastore per resource)","licensing_status":"open_redistributable","canonical_types":["*"],"join_keys":"both",
  "status":"live","catalog_datasets":"data.ca.gov 4,520 (live-verified); data.gov ~300k documented (action API returned 404 this pass — endpoint moved, re-verify)","notes":"Adapter LIVE (ckan_connector.py). data.gov endpoint needs re-discovery."},
 {"name":"ArcGIS Hub (Esri)","provider":"Esri + gov publishers","access_method":"platform_api",
  "auth":"none","base_url":"https://hub.arcgis.com/api/v3/datasets","platform":"ArcGIS","dataset_id":None,
  "refresh_cadence":"live (FeatureServer GeoJSON)","licensing_status":"open_redistributable (source-authority gated)","canonical_types":["*"],"join_keys":"both",
  "status":"live","catalog_datasets":"21,106,849 items (live-verified 2026-07-27)","notes":"Adapter LIVE (arcgis_hub_connector.py). Needs source-authority gate (drop Esri samples / individuals / non-US)."},
]

# ---- DEFERRED (verified this pass; the redistribution GATE + access buckets) ----
DEFERRED=[
 {"name":"SBA PPP + 7(a)/504 FOIA","provider":"US Small Business Administration","access_method":"bulk_download","auth":"none",
  "base_url":"https://data.sba.gov/dataset/ppp-foia","platform":None,"dataset_id":"ppp-foia","refresh_cadence":"Modal job (scheduled) — WIRED this pass",
  "licensing_status":"open_redistributable","canonical_types":["business_loan"],"join_keys":"both","status":"wired",
  "notes":"Business-level loans w/ borrower name+address. Modal job modal_sba.py; bounded verified sample loaded, full national on schedule."},
 {"name":"USPTO (PatentsView / TSDR)","provider":"US Patent & Trademark Office","access_method":"keyed_rest","auth":"API key (X-Api-Key)",
  "base_url":"https://search.patentsview.org/api/v1","platform":None,"dataset_id":None,"refresh_cadence":"live once keyed",
  "licensing_status":"open_redistributable","canonical_types":["patent_trademark"],"join_keys":"entity","status":"mapped",
  "notes":"Data is public-domain; PatentsView now key-gated, assignment-api host down, TSDR 401. NEED: PatentsView API key. Bulk red-book = Modal alt."},
 {"name":"FCC (ECFS / License View)","provider":"Federal Communications Commission","access_method":"keyed_rest","auth":"api.data.gov key (RECEIVED)",
  "base_url":"https://publicapi.fcc.gov","platform":None,"dataset_id":None,"refresh_cadence":"n/a",
  "licensing_status":"open_redistributable","canonical_types":["fcc_license"],"join_keys":"entity","status":"blocked",
  "notes":"api.data.gov key obtained + tested: it unlocks FCC ECFS = public COMMENT filings whose filers are PERSON-LEVEL -> EXCLUDED by compliance (not ingested). The clean entity data (ULS License View) is separately WAF-blocked (403) and does NOT accept the api.data.gov key. FCC clean-entity data remains blocked; ULS bulk download = a Modal candidate."},
 {"name":"College Scorecard (US Dept of Education)","provider":"US Department of Education","access_method":"keyed_rest","auth":"api.data.gov key (RECEIVED)",
  "base_url":"https://api.data.gov/ed/collegescorecard/v1/schools","platform":None,"dataset_id":None,"refresh_cadence":"live (keyed)",
  "licensing_status":"open_redistributable","canonical_types":["educational_institution"],"join_keys":"both","status":"live",
  "notes":"UNLOCKED by the api.data.gov key this pass. 6,273 US degree-granting institutions, street address + geo -> dual-keyed. The clean win from the api.data.gov key."},
 {"name":"FMCSA QCMobile (motor carriers)","provider":"Federal Motor Carrier Safety Admin","access_method":"keyed_rest","auth":"webKey",
  "base_url":"https://mobile.fmcsa.dot.gov/qc/services","platform":None,"dataset_id":None,"refresh_cadence":"live once keyed; SAFER census = bulk/Modal",
  "licensing_status":"open_redistributable","canonical_types":["motor_carrier"],"join_keys":"both","status":"mapped",
  "notes":"Live API needs a free webKey. NEED: FMCSA QCMobile webKey. SAFER census bulk = Modal alt."},
 {"name":"SAM.gov Entity (public extract)","provider":"GSA / SAM.gov","access_method":"bulk_download","auth":"non-federal api.sam.gov key (public extract only)",
  "base_url":"https://api.sam.gov/data-services/v1/extracts?fileType=ENTITY&sensitivity=PUBLIC&frequency=MONTHLY","platform":None,"dataset_id":"SAM_PUBLIC_MONTHLY_V2","refresh_cadence":"monthly (Modal job modal_sam.py)",
  "licensing_status":"open_redistributable","canonical_types":["business_entity"],"join_keys":"both","status":"live",
  "notes":"WIRED: the PUBLIC monthly entity extract (146MB ZIP) downloads with a NON-FEDERAL key in ONE request (rate cap irrelevant). 760,273 active public entities -> UEI/DUNS crosswalk feeds the resolver (name+address -> UEI HIGH lift). NO-PUBLIC-DISPLAY + person POC fields excluded. The api-enumeration path stays non-viable (~10/day)."},
 {"name":"SAM.gov Exclusions (debarment)","provider":"GSA / SAM.gov","access_method":"bulk_download","auth":"non-federal key (public extract)",
  "base_url":"https://api.sam.gov/data-services/v1/extracts?fileType=EXCLUSION&sensitivity=PUBLIC","platform":None,"dataset_id":"SAM_Exclusions_Public_V2","refresh_cadence":"daily (Modal job modal_sam.py::sam_exclusions)",
  "licensing_status":"open_redistributable","canonical_types":["exclusion"],"join_keys":"entity","status":"live",
  "notes":"WIRED via the same public-extract mechanism. 35,196 entity-level exclusions (Individuals DROPPED); 97% carry a UEI -> auto-attach to the business via the crosswalk, surfacing debarment status alongside the full profile (KYB flag)."},
 {"name":"NCUA (credit unions)","provider":"National Credit Union Admin","access_method":"bulk_download","auth":"none",
  "base_url":"https://ncua.gov/analysis/credit-union-corporate-call-report-data","platform":None,"dataset_id":None,"refresh_cadence":"Modal job (queued)",
  "licensing_status":"open_redistributable","canonical_types":["financial_institution"],"join_keys":"both","status":"mapped",
  "notes":"No live JSON API; call-report bulk. Modal candidate (queued)."},
 {"name":"FAA aircraft registry","provider":"Federal Aviation Administration","access_method":"bulk_download","auth":"none",
  "base_url":"https://registry.faa.gov/database/ReleasableAircraft.zip","platform":None,"dataset_id":None,"refresh_cadence":"Modal job (queued)",
  "licensing_status":"open_redistributable","canonical_types":["business_entity"],"join_keys":"both","status":"mapped",
  "notes":"Releasable aircraft DB = no-key bulk ZIP of CSVs (owner+address). Modal candidate (queued). Exclude individual owners at the adapter."},
 {"name":"State SoS full-depth (NY/PA/OR/FL) — staged on Modal volume","provider":"NY/PA/OR Depts of State + FL Div of Corporations","access_method":"platform_api",
  "auth":"none (Socrata) / public SFTP (FL)","base_url":"modal volume pq-federal-bulk: soc_{ny,pa,or,fl}_sos.parquet","platform":"Socrata + FL SFTP","dataset_id":None,"refresh_cadence":"Modal (modal_socrata_bulk.py + modal_fl_sos.py)",
  "licensing_status":"open_redistributable","canonical_types":["business_entity"],"join_keys":"both","status":"live",
  "notes":"FULL DEPTH: NY 4,253,754 + PA 2,334,925 + OR 562,315 + FL 4,109,232 active entities, staged on the Modal volume (durable store); the local store keeps the sample subset (disk discipline). Density measured over the FULL staged store via modal_density.py. FL via the state's PUBLIC SFTP cordata.zip (fixed-width; officers/individuals never read)."},
 {"name":"California SoS business entities","provider":"California Secretary of State","access_method":"keyed_rest","auth":"PAID (Master Unload $100+ / paid API key)",
  "base_url":"https://bizfileonline.sos.ca.gov","platform":None,"dataset_id":None,"refresh_cadence":"n/a",
  "licensing_status":"restricted","canonical_types":["business_entity"],"join_keys":"both","status":"deferred",
  "notes":"REDISTRIBUTION/ACCESS GATE: CA does NOT offer a free public bulk extract — bulk is a paid 'Master Unload' ($100 data / $800 images) and the API needs a paid subscription key. Search-only is free. Deferred honestly (not a free public source, unlike NY/PA/OR/FL)."},
 {"name":"OpenCorporates (bulk)","provider":"OpenCorporates Ltd (aggregator)","access_method":"keyed_rest","auth":"paid key",
  "base_url":"https://api.opencorporates.com","platform":None,"dataset_id":None,"refresh_cadence":"n/a",
  "licensing_status":"restricted","canonical_types":["business_entity"],"join_keys":"entity","status":"mapped",
  "notes":"REDISTRIBUTION GATE = FAIL: reseller ToS forbids bulk resale. NOT ingested; go to the primary SoS registries instead."},
]

# ---- GOVERNMENT/LEGAL quadrant (staged on the Modal volume; measured over the full store) ----
GOVLEGAL=[
 {"name":"CourtListener / RECAP — business litigation","provider":"Free Law Project","access_method":"no_key_rest","auth":"none",
  "base_url":"https://www.courtlistener.com/api/rest/v4","platform":None,"dataset_id":"search?type=r","refresh_cadence":"live (daily RECAP)",
  "licensing_status":"open_redistributable","canonical_types":["business_litigation"],"join_keys":"entity","status":"live (Modal volume)",
  "notes":"COMPLIANCE: nature-of-suit WHITELIST (commercial only — contract/IP/antitrust/securities/banking/RICO/franchise); only BUSINESS-token parties kept, person parties DROPPED (no person index). Civil-rights/prisoner/immigration/habeas/PI/family/criminal NOS never queried. Entity-link = business party NAME-bridge to strong-ID businesses (31%). PARTY-ADDRESS ENRICHMENT verified INFEASIBLE 2026-07-29 (COURTLISTENER_API_KEY present + working): the CourtListener Party model exposes no party address (0/19 business parties in a 15-docket sample); only Attorney.contact_raw (law-firm office) exists -> unusable without false-merge. 31% name-bridge is the precision-safe ceiling."},
 {"name":"CourtListener / RECAP — business bankruptcy","provider":"Free Law Project","access_method":"no_key_rest","auth":"none",
  "base_url":"https://www.courtlistener.com/api/rest/v4","platform":None,"dataset_id":"search?type=r (bankruptcy courts)","refresh_cadence":"live",
  "licensing_status":"open_redistributable","canonical_types":["business_bankruptcy"],"join_keys":"entity","status":"live (Modal volume)",
  "notes":"COMPLIANCE: Chapter 11 (business reorganization) ONLY + business-token debtor. Chapters 7/12/13 (personal/farmer/wage-earner) EXCLUDED."},
 {"name":"Congress.gov — federal legislation","provider":"Library of Congress / GPO","access_method":"keyed_rest","auth":"api.data.gov key (in .env.local)",
  "base_url":"https://api.congress.gov/v3","platform":None,"dataset_id":"bill","refresh_cadence":"live",
  "licensing_status":"open_redistributable","canonical_types":["legislation"],"join_keys":"none","status":"live (Modal volume)",
  "notes":"Standalone subject (bills/resolutions). Sponsor PERSON names never indexed. Entity-linked only where a business is named in the measure text (a later refinement)."},
 {"name":"Federal Register — rulemaking","provider":"US Office of the Federal Register / GPO","access_method":"no_key_rest","auth":"none",
  "base_url":"https://www.federalregister.gov/api/v1","platform":None,"dataset_id":"documents (type=RULE)","refresh_cadence":"live (daily)",
  "licensing_status":"open_redistributable","canonical_types":["regulation"],"join_keys":"none","status":"live (Modal volume)",
  "notes":"Final rules; issuing agency in attributes. Standalone + agency; company-named rules are an entity-link refinement."},
 {"name":"Senate LDA — lobbying disclosures","provider":"US Senate Office of Public Records","access_method":"no_key_rest","auth":"none (anonymous rate-limited)",
  "base_url":"https://lda.senate.gov/api/v1","platform":None,"dataset_id":"filings","refresh_cadence":"live (quarterly filings)",
  "licensing_status":"open_redistributable","canonical_types":["lobbying_disclosure"],"join_keys":"entity","status":"live (Modal volume)",
  "notes":"Registrant carries name+FULL address = the graph-THICKENER (merges to SAM/SoS via name+address); client carries name+state (weaker). Lobbyist PERSON names never indexed. DEEPENED 2026-07-29 with LDA_API_KEY (Authorization: Token) — lifts the anonymous 50-cap; auth still needs a FILTER param (filing_year) + page_size stays 25, so page across recent years."},
 {"name":"USASpending assistance (grants)","provider":"US Treasury / USASpending.gov","access_method":"no_key_rest","auth":"none",
  "base_url":"https://api.usaspending.gov/api/v2","platform":None,"dataset_id":"search/spending_by_award (assistance 02-05)","refresh_cadence":"live (daily)",
  "licensing_status":"open_redistributable","canonical_types":["federal_assistance"],"join_keys":"entity","status":"live (Modal volume)",
  "notes":"Recipient carries a UEI -> AUTO-ATTACHES to the canonical entity via the SAM/UEI path (100% linking in sample, vs 31% name-bridge for court records). COMPLIANCE: org recipients with a UEI only; individuals / MULTIPLE-RECIPIENTS / REDACTED-PII dropped. GOTCHA: USASpending blocks datacenter/Modal IPs -> fetched locally, CANON parquet uploaded to the volume. Loans (07-08) are a separate award group whose search endpoint omits UEI -> deferred; 'Award Amount' sort throws 500s -> sort by 'Award ID'."},
 {"name":"Grants.gov opportunities","provider":"US HHS / Grants.gov","access_method":"no_key_rest","auth":"none",
  "base_url":"https://api.grants.gov/v1/api","platform":None,"dataset_id":"search2 (posted)","refresh_cadence":"live",
  "licensing_status":"open_redistributable","canonical_types":["grant_opportunity"],"join_keys":"none","status":"live (Modal volume)",
  "notes":"Posted grant solicitations = standalone subject (no recipient yet, so no entity edge). The award side (who won) is covered by USASpending assistance."},
 {"name":"State WARN layoff notices (TX, OR)","provider":"TX Workforce Commission + OR Employment Dept","access_method":"platform_api","auth":"none (Socrata)",
  "base_url":"data.texas.gov / data.oregon.gov","platform":"Socrata","dataset_id":"8w53-c4f6 / ijbz-jpx8","refresh_cadence":"live",
  "licensing_status":"open_redistributable","canonical_types":["warn_notice"],"join_keys":"entity","status":"live (Modal volume)",
  "notes":"Company + city + jobs + date; establishment-level, joins by NAME (no UEI) via the name-candidate bridge (5.9% hit a SAM/SEC business — job-site names are often small firms not in SAM). DEFERRED: CA/NY/most states publish WARN as PDF/HTML, not a clean API."},
 {"name":"FMCSA motor carrier census","provider":"Federal Motor Carrier Safety Admin","access_method":"platform_api","auth":"none (Socrata)",
  "base_url":"data.transportation.gov","platform":"Socrata","dataset_id":"kjg3-diqy","refresh_cadence":"live",
  "licensing_status":"open_redistributable","canonical_types":["motor_carrier"],"join_keys":"entity","status":"live (Modal volume)",
  "notes":"2.08M carriers; legal_name + physical address + DOT# → name+address join (+ name-bridge to SAM). Public commercial-carrier registry (establishment-level, like NPPES). ENRICHED 2026-07-29 with QCMobile safety rating / allowedToOperate (FMCSA_WEBKEY via pubquery-keys, bounded DOT# sample; most carriers are 'not rated' = null, formal ratings are a minority)."},
 {"name":"FAA aircraft registry","provider":"Federal Aviation Administration","access_method":"bulk_download","auth":"none",
  "base_url":"https://registry.faa.gov/database/ReleasableAircraft.zip","platform":None,"dataset_id":"MASTER.txt","refresh_cadence":"weekly bulk",
  "licensing_status":"open_redistributable","canonical_types":["aircraft_registration"],"join_keys":"entity","status":"live (Modal volume)",
  "notes":"73MB bulk ZIP. BUSINESS owners only (TYPE REGISTRANT 2/3/7/8 = partnership/corp/LLC/non-citizen-corp; 1=Individual, 4=Co-Owned, 5=Gov EXCLUDED). Deduped to one edge per owner (name+address, aircraft count). GOTCHA: HEAD 503s, server flaky → fetched locally + CANON parquet uploaded via 'modal volume put'."},
 {"name":"ClinicalTrials.gov","provider":"NIH / National Library of Medicine","access_method":"no_key_rest","auth":"none",
  "base_url":"https://clinicaltrials.gov/api/v2","platform":None,"dataset_id":"studies (LeadSponsorClass=INDUSTRY)","refresh_cadence":"live",
  "licensing_status":"open_redistributable","canonical_types":["clinical_trial"],"join_keys":"entity","status":"live (Modal volume)",
  "notes":"131k INDUSTRY-sponsored trials; lead sponsor = business (INDUSTRY class only → no individual/academic-person sponsors). Sponsor name = the entity edge (name-bridge; no address in the record)."},
 {"name":"OSHA workplace enforcement / inspections","provider":"US DOL / OSHA","access_method":"keyed_rest","auth":"apiprod.dol.gov key (free registration)",
  "base_url":"https://data.dol.gov","platform":None,"dataset_id":"osha_inspection","refresh_cadence":"n/a",
  "licensing_status":"open_redistributable","canonical_types":["workplace_inspection"],"join_keys":"entity","status":"deferred (endpoint erroring)",
  "notes":"DEFERRED (key-valid, endpoint-erroring): DOL_API_KEY is VALID — the v4/datasets catalog lists the OSHA 'inspection' + 'violation' datasets fine. But the data route /v4/get/agencies/{agency}/{endpoint} returns a universal HTTP 500 'ensure the agency name in the URL path is correct' for EVERY agency/endpoint tried, including the documented WHD/whisard example -> apiprod.dol.gov get endpoint malfunctioning this pass, not resolvable. Retry later or use the OSHA data.gov bulk mirror."},
 {"name":"USPTO patents (Open Data Portal)","provider":"US Patent & Trademark Office","access_method":"keyed_rest","auth":"USPTO_API_KEY (X-API-KEY) via Modal Secret pubquery-keys",
  "base_url":"https://api.uspto.gov/api/v1","platform":None,"dataset_id":"patent/applications/search","refresh_cadence":"live",
  "licensing_status":"open_redistributable","canonical_types":["patent_trademark"],"join_keys":"entity","status":"live (Modal volume)",
  "notes":"LIVE via USPTO ODP key. Patent APPLICANT (assignee = business) = the entity edge; individual inventors (inventorBag) NEVER indexed; business-token filter drops person applicants. name+address join (+ name-bridge for big assignees). TRADEMARKS deferred sub-gap: the ODP trademark search is not on api.uspto.gov (403 route) — needs TSDR (tsdrapi.uspto.gov, separate)."},
 {"name":"USPTO trademarks (ODP bulk TRCFECO2)","provider":"US Patent & Trademark Office","access_method":"keyed_bulk","auth":"USPTO_API_KEY (X-API-KEY) via Modal Secret pubquery-keys",
  "base_url":"https://api.uspto.gov/api/v1/datasets/products/files/TRCFECO2","platform":None,"dataset_id":"TRCFECO2 (case_file + owner CSVs, 2023 vintage)","refresh_cadence":"annual",
  "licensing_status":"open_redistributable","canonical_types":["patent_trademark"],"join_keys":"entity","status":"live (Modal volume)",
  "notes":"LIVE via the same ODP key (bulk products route works where the TM search route 403s). Full corpus 12.69M case files 1884..2024-03 -> 9.46M marks with a BUSINESS owner (current owner = max own_type_cd): individuals excluded BY LEGAL-ENTITY CODE (cd=1) plus business-token backstop for partnership/sole-prop/unknown codes; 5.57M REGISTERED (registration DATE is authoritative — registration_no uses '0000000' placeholders). Filing + registration dates retained per mark (IP time axis). 99.5% merge to a canonical entity (name+address MEDIUM; 100k lift to strong-ID via SAM). Honest bound: 2023 vintage ends 2024-03; the daily XML (TRTDXFAP) is the freshness gap."},
]

def main():
    live=derive_live()
    registry={"generated_note":"auto-derived LIVE rows from the store + parcel_map; platform + gov/legal + deferred rows curated.",
              "live_sources":live, "platforms":PLATFORMS, "government_legal":GOVLEGAL, "deferred":DEFERRED}
    json.dump(registry, open(f"{DATA}/source_registry.json","w"), indent=1)
    from collections import Counter
    jk=Counter(r["join_keys"] for r in live); st=Counter(r["status"] for r in live)
    lic=Counter(r["licensing_status"] for r in live)
    print(f"SOURCE REGISTRY -> {DATA}/source_registry.json")
    print(f"  LIVE sources: {len(live)} | join_keys {dict(jk)} | licensing {dict(lic)}")
    print(f"  PLATFORM meta-rows: {len(PLATFORMS)} (Socrata / CKAN / ArcGIS)")
    print(f"  DEFERRED/mapped: {len(DEFERRED)}")
    redistr_fail=[d['name'] for d in DEFERRED if d['licensing_status']!='open_redistributable']
    print(f"  REDISTRIBUTION GATE fails (NOT exposed): {redistr_fail}")

if __name__=="__main__": main()
