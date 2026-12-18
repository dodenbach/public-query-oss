# Public-Query — Source Map & Build Order (reconnaissance pass)

**Date:** 2026-07-26 · **This is a decision document, not data. No ingestion this pass; top candidates spot-verified with a single live call.**

**What we have:** Socrata + ArcGIS Hub + CKAN connectors, ~162k records / 81 datasets / 13 types, **almost entirely CITY open-data.** What's left out is most of the valuable, cleaner, *national* data.

**The leverage principle (how everything below is ranked):** a NATIONAL-per-connector source (one integration = nationwide coverage of an entire record type) is worth hundreds of city datasets. A single SEC EDGAR integration covers every public filer in the country; a single Chicago-permits integration covers one city. **National veins are surfaced to the top.**

---

## 1. Ranked candidate table (sorted by value × ingest-ease; national first)

Score = value(1-5) × ingest-ease(1-5). Compliance: **CLEAN** = business/entity/facility/property-level; **GATED** = business-only, careful; **EXCLUDED** = FCRA-eligibility or sensitive person-level.

| # | Source | Records | Scope | Access / format / auth | Ease | Value | Score | Compliance | Keying | Canonical type | Status |
|--:|---|---|---|---|:--:|:--:|:--:|---|---|---|---|
| 1 | **SEC EDGAR** | Public-company filings (10-K/Q, ownership, insider) | NATIONAL | Open REST+JSON + bulk, UA header, no key | 5 | 5 | **25** | CLEAN (public filings) | entity | **company_filing** (new) | **VERIFIED LIVE** |
| 2 | **NPPES** | Every healthcare provider (NPI, taxonomy, address) | NATIONAL | Open API + bulk, no key | 5 | 5 | **25** | CLEAN (public provider directory, not eligibility) | entity+place | **healthcare_provider** (new) | **VERIFIED LIVE** |
| 3 | **IRS 990 / Nonprofits** | Every US nonprofit filing (financials, officers, EIN) | NATIONAL | ProPublica API (open) or IRS BMF bulk | 4 | 5 | **20** | CLEAN (nonprofit filings) | entity | **nonprofit_filing** (new) | **VERIFIED LIVE** (ProPublica) |
| 4 | **EPA Envirofacts / ECHO** | Regulated facilities, emissions, violations, permits | NATIONAL | Open REST (JSON/XML), no key | 4 | 5 | **20** | CLEAN (facility-level) | place+entity | **environmental_facility** (new; or extend `environmental`) | **VERIFIED LIVE** |
| 5 | **openFDA** | Drug/device/food recalls + enforcement | NATIONAL | Open API, no key | 5 | 4 | **20** | CLEAN (product/company-level) | entity+standalone | **recall_enforcement** (new) | **VERIFIED LIVE** |
| 6 | **USASpending** | Federal contracts, grants, spending | NATIONAL | Open API, no key | 5 | 4 | **20** | CLEAN | entity | `gov_spending` / **federal_contract** | **VERIFIED LIVE** (already integrated) |
| 7 | **FEC** | Campaign committees, candidates, contributions | NATIONAL | Open API (DEMO_KEY works; own key for volume) | 4 | 4 | **16** | CLEAN (public political finance) | entity | `campaign_finance` | **VERIFIED LIVE** |
| 8 | **FDIC BankFind** | Every US bank (27,836), branches, financials | NATIONAL | Open API/JSON, no key | 5 | 3 | **15** | CLEAN (institution-level) | entity+place | **financial_institution** (new) | **VERIFIED LIVE** |
| 9 | **NHTSA** | Vehicle recalls, complaints, safety ratings | NATIONAL | Open API, no key | 5 | 3 | **15** | CLEAN | entity+standalone | `recall_enforcement` | **VERIFIED LIVE** |
| 10 | **OpenFEMA** | Disaster declarations, assistance, NFIP | NATIONAL | Open API, no key | 5 | 3 | **15** | CLEAN (govt program / area-level) | place+standalone | **disaster_declaration** (new; or `environmental`) | **VERIFIED LIVE** |
| 11 | **SoS business-entity filings** | Every registered business, all 50 states | STATE (×50, standardizable) | Mostly per-state portals; some bulk (CA etc.); OpenCorporates aggregates (ToS/paid) | 2 | 5 | **10** | CLEAN (business entity) | entity | **business_entity** (new) | DOCUMENTED, UNVERIFIED |
| 12 | **Recorder deeds/mortgages/liens** | Property transfers, liens, encumbrances | per-COUNTY (national in aggregate) | County records; we already run the parcel spine + NYC ACRIS | 2 | 5 | **10** | CLEAN (property-level) | place | `parcel_property` | PARTIAL (the lake) |
| 12 | **SAM.gov Entity** | Federal-registered entities (contractors) | NATIONAL | API, **key required** | 3 | 4 | **12** | CLEAN (business entity) | entity | **business_entity** | DOCUMENTED, UNVERIFIED (key) |
| 13 | **USPTO (patents+trademarks)** | Patents, trademarks, assignees | NATIONAL | PatentsView API (moved, key) / bulk | 3 | 4 | **12** | CLEAN (IP filings) | entity | **patent_trademark** (new) | DOCUMENTED, UNVERIFIED (endpoint moved) |
| 14 | **OSHA / DOL enforcement** | Workplace inspections, violations | NATIONAL | Bulk download (enforcedata.dol.gov), not a live API | 3 | 4 | **12** | CLEAN (establishment-level) | place+entity | **workplace_inspection** (new) | DOCUMENTED (bulk, not API) |
| 15 | **Professional/occupational licenses** | Licensed contractors, nurses, etc. | STATE (×50) | Mixed: some open (Socrata), many per-state scrape | 3 | 3 | **9** | CLEAN (license lookup) | entity | `professional_license` | PARTIAL (already ingest a few) |
| 16 | **State procurement / checkbook** | State vendor payments, contracts | STATE | Some Socrata/CKAN (already have several) | 3 | 3 | **9** | CLEAN | entity | `gov_spending` | PARTIAL |
| 17 | **OpenStates** | Bills, legislators, votes, all 50 states | NATIONAL | API, **key required** (403 without) | 3 | 3 | **9** | CLEAN (public legislation) | entity+standalone | **legislation** (new) | DOCUMENTED, UNVERIFIED (key) |
| 18 | **FMCSA (SAFER)** | Motor carriers, safety ratings | NATIONAL | API (key) / bulk | 3 | 3 | **9** | CLEAN (carrier registry) | entity | `business_entity` | DOCUMENTED, UNVERIFIED (key) |
| 19 | **NCUA** | Credit unions | NATIONAL | API/bulk | 4 | 2 | **8** | CLEAN (institution-level) | entity | `financial_institution` | DOCUMENTED, UNVERIFIED |
| 20 | **UCC lien filings** | Commercial secured-lending liens | STATE (×50) | Per-state, some bulk | 2 | 3 | **6** | CLEAN (business liens) | entity | **ucc_lien** (new) | DOCUMENTED, UNVERIFIED |
| 21 | **DOL WARN** | Mass-layoff notices | STATE-aggregated | Per-state bulk/scrape | 2 | 3 | **6** | CLEAN (business notices) | entity | **warn_notice** (new) | DOCUMENTED, UNVERIFIED |
| 22 | **State lobbying + campaign finance** | State-level political finance | STATE | Per-state portals; some Socrata | 2 | 3 | **6** | CLEAN | entity | `campaign_finance` | PARTIAL |
| 23 | **CKAN CSV-download fallback** | data.gov external-link datasets we skipped | NATIONAL catalog | Download + parse CSV (variable) | 2 | 3 | **6** | gated by our compliance gate | mixed | various | DOCUMENTED (the fallback we flagged) |
| 24 | **OpenGov / ClearGov** | Municipal budgets/spending transparency | CITY (many) | Some APIs | 3 | 2 | **6** | CLEAN | entity | `gov_spending` | DOCUMENTED, UNVERIFIED |
| 25 | **FAA aircraft registry** | Registered aircraft + owners | NATIONAL | Bulk download | 3 | 2 | **6** | CLEAN (registration) | entity | `business_entity` | DOCUMENTED, UNVERIFIED |
| 26 | **Legistar / Granicus** | Council agendas, legislation | CITY | Per-instance API | 2 | 2 | **4** | CLEAN | standalone | `legislation` | DOCUMENTED |
| 27 | **Business court dockets / bankruptcy** | Business litigation, business bankruptcy | NATIONAL (PACER) / STATE | PACER (paid, ToS); state varies | 1 | 3 | **3** | **GATED** (business-entity only; person-level EXCLUDED) | entity | **business_litigation** (new, gated) | DOCUMENTED |
| 28 | **Accela / Tyler / Granicus permit systems** | Permits/licensing (vendor systems) | CITY | Mostly NO open API | 1 | 2 | **2** | CLEAN | place | existing | DOCUMENTED (hard, no API) |

---

## 2. NEW CANONICAL TYPES NEEDED

The current taxonomy is city-record shaped. The national veins need new entity-centric types:

- **company_filing** — SEC EDGAR public-company filings
- **healthcare_provider** — NPPES NPI registry
- **nonprofit_filing** — IRS 990 / exempt-org filings
- **business_entity** — SoS filings, SAM.gov, FMCSA, FAA (the entity backbone; the join key for everything else)
- **patent_trademark** — USPTO
- **recall_enforcement** — openFDA, NHTSA, CPSC
- **financial_institution** — FDIC, NCUA
- **environmental_facility** — EPA ECHO/Envirofacts (or extend existing `environmental`)
- **workplace_inspection** — OSHA/DOL
- **ucc_lien** — state UCC filings
- **warn_notice** — DOL WARN layoffs
- **legislation** — OpenStates, Legistar
- **disaster_declaration** — OpenFEMA (or fold into `environmental`)
- **business_litigation** — business court/bankruptcy (GATED, business-only)

`federal_contract` can stay folded into `gov_spending`.

---

## 3. EXCLUDED list (compliance — non-negotiable)

These are NOT to be ingested; the reason is FCRA-eligibility use or sensitive person-level data:

- **Person-level criminal / arrest records** — FCRA (employment/housing screening).
- **Inmate rosters / booking logs** — person-level screening.
- **Voter files / registration** — regulated use.
- **Person-level civil / court / eviction dockets** — FCRA; only aggregate or property-level "a filing exists" is permissible, and that is deferred.
- **Personal bankruptcy (PACER, individual debtors)** — person financial/credit eligibility. (Business bankruptcy is GATED, not excluded.)
- **Individual credit / financial-account data** — FCRA.
- **Sealed / juvenile records** — legally restricted.
- **Any source whose ToS prohibits bulk access/scraping** — e.g. PACER person-level, OpenCorporates bulk resale.

**Boundary notes (why some person-named sources are CLEAN):** NPPES (individual providers) and professional licenses name individuals but are *public professional directories / license lookups*, not used for FCRA eligibility → CLEAN. FEC/campaign finance names contributors but is *public political finance* → CLEAN. The test is always: *is this used to decide a person's employment/housing/credit/insurance eligibility?* If yes, EXCLUDED.

---

## 4. Build order & rationale

**#1 — FEDERAL-API CONNECTOR (build first; the biggest clean national vein).** 10 national sources are VERIFIED LIVE, open, and clean, and one connector covers each record type *nationwide*. This is the single highest-leverage move: it multiplies coverage by whole entity classes (every public company, every provider, every nonprofit, every regulated facility) instead of one city at a time. Start with the no-key, JSON, verified set: **SEC EDGAR, NPPES, IRS 990, EPA, openFDA, USASpending, FEC, FDIC, NHTSA, OpenFEMA.** Add SAM.gov / USPTO / OpenStates once keys are obtained. These are entity-keyed, so they also become the **entity backbone** that the existing place-keyed city data joins against.

**#2 — STATE-REGISTRY CONNECTOR (the entity backbone).** Secretary-of-State business-entity filings (business_entity) is the highest *value* source on the board (score-capped only by per-state ingest difficulty). It is the master entity table that makes every other entity-keyed source joinable. Per-state and heterogeneous, so it's a standardization project, but it is the structural keystone. Pair with professional-licensing and UCC as the same connector matures.

**#3 — COMPLIANCE-GATED RECORDER / COURT (business-only).** Recorder deeds/liens are CLEAN and we already run the spine, extend county coverage. Business court/bankruptcy is GATED (business-entity only; all person-level EXCLUDED) and low ease, so it's later and careful.

**#4 — MUNICIPAL FALLBACKS (lowest leverage).** CKAN CSV-download fallback recovers the data.gov external-link datasets we skipped; OpenGov/Legistar/Accela are per-city and mostly API-poor. Do these opportunistically, not as a priority.

**One-line thesis:** we built the city layer; the *national federal-API layer is the biggest untapped, cleanest, highest-leverage vein*, and it doubles as the entity backbone. Build the federal connector first.

---

### Verification honesty
- **VERIFIED LIVE (single real call, machine-readable confirmed):** SEC EDGAR, NPPES, IRS 990 (ProPublica), EPA Envirofacts, openFDA, USASpending, FEC, FDIC, NHTSA, OpenFEMA.
- **DOCUMENTED, UNVERIFIED (real sources; spot-call blocked by key/moved endpoint/bulk-only, not confirmed this pass):** SAM.gov (key), USPTO/PatentsView (endpoint moved + key), OSHA/DOL (bulk, not API), OpenStates (key), FMCSA (key), NCUA, FAA, SoS filings, UCC, WARN, OpenGov, Legistar, business court.
- Nothing theoretical is listed as confirmed.
