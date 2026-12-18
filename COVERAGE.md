# PublicQuery coverage — the truthful map

Generated from the **live served surface** (`/datasets`, after the license gate and
suppression). Regenerate with `python scripts/coverage_map.py` after any data change.

**197,912,640 records · 53 record types · 29 states with state/local data**

## The one distinction that matters

- **Nationwide (federal)** — a US-federal source covering all 50 states by construction.
- **Pocketed (state/local)** — specific jurisdictions we have loaded. NOT the country.
- **Mixed** — federal source *and* state pockets in one type; easiest to overstate.

## APPROVED claim

> Nationwide coverage for 31 federal record types. State and local record types cover 29 states (AZ, CA, CO, CT, DC, DE, FL, GA, HI, IA, IL, IN, LA, MA, MD, MI, MN, MO, NC, NJ, NY, OH, OR, PA, RI, SD, TX, VA, WA) and are expanding.

## NEVER say

- nationwide/50-state coverage for any state or local type (business licenses, permits, deeds, liens, evictions) — those are specific jurisdictions, not the country
- 'nationwide business entity data' — the nationwide part is the federal SAM registry (federal-contractor registrants only); general business registrations are the state SoS registries and cover a handful of states

## Mixed types — use this exact wording

**`business_entity`** (20,346,353) — Nationwide for the federal source (753,005 records); state/local coverage is 9 state(s): CO, CT, FL, HI, IA, NY, OR, PA, TX (19,593,348 records).

**`campaign_finance`** (1,514) — Nationwide for the federal source (40 records); state/local coverage is 1 state(s): NY (1,474 records).

**`gov_spending`** (11,262) — Nationwide for the federal source (5,262 records); state/local coverage is 2 state(s): GA, OH (6,000 records).

## Nationwide (federal) record types

| type | records |
|---|---|
| `patent_trademark` | 9,457,528 |
| `federal_contract` | 5,695,043 |
| `sec_filing` | 4,716,914 |
| `environmental_facility` | 3,154,940 |
| `nonprofit_filing` | 1,983,563 |
| `healthcare_provider` | 1,949,397 |
| `business_loan` | 952,861 |
| `spectrum_license` | 494,372 |
| `federal_assistance` | 423,339 |
| `regulatory_action` | 200,833 |
| `aircraft_registration` | 86,781 |
| `exclusion` | 29,329 |
| `financial_institution` | 27,836 |
| `lobbying_disclosure` | 12,000 |
| `sanctioned_entity` | 11,734 |
| `company_filing` | 8,017 |
| `educational_institution` | 6,273 |
| `healthcare_facility` | 5,432 |
| `clinical_trial` | 2,500 |
| `device_establishment` | 2,314 |
| `legislation` | 1,996 |
| `business_litigation` | 1,791 |
| `regulation` | 800 |
| `recall_enforcement` | 630 |
| `grant_opportunity` | 600 |
| `disaster_declaration` | 300 |
| `business_bankruptcy` | 38 |

## Pocketed (state/local) record types — name the states

| type | records | states |
|---|---|---|
| `property_transaction` | 6,643,696 | CT, IL, NY |
| `building_permit` | 6,106,654 | CA, IL, NY |
| `business_license` | 2,356,979 | CA, CO, CT, DE, IL, NY, PA, TX, WA |
| `lien` | 1,756,761 | CO, CT, NY |
| `eviction_filing` | 179,245 | CA, NY |
| `food_inspection` | 27,576 | CO, IL, NY, WA |
| `service_request_311` | 21,500 | IL, OH |
| `code_violation` | 4,459 | IL, NY |
| `environmental` | 3,001 | MA, NY |
| `warn_notice` | 2,690 | OR, TX |
| `professional_license` | 2,028 | PA, WA |
| `zoning_land_use` | 1,499 | WA |

## Attribution obligations

- `state_sos:IA` — credit **Iowa Secretary of State** (CC BY 4.0).
- `state_sos:TX` — credit **Texas Comptroller of Public Accounts**.
- `recorder:il_ptax` — credit **Illinois Department of Revenue / Illinois Open Data**.

## States with any state/local data

CA, CO, CT, DE, FL, GA, HI, IA, IL, MA, NY, OH, OR, PA, TX, WA
