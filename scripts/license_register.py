#!/usr/bin/env python3
"""
LICENSE REGISTER generator (compliance Part A). One row per SERVED dataset with
source, jurisdiction, official URL, type, records, terms, and a VERDICT:
ALLOWED / ATTRIBUTION-REQUIRED / RESTRICTED / UNKNOWN — plus how the verdict was
established (statute / verified terms / platform-known / unverified).

Accuracy over optimism: anything that cannot be tied to a statute, a verified
terms page, or a well-established platform license is UNKNOWN and shortlisted.
Writes legal/license_register.csv + prints the RESTRICTED/UNKNOWN shortlist.
"""
import os, csv, duckdb

HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(HERE)
os.makedirs(f"{ROOT}/legal", exist_ok=True)

# ---- verdict rules, most-specific first: (match fn over (dataset, license, url), verdict, basis, note)
def R(pred, verdict, basis, note):
    return (pred, verdict, basis, note)

RULES = [
 # OPEN-PORTAL HARVEST (2026-08-02). These datasets were taken only where the
 # PUBLISHER'S OWN portal metadata declares an open license (Socrata
 # metadata.license / ArcGIS item licenseInfo), not where a catalog aggregator
 # guessed one. data.gov was NOT used as a license source: it returns license
 # null even for datasets that are explicitly licensed at the publisher.
 # Anything whose portal stated no license, a share-alike (ODbL/CC BY-SA) or a
 # non-commercial term was left in staging and never merged.
 R(lambda d, l, u: ("Public Domain" in (l or "") or "Creative Commons 1.0 Universal" in (l or "")
                    or "Open Data Commons Public Domain Dedication" in (l or ""))
                   and ("open data portal" in (l or "") or "ArcGIS publisher licenseInfo" in (l or "")),
   "ALLOWED",
   "publisher-declared open license: the source portal's own dataset metadata "
   "states Public Domain / CC0 / PDDL",
   "Public-domain dedication by the publishing jurisdiction; redistribution and "
   "commercial use unrestricted."),
 R(lambda d, l, u: ("Creative Commons Attribution 4.0" in (l or "")
                    or "Open Data Commons Attribution License" in (l or "")
                    or "CC BY 4.0" in (l or ""))
                   and ("open data portal" in (l or "") or "ArcGIS publisher licenseInfo" in (l or "")),
   "ATTRIBUTION-REQUIRED",
   "publisher-declared open license: the source portal's own dataset metadata "
   "states CC BY 4.0 / ODC-BY",
   "Redistribution + commercial use allowed WITH attribution to the publishing "
   "jurisdiction named in the jurisdiction field."),
 # FEDERAL: US-government works are public domain (17 USC 105)
 R(lambda d, l, u: d.startswith("federal:") or d.startswith("usaspending")
                   or d.startswith("gov:") or "USASpending" in (l or ""),
   "ALLOWED", "statute: 17 USC 105 (US federal public domain)",
   "US-government work; no copyright. Respect API rate limits; NPPES/CMS ask that dissemination note the data version; SAM/OFAC lists must not be misrepresented as current beyond pull date."),
 # State SoS / registries — public records, portal terms permissive or records statutorily public
 R(lambda d, l, u: d == "state_sos:CO" or "Colorado Department of State" in l,
   "ALLOWED", "public record (CO SoS business registry + UCC; CDOS publishes for reuse)",
   "CO business/UCC filings are statutorily public records; served via the state open-data portal."),
 R(lambda d, l, u: d == "state_sos:NY" or ("data.ny.gov" in u and "Department of State" in l),
   "ALLOWED", "verified platform: NY Open Data (data 'provided without restriction on use or reuse')",
   "NY open-data terms permit free use and republication."),
 R(lambda d, l, u: d == "state_sos:FL",
   "ALLOWED", "public record (FL Sunshine Law); Division of Corporations bulk data",
   "Florida public records carry a strong statutory openness presumption."),
 R(lambda d, l, u: d == "state_sos:OR",
   "ALLOWED", "public record (OR SoS corporate registry via data.oregon.gov)",
   "Registry data published on the state portal; no restriction stated."),
 R(lambda d, l, u: d == "state_sos:PA",
   "ALLOWED", "verified terms: data.pa.gov (free, without restriction, redistributable)",
   "PA registry data is public record; portal terms verified as free/unrestricted/redistributable (2026-07-30)."),
 R(lambda d, l, u: d == "state_sos:WA",
   "UNKNOWN", "unverified: WA DOR business-lookup terms not individually confirmed",
   "Public registry data; DOR bulk terms unverified — confirm before commercial redistribution."),
 # Connecticut (sales + UCC + portal datasets)
 R(lambda d, l, u: "data.ct.gov" in u or "Connecticut" in l,
   "ALLOWED", "verified terms: data.ct.gov ('as is' public service; no use restriction; open-data policy: republishable)",
   "CT terms disclaim warranties but impose no use/redistribution restriction; CT open-data policy states data can be republished."),
 # Chicago
 R(lambda d, l, u: "chicago" in u.lower() or "City of Chicago" in l,
   "ATTRIBUTION-REQUIRED", "verified (search): Chicago data ToU — commercial use permitted WITH attribution",
   "Cite 'City of Chicago' as source; data 'as is'. No FCRA/screening use (already gated at ingest)."),
 # Cook County
 R(lambda d, l, u: "cookcountyil.gov" in u or "Cook County" in l,
   "ALLOWED", "public record (assessor property sales) via Cook County open-data portal",
   "Property-sale records are public records; county portal imposes standard as-is disclaimers. Verify county ToU language before marketing claims."),
 # NYC
 R(lambda d, l, u: "cityofnewyork" in u or "NYC Department" in l,
   "ALLOWED", "verified platform: NYC Open Data terms (free use incl. commercial, no restriction)",
   "NYC Open Data terms permit unrestricted use; DOF sales + portal datasets."),
 # IA business entities (2026-08-02). Found via data.gov's NEW search API; the DCAT
 # record carries an EXPLICIT license: CC BY 4.0 — the clearest redistribution grant
 # of any state registry we serve. Registered-agent columns (natural persons) are
 # excluded at INGEST.
 R(lambda d, l, u: d == "state_sos:IA" or "Active Iowa Business Entities" in (l or ""),
   "ATTRIBUTION-REQUIRED",
   "explicit license: Creative Commons Attribution 4.0 (declared in the dataset's DCAT "
   "metadata on catalog.data.gov), published by the Iowa Secretary of State",
   "Credit 'Iowa Secretary of State' per CC BY 4.0. Registered-agent names/addresses are "
   "never ingested."),
 # HI business registrations (2026-08-02). Socrata metadata carries no license and
 # NO attribution field; provenance="official". Business registrations are public
 # record under Hawaii's Uniform Information Practices Act (HRS Ch. 92F) and the
 # agency publishes the file openly. Registered-agent columns (natural persons) are
 # excluded at INGEST, not merely masked at serve.
 R(lambda d, l, u: d == "state_sos:HI" or "Hawaii DCCA" in (l or ""),
   "ALLOWED",
   "public record (HI DCCA business registry; Hawaii UIPA, HRS Ch. 92F); published on the "
   "official open-data portal with no license or attribution restriction stated",
   "Registered-agent names/addresses are never ingested. Counsel confirmation recommended "
   "before marketing claims."),
 # TX franchise taxpayers (2026-08-02). Socrata metadata carries NO license field,
 # but sets attribution="Texas Comptroller of Public Accounts" and provenance=
 # "official"; the agency describes the file as "public business information" and
 # publishes it for bulk download (326k downloads). Public record under the Texas
 # Public Information Act (Gov't Code Ch. 552). Because attribution is named and no
 # license is stated, this is ATTRIBUTION-REQUIRED rather than unrestricted.
 R(lambda d, l, u: d == "state_sos:TX" or "Texas Comptroller" in (l or ""),
   "ATTRIBUTION-REQUIRED",
   "public record (Texas Public Information Act, Gov't Code Ch. 552); published by the "
   "agency on the state open-data portal, attribution field names the Comptroller, no "
   "license restriction stated",
   "Credit 'Texas Comptroller of Public Accounts' as the source. No explicit license is "
   "published — the basis is the statutory public-record status plus official agency "
   "publication for bulk download. Re-confirm with counsel before marketing claims."),
 # Source expansion pass 4 (2026-08-01): alcohol/cannabis license rosters
 R(lambda d, l, u: d in ("ny_liquor_licenses", "ct_liquor_permits", "wa_cannabis_licenses",
                         "wa_liquor_licenses", "tx_tabc_licenses", "co_liquor_licenses"),
   "ALLOWED", "public record (state regulator license rosters) via official state open-data portals "
              "(data.ny.gov / data.ct.gov / data.wa.gov / data.texas.gov / data.colorado.gov)",
   "Liquor/cannabis licenses are public regulatory records published by the issuing agency on the "
   "state portal; portal terms permissive (NY: no restriction on use or reuse; others: standard "
   "as-is state open-data terms). Individual licensees name-withheld at serve."),
 # Coverage pass 3 (2026-07-31)
 R(lambda d, l, u: "sfgov.org" in u or "San Francisco" in l,
   "ALLOWED", "platform-known: SF publishes under the ODC Public Domain Dedication (PDDL)",
   "SF open data standard license is PDDL; permits + registrations."),
 R(lambda d, l, u: d == "la_business_registrations",
   "UNKNOWN", "unverified: data.lacity.org ToU not individually confirmed",
   "LA registrations stay gated until the portal terms are verified."),
 # Coverage pass 1 (verified 2026-07-30)
 R(lambda d, l, u: d == "recorder:il_ptax",
   "ATTRIBUTION-REQUIRED", "statute: IL Open Operating Standards Act (PA 98-627) open-data mandate; portal guidance asks that the source be credited",
   "IDOR PTAX-203 transfer declarations (public tax filings). Credit 'Illinois Department of Revenue / Illinois Open Data' as source."),
 R(lambda d, l, u: d == "de_business_licenses",
   "ALLOWED", "public record (DE Division of Revenue business licenses); portal ToS impose no use restriction (verified 2026-07-30)",
   "Same shape as the CT precedent: as-is public service, no restriction stated, no attribution required. Counsel confirmation recommended before marketing claims."),
 R(lambda d, l, u: d == "pa_tax_licenses",
   "ALLOWED", "verified terms: data.pa.gov (free, without restriction, redistributable)",
   "PA Dept of Revenue sales/use tax licenses on the verified PA portal."),
 # DC building permits (2026-08-02). data.gov's DCAT record carries NO license field,
 # so the verdict rests on the AUTHORITATIVE source instead: the ArcGIS item metadata
 # for the DC GIS open-data items (owner=DCGISopendata, access=public) states
 # "This work is licensed under a Creative Commons Attribution 4.0 International License".
 R(lambda d, l, u: d == "dc_building_permits",
   "ATTRIBUTION-REQUIRED",
   "explicit license: CC BY 4.0, verified on the publisher's own item metadata "
   "(arcgis.com/sharing/rest/content/items/<id>, owner=DCGISopendata) rather than "
   "data.gov, whose DCAT record omits the license",
   "Credit 'DC Department of Buildings / DC GIS' per CC BY 4.0. OWNER_NAME and "
   "PERMIT_APPLICANT are natural persons in the majority of rows and are masked by "
   "the serve-layer name gate."),
 # Wake County NC + Sioux Falls SD building permits (2026-08-02). Both carry an
 # EXPLICIT CC BY 4.0 grant in the publisher's own ArcGIS item metadata (Wake's
 # licenseInfo ends "License: https://creativecommons.org/licenses/by/4.0/";
 # Sioux Falls states it outright). Neither source populates any name column, so
 # these datasets contain no natural-person names at all.
 R(lambda d, l, u: d in ("wake_nc_permits", "siouxfalls_sd_permits"),
   "ATTRIBUTION-REQUIRED",
   "explicit license: CC BY 4.0, verified on the publisher's ArcGIS item metadata "
   "(owner=WakeCountyGovernment / owner=cityofsiouxfallsgis, access=public)",
   "Credit 'Wake County GIS' / 'City of Sioux Falls' per CC BY 4.0. No name column "
   "exists in either source; entity_name is NULL for every row."),
 R(lambda d, l, u: d == "co_tradenames",
   "ALLOWED",
   "publisher-declared open license: data.colorado.gov states Public Domain for the "
   "CO Secretary of State trade-name registry (u7sb-g482)",
   "Business registrants ONLY: rows whose registrant is a named individual (sole "
   "proprietor) are dropped at INGEST and never stored."),
 # Explicit CC licenses
 R(lambda d, l, u: "Creative Commons Attribution" in l,
   "ATTRIBUTION-REQUIRED", "explicit license: CC BY 4.0",
   "Redistribution + commercial use allowed WITH attribution to the source."),
 R(lambda d, l, u: "Open Database License" in l or "ODbL" in l,
   "RESTRICTED", "explicit license: ODbL (share-alike)",
   "ODbL permits commercial use BUT derivative databases must be offered under ODbL + attribution — share-alike obligations conflict with a plain resale claim. Gate or get counsel sign-off."),
 R(lambda d, l, u: l.strip() in ("Public Domain", "Public Domain U.S. Government"),
   "ALLOWED", "explicit license: portal-declared Public Domain",
   "Dataset metadata declares public domain."),
 # CC0 / public-domain DEDICATION declared in the portal metadata is OPEN regardless of
 # the "(open data portal)" suffix. A rule gap (the CC0/PDDL clause required the string to
 # ALSO contain "open data portal") wrongly held ~62 declared-open datasets as UNKNOWN
 # (2026-08-12). Share-alike (ODbL) is caught by the RESTRICTED rule above and CC-BY by the
 # ATTRIBUTION rule above, so neither can reach this broadened public-domain match.
 R(lambda d, l, u: ("Creative Commons 1.0 Universal" in (l or "") or "CC0" in (l or "")
                    or "Public Domain Dedication" in (l or "")
                    or "Open Data Commons Public Domain" in (l or "")),
   "ALLOWED", "explicit license: CC0 1.0 / ODC-PDDL public-domain dedication declared in portal metadata",
   "Public-domain dedication (CC0 1.0 / ODC-PDDL); redistribution and commercial use unrestricted regardless of portal."),
 R(lambda d, l, u: "See Terms of Use" in l,
   "UNKNOWN", "unverified: dataset points at portal ToU without stating terms",
   "Terms not stated in metadata — confirm the portal ToU or gate."),
 # CKAN data.ca.gov agency datasets
 R(lambda d, l, u: d.startswith("ckan:") or "data.ca.gov" in l,
   "UNKNOWN", "unverified: data.ca.gov per-dataset licenses vary (CA gov works are not automatically public domain)",
   "California agency data; portal license field varies by dataset — confirm each before commercial redistribution, or gate."),
 # ArcGIS hub layers
 R(lambda d, l, u: d.startswith("arcgis:"),
   "UNKNOWN", "unverified: ArcGIS Hub items carry per-item licenses",
   "County/agency hub layers — license per item; confirm or gate."),
 # generic small-city Socrata portals (discovery-sample datasets)
 R(lambda d, l, u: "(open data portal)" in l,
   "UNKNOWN", "unverified: per-portal ToU not individually reviewed",
   "Small discovery-sample dataset from a city/state Socrata portal; verify that portal's ToU or gate before launch."),
]

def classify(dataset, lic, url):
    for pred, verdict, basis, note in RULES:
        try:
            if pred(dataset, lic or "", url or ""):
                return verdict, basis, note
        except Exception:
            continue
    return "UNKNOWN", "no rule matched", "review manually"

# PERSON-LEVEL BLOCKLIST (privacy policy, not licensing): datasets whose records
# are about natural persons (campaign contributors, named individuals in
# first/last-name columns). The serve-layer name mask cannot save these — the
# whole record is person data — so they are GATED regardless of license verdict.
# Found 2026-08-02 by the attribute-key audit; keep this list authoritative.
PERSON_LEVEL = {
    "hicscdata.hawaii.gov:jexd-xbcg",          # HI campaign finance: contributor_name/employer/occupation
    "illinois-edp.data.socrata.com:duif-eqac", # IL: first_name/last_name person rows
    "data.ny.gov:civu-giic",                   # NY: first_name/last_name person rows
    # 2026-08-07 dogfood: OWNER_NAME/PERMIT_APPLICANT is a natural person in the
    # majority of served rows and the '; NA' shape defeated the serve-layer gate
    # (probes surfaced MOHAMMAD KHOKHAR; NA, ROBERT ANDREW NORRIS; NA). Only 69,754
    # served rows, ~half person/junk. Gate rather than trust the classifier.
    "dc_building_permits",
}


# DATA-QUALITY GATE (not licensing, not privacy): datasets whose CANON mapping is
# demonstrably wrong, so they would serve garbage. Kept separate from PERSON_LEVEL so
# the reason stays legible in the register.
#   data.colorado.gov:37wu-kn3g - the generic Socrata adapter picked a Y/N flag column
#   as the business name: 263,750 rows serve entity_name='N' with titles like
#   "BUSINESS REGISTRATION - Y". Gate now, re-map the columns later.
QUALITY_GATED = {
    # RE-MAPPED and un-gated 2026-08-04: data.ct.gov:n7gp-d28j (name="Name"),
    # data.pa.gov:etb6-jzdg (name="Public Facility Name").
    # entity_name is a Y/N flag column (adapter picked the wrong column)
    "data.colorado.gov:37wu-kn3g",      # actually a CHARITIES registry, also mis-typed
    "data.lacity.org:5sak-hbiy",        # 100% numeric, top value "1"
    "data.lacity.org:4iim-t2y2",        # 100% numeric, top value "1"
    "data.brla.gov:7fq7-8j7r",          # 44% literal "N/A"
    # the ENTITY is not the subject of the row (regulator, borough, station, hauler)
    "data.cambridgema.gov:43k6-pjtt",   # 1 distinct name for 1,500 rows (a sensor site)
    "data.cityofnewyork.us:c3uy-2p5r",  # "FINE PARTICLES (PM 2.5)" — a measurement
    "data.cityofnewyork.us:3rfa-3xsf",  # "BROOKLYN" — a borough
    "data.nola.gov:2jgv-pqrq",          # 12 distinct names for 268k rows (the hauler)
    # a spending CATEGORY as the payee: top value "OTHER EMPLOYMENT COSTS BENEFIT".
    # The source HAS a VENDOR column, so this is re-mappable, not junk — gated until then.
    "data.delaware.gov:7bip-nb4g",
}


def main():
    import json as _json
    summ = f"{ROOT}/data/dataset_summary.json"
    if os.path.exists(summ):
        # fresh rollup pulled from the partitioned store on the Modal volume
        rows = _json.load(open(summ))
    else:
        con = duckdb.connect()
        rows = con.execute(f"""SELECT dataset, any_value(dataset_type), any_value(jurisdiction),
            any_value(source_url), any_value(source_license), count(*) recs
          FROM read_parquet('{ROOT}/data/records.parquet')
          GROUP BY dataset ORDER BY recs DESC""").fetchall()
    out, counts = [], {}
    for ds, dt, jur, url, lic, recs in rows:
        verdict, basis, note = classify(ds, lic, url)
        counts[verdict] = counts.get(verdict, 0) + 1
        # LAUNCH GATE: RESTRICTED/UNKNOWN datasets are suppressed from the served
        # surface (staged data kept; restorable if terms later verify)
        status = "GATED" if verdict in ("RESTRICTED", "UNKNOWN") else "SERVED"
        if ds in QUALITY_GATED:
            verdict = "RESTRICTED"
            basis = "data-quality: CANON mapping is wrong (entity_name is a Y/N flag column)"
            note = "Gated from the served surface until the column mapping is corrected."
            status = "GATED"
        if ds in PERSON_LEVEL:
            verdict, basis = "RESTRICTED", "person-level data (natural persons named in the record) — excluded by privacy policy"
            note, status = "Never served. The serve-layer name mask cannot redact a record that IS a person.", "GATED"
        out.append({"dataset": ds, "dataset_type": dt, "jurisdiction": jur, "records": recs,
                    "source_url": url, "source_license_stated": lic,
                    "verdict": verdict, "basis": basis, "note": note, "status": status})
    p = f"{ROOT}/legal/license_register.csv"
    with open(p, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(out[0].keys()))
        w.writeheader(); w.writerows(out)
    import json
    gated = [r["dataset"] for r in out if r["status"] == "GATED"]
    json.dump(gated, open(f"{ROOT}/legal/gated_datasets.json", "w"), indent=1)
    print(f"wrote {p}: {len(out)} served datasets | gated list -> legal/gated_datasets.json ({len(gated)})")
    print("verdicts:", dict(sorted(counts.items())))
    print("\nSHORTLIST — RESTRICTED / UNKNOWN (pull or gate before launch):")
    short = [r for r in out if r["verdict"] in ("RESTRICTED", "UNKNOWN")]
    tot = sum(r["records"] for r in short)
    for r in sorted(short, key=lambda x: -x["records"]):
        print(f"  {r['verdict']:10} {r['records']:>9,} recs  {r['dataset']:45} {r['basis'][:60]}")
    allrecs = sum(r["records"] for r in out)
    print(f"\nshortlist: {len(short)} datasets / {tot:,} records ({100*tot/allrecs:.2f}% of the served store)")

if __name__ == "__main__":
    main()
