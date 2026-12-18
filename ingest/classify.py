#!/usr/bin/env python3
"""
CONTENT-based LLM type classification + canonical taxonomy (consolidation pass).
Replaces keyword-by-discovery typing (which mislabels: Fish&Wildlife->salary,
EGLE->business_license). For every dataset in the store, feed the LLM the title +
owning agency + column names + sample rows and assign exactly one canonical type,
or 'unknown' if not confident. Logs every re-classification. Applies to the store.
Does NOT touch the compliance/source-authority gates.
"""
import os, json, re, duckdb
try:
    import anthropic
except ImportError: raise SystemExit("pip install anthropic")

HERE=os.path.dirname(os.path.abspath(__file__)); ROOT=os.path.dirname(HERE)
STORE=f"{ROOT}/data/records.parquet"; MAN=f"{ROOT}/data/manifests"
KEY=[l.split("=",1)[1].strip().strip('"\'') for l in open(f"{ROOT}/../.env.local")
     if l.startswith("ANTHROPIC_API_KEY")][0]
CLI=anthropic.Anthropic(api_key=KEY); MODEL="claude-haiku-4-5-20251001"

TAXONOMY={
 "building_permit":"construction/building/electrical/plumbing permits for a property",
 "food_inspection":"restaurant/food-establishment health inspections",
 "business_license":"general business licenses/registrations to operate",
 "professional_license":"individual occupational/professional licenses (contractor, nurse, cosmetologist)",
 "service_request_311":"citizen 311 service requests / non-emergency complaints",
 "code_violation":"code enforcement / property code violations",
 "zoning_land_use":"zoning designations / land use / planning",
 "campaign_finance":"campaign contributions/expenditures/lobbying",
 "gov_spending":"government spending, contracts, vendor payments, checkbook, expenditures, federal awards",
 "public_salary":"public employee salaries / payroll / compensation",
 "environmental":"environmental data: emissions, air/water quality, hazards, environmental sites/permits",
 "parcel_property":"parcel / property assessment / ownership records",
 "company_filing":"SEC / public-company securities filings",
 "sec_filing":"dated SEC EDGAR filing event (business forms only; insider forms 3/4/5 never ingested) or Form D private-offering issuer",
 "eviction_filing":"property-side eviction record (executed eviction / notice; parcel- or address-keyed; NO tenant or plaintiff person data — landlord activity surfaces via the parcel->owner join)",
 "healthcare_provider":"healthcare provider / NPI registry entries",
 "nonprofit_filing":"nonprofit / tax-exempt org (IRS 990) filings",
 "environmental_facility":"federally-regulated environmental facility (EPA-registered; ECHO exporter = full national registry w/ compliance status + inspection/enforcement dates)",
 "regulatory_action":"dated government enforcement/compliance action against a business or facility (EPA ICIS civil cases w/ penalties; the regulatory time axis)",
 "spectrum_license":"FCC ULS radio-spectrum license (commercial services) held by a BUSINESS licensee (individuals excluded by applicant-type code + token); grant/expiration dates retained",
 "recall_enforcement":"product recall / enforcement action (FDA, NHTSA, CPSC)",
 "financial_institution":"bank / credit union / FDIC-insured institution",
 "disaster_declaration":"federal disaster declaration / emergency-management record",
 "business_entity":"registered business entity / Secretary-of-State corporate filing (LLC/corp registration, registered agent, formation)",
 "property_transaction":"recorded property transaction: deed / mortgage / real estate sale (grantor-grantee, sale price/date)",
 "lien":"lien or UCC secured-filing against a property or business (debtor, secured party, filing status)",
 "business_litigation":"clean BUSINESS-level federal court litigation (commercial nature-of-suit only: contract, IP, antitrust, securities, banking; business parties only, person parties dropped)",
 "business_bankruptcy":"BUSINESS bankruptcy — Chapter 11 reorganization with a business debtor (personal chapters 7/12/13 excluded)",
 "legislation":"federal legislation — bills / resolutions (Congress.gov); standalone subject, sponsor persons not indexed",
 "regulation":"federal regulation / rulemaking — final rules (Federal Register); standalone + issuing agency",
 "lobbying_disclosure":"federal lobbying disclosure (Senate LDA) — registrant + client organizations and what they lobby on; lobbyist persons not indexed",
 "federal_assistance":"federal financial ASSISTANCE to a recipient (USASpending grants + cooperative agreements) — recipient carries a UEI so it auto-attaches to the canonical entity; individual recipients excluded",
 "grant_opportunity":"federal grant OPPORTUNITY / solicitation (Grants.gov) — standalone subject (no recipient yet), agency + program",
 "warn_notice":"WARN Act mass-layoff notice (state labor depts) — establishment/company name, jobs affected, date; business-level, joins by name (no UEI)",
 "motor_carrier":"registered motor carrier (FMCSA census) — legal name, physical address, DOT number, fleet size; commercial-carrier registry, joins by name+address",
 "aircraft_registration":"FAA-registered aircraft OWNER (business owners only — corporation/LLC/partnership; individual owners excluded) — owner name+address, aircraft count",
 "clinical_trial":"clinical trial with an INDUSTRY lead sponsor (ClinicalTrials.gov) — sponsor business, status, phase; joins by sponsor name (individual/academic sponsors excluded)",
 "patent_trademark":"USPTO intellectual-property filing — patents (ODP search) + TRADEMARKS (ODP bulk TRCFECO2 case files, 9.46M marks 1884-2024) with a BUSINESS applicant/assignee/owner (individuals excluded by legal-entity code + token); joins by owner name+address, dates retained",
 "healthcare_facility":"healthcare FACILITY (hospital / nursing home / hospice) — facility-level directory, address, ownership; NOT patient data",
 "device_establishment":"FDA-registered medical-device establishment (manufacturer/importer) with address",
 "sanctioned_entity":"OFAC-sanctioned business/organization/vessel entity (sanctions list; individuals excluded)",
 "business_loan":"government business loan / guarantee (SBA PPP, 7(a)/504) to a business borrower — amount, status, NAICS; entity borrowers only",
 "exclusion":"federal debarment / exclusion of a business/entity from awards (SAM.gov exclusions; entity-level, individuals excluded)",
 "educational_institution":"degree-granting college / university (institution-level directory: name, address, ownership)",
 "unknown":"does not clearly fit any type above",
}
CANON=set(TAXONOMY)

def gather():
    con=duckdb.connect()
    rows=con.execute(f"""
      SELECT dataset, any_value(dataset_type) old_type, any_value(jurisdiction) jur,
             any_value(source_license) agency,
             list(distinct title)[1:3] titles, any_value(attributes) attrs, count(*) n
      FROM read_parquet('{STORE}') GROUP BY dataset ORDER BY dataset""").fetchall()
    out=[]
    for ds,old,jur,agency,titles,attrs,n in rows:
        try: cols=list(json.loads(attrs).keys())[:12]
        except: cols=[]
        out.append({"dataset":ds,"old_type":old,"jur":jur,"agency":agency,
                    "titles":[t[:60] for t in (titles or [])],"cols":cols,"n":n})
    return out

TOOL=[{"name":"submit","description":"Submit dataset type classifications.",
  "input_schema":{"type":"object","properties":{"items":{"type":"array","items":{"type":"object",
    "properties":{"n":{"type":"integer"},"type":{"type":"string","enum":list(CANON)},
      "confidence":{"type":"number"},"reason":{"type":"string"}},
    "required":["n","type","confidence","reason"]}}},"required":["items"]}}]

def classify_batch(items):
    tax="\n".join(f"- {k}: {v}" for k,v in TAXONOMY.items())
    lines=[]
    for i,it in enumerate(items):
        lines.append(f"DATASET {i}: agency='{it['agency']}'; jurisdiction='{it['jur']}'; "
                     f"columns={it['cols']}; sample_titles={it['titles']}")
    prompt=(f"Classify each public-government dataset into EXACTLY ONE canonical type.\n\n"
            f"CANONICAL TYPES:\n{tax}\n\nClassify by CONTENT (agency + columns + samples), "
            f"NOT by any single keyword. If genuinely unclear, use 'unknown' (do not force a wrong type).\n\n"
            + "\n".join(lines))
    m=CLI.messages.create(model=MODEL,max_tokens=1500,tools=TOOL,
        tool_choice={"type":"tool","name":"submit"},
        messages=[{"role":"user","content":prompt}])
    for b in m.content:
        if b.type=="tool_use": return b.input["items"]
    return []

def main():
    ds=gather(); print(f"classifying {len(ds)} datasets via {MODEL} (content-based)")
    results={}
    B=8
    for s in range(0,len(ds),B):
        batch=ds[s:s+B]
        for r in classify_batch(batch):
            it=batch[r["n"]]
            t=r["type"] if r["type"] in CANON else "unknown"
            if r["confidence"]<0.5: t="unknown"
            results[it["dataset"]]={"old":it["old_type"],"new":t,
                "confidence":round(r["confidence"],2),"reason":r["reason"][:120],
                "agency":it["agency"],"n":it["n"]}
    json.dump(results,open(f"{MAN}/type_map.json","w"),indent=1)
    changed=[(k,v) for k,v in results.items() if v["new"]!=v["old"]]
    unknown=[k for k,v in results.items() if v["new"]=="unknown"]
    print(f"re-classified {len(changed)}/{len(results)} datasets; {len(unknown)} -> unknown")
    print("\nCHANGES (old -> new):")
    for k,v in changed:
        print(f"  {v['agency'][:38]:40} {v['old']:20} -> {v['new']:20} ({v['confidence']}) {v['reason'][:44]}")
    # apply to the store
    con=duckdb.connect()
    con.execute("CREATE TABLE tm(dataset VARCHAR, new_type VARCHAR)")
    con.executemany("INSERT INTO tm VALUES (?,?)",[(k,v["new"]) for k,v in results.items()])
    con.execute(f"""COPY (SELECT * REPLACE (coalesce(tm.new_type, r.dataset_type) AS dataset_type)
       FROM read_parquet('{STORE}') r LEFT JOIN tm USING (dataset)) TO '{STORE}.tmp' (FORMAT PARQUET)""")
    os.replace(f"{STORE}.tmp", STORE)
    print("\napplied to store. new type distribution:")
    for t,n in con.execute(f"SELECT dataset_type, count(*) FROM read_parquet('{STORE}') GROUP BY 1 ORDER BY 2 DESC").fetchall():
        print(f"  {t:22} {n:,}")

if __name__=="__main__": main()
