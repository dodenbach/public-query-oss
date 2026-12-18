#!/usr/bin/env python3
"""
TYPE CATALOG — the queryable nouns of the product. A canonical type is a real-world
entity CLASS ("give me all X"), not a dataset; many datasets feed one type. Parallel
to the source registry. Emits data/type_catalog.json.

Per type: description, CORE schema (stable queryable/joinable fields), the standard
IDENTIFIERS that resolve it, applicable join_keys, feeding sources + record counts,
and the observed join-key mix (how well it dual-keys in practice).

CORE schema is uniform across every type (that's the point — one interface):
  canonical_entity_id, name/title, address (+ address_base), lat/lon, parcel_id,
  event_date, status, amount, standard identifiers, provenance(source_dataset,
  source_url, source_license, pulled_at, confidence). Everything else -> attributes.
"""
import os, json, duckdb
HERE=os.path.dirname(os.path.abspath(__file__)); ROOT=os.path.dirname(HERE)
STORE=f"{ROOT}/data/records.parquet"; PMAP=f"{ROOT}/data/parcel_map.parquet"; DATA=f"{ROOT}/data"

CORE_SCHEMA=["record_id","canonical_entity_id","dataset_type","name(entity_name/title)",
 "address","address_base","lat","lon","parcel_id","event_date","status","amount",
 "standard_identifiers(attributes)","provenance(source_dataset,source_url,source_license,pulled_at,confidence)"]

# which standard government identifiers each type resolves on (crosswalk targets)
TYPE_IDS={
 "nonprofit_filing":["EIN"],"company_filing":["CIK","ticker"],"healthcare_provider":["NPI"],
 "financial_institution":["FDIC_cert"],"healthcare_facility":["CMS_CCN(FacilityID)"],
 "device_establishment":["FDA_FEI","FDA_registration"],"business_entity":["state_registration_no"],
 "campaign_finance":["FEC_id"],"gov_spending":["UEI/award_id"],"sanctioned_entity":["OFAC_ent_num"],
 "property_transaction":["APN/PIN","doc_no"],"lien":["UCC_filing_no"],"recall_enforcement":["recall_no"],
 "environmental_facility":["EPA_registry_id"],"disaster_declaration":["FEMA_declaration"],
}

# import descriptions from classify TAXONOMY
import importlib.util
spec=importlib.util.spec_from_file_location("classify", f"{HERE}/classify.py")
classify=importlib.util.module_from_spec(spec); spec.loader.exec_module(classify)
TAXO=classify.TAXONOMY

def main():
    con=duckdb.connect()
    rows=con.execute(f"""
      WITH r AS (SELECT dataset_type, dataset, count(*) n,
                   sum(CASE WHEN entity_key IS NOT NULL AND entity_key<>'' THEN 1 ELSE 0 END) ent
                 FROM read_parquet('{STORE}') GROUP BY 1,2),
           p AS (SELECT r2.dataset, sum(CASE WHEN m.parcel_id IS NOT NULL THEN 1 ELSE 0 END) par
                 FROM read_parquet('{STORE}') r2 JOIN read_parquet('{PMAP}') m USING(record_id) GROUP BY 1)
      SELECT r.dataset_type, r.dataset, r.n, r.ent, coalesce(p.par,0) par
      FROM r LEFT JOIN p USING(dataset)""").fetchall()
    bytype={}
    for dt,ds,n,ent,par in rows:
        t=bytype.setdefault(dt,{"sources":[],"records":0,"entity_records":0,"parcel_records":0})
        t["sources"].append({"dataset":ds,"records":n})
        t["records"]+=n; t["entity_records"]+=ent; t["parcel_records"]+=par
    catalog=[]
    for dt in sorted(bytype, key=lambda x:-bytype[x]["records"]):
        t=bytype[dt]; N=t["records"]
        # applicable join_keys, and observed mix
        ekpct=100*t["entity_records"]/N if N else 0; pkpct=100*t["parcel_records"]/N if N else 0
        applicable = "both" if (ekpct>0 and pkpct>0) else "parcel" if pkpct>0 else "entity" if ekpct>0 else "none"
        catalog.append({"type":dt,"description":TAXO.get(dt,""),
            "core_schema":CORE_SCHEMA,"standard_identifiers":TYPE_IDS.get(dt,["(name+address fallback)"]),
            "join_keys_applicable":applicable,
            "observed_join_mix":{"entity_resolvable_pct":round(ekpct,1),"parcel_joined_pct":round(pkpct,1)},
            "records":N,"n_sources":len(t["sources"]),
            "feeding_sources":sorted(t["sources"],key=lambda x:-x["records"])[:12]})
    json.dump({"core_schema_note":"CORE is uniform across all types; source-specific fields live in attributes",
               "types":catalog}, open(f"{DATA}/type_catalog.json","w"), indent=1)
    print(f"TYPE CATALOG -> {DATA}/type_catalog.json  ({len(catalog)} types)")
    print(f"  {'type':24}{'records':>10}  {'srcs':>4}  join  ent%/par%")
    for c in catalog:
        m=c["observed_join_mix"]
        print(f"  {c['type']:24}{c['records']:>10,}  {c['n_sources']:>4}  {c['join_keys_applicable']:5} {m['entity_resolvable_pct']:>5}/{m['parcel_joined_pct']:<5}")

if __name__=="__main__": main()
