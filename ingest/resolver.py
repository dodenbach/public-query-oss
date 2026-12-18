#!/usr/bin/env python3
"""
Canonical entity resolver (fixes the name-key over-merge). PRECISION OVER RECALL:
a strong shared identifier (EIN/CIK/NPI/FDIC/FEC) or a shared name+address is
required to merge; NAME ALONE NEVER MERGES. Runs over the existing store; writes
a canonical_map (record_id -> canonical_entity_id + confidence + link) and a
canonical_entity crosswalk. Does not re-ingest. Compliance unchanged.

Tiers: HIGH = shared strong ID (EIN/CIK/NPI/FDIC/FEC/UEI); MEDIUM = same name AND
address; LOW = name-only (kept SEPARATE, name stored as a weak search hint).

UEI CROSSWALK (SAM.gov): a record carrying a UEI keys on it directly; a record with
no strong ID whose (name,address) matches SAM's authoritative registry for exactly
ONE UEI is LIFTED from MEDIUM(name+address) to HIGH(UEI). Ambiguous name+address
(>1 UEI) stays MEDIUM. This is precision-over-recall: SAM confirms the merge.
"""
import os, duckdb
HERE=os.path.dirname(os.path.abspath(__file__)); ROOT=os.path.dirname(HERE)
STORE=f"{ROOT}/data/records.parquet"; DATA=f"{ROOT}/data"

# r.* = the store record; x.uei = SAM crosswalk hit on (entity_key, address_base)
CANON_ID = r"""
CASE
  WHEN json_extract_string(r.attributes,'$.uei') IS NOT NULL AND json_extract_string(r.attributes,'$.uei')<>'' THEN 'UEI:'||json_extract_string(r.attributes,'$.uei')
  WHEN json_extract_string(r.attributes,'$.ein') IS NOT NULL AND json_extract_string(r.attributes,'$.ein')<>'' THEN 'EIN:'||json_extract_string(r.attributes,'$.ein')
  WHEN json_extract_string(r.attributes,'$.cik') IS NOT NULL AND json_extract_string(r.attributes,'$.cik')<>'' THEN 'CIK:'||json_extract_string(r.attributes,'$.cik')
  WHEN json_extract_string(r.attributes,'$.npi') IS NOT NULL AND json_extract_string(r.attributes,'$.npi')<>'' THEN 'NPI:'||json_extract_string(r.attributes,'$.npi')
  WHEN r.dataset='federal:fdic' THEN 'FDIC:'||replace(r.record_id,'federal:fdic:','')
  WHEN r.dataset='federal:fec'  THEN 'FEC:'||replace(r.record_id,'federal:fec:','')
  WHEN x.uei IS NOT NULL THEN 'UEI:'||x.uei
  WHEN r.entity_key IS NOT NULL AND r.entity_key<>'' AND r.address_base IS NOT NULL AND r.address_base<>''
       THEN 'NA:'||md5(r.entity_key||'|'||r.address_base)
  ELSE 'REC:'||r.record_id
END"""
CANON_LINK = r"""
CASE
  WHEN json_extract_string(r.attributes,'$.uei') IS NOT NULL AND json_extract_string(r.attributes,'$.uei')<>'' THEN 'UEI'
  WHEN json_extract_string(r.attributes,'$.ein') IS NOT NULL AND json_extract_string(r.attributes,'$.ein')<>'' THEN 'EIN'
  WHEN json_extract_string(r.attributes,'$.cik') IS NOT NULL AND json_extract_string(r.attributes,'$.cik')<>'' THEN 'CIK'
  WHEN json_extract_string(r.attributes,'$.npi') IS NOT NULL AND json_extract_string(r.attributes,'$.npi')<>'' THEN 'NPI'
  WHEN r.dataset='federal:fdic' THEN 'FDIC_ID'
  WHEN r.dataset='federal:fec'  THEN 'FEC_ID'
  WHEN x.uei IS NOT NULL THEN 'UEI(SAM name+address)'
  WHEN r.entity_key IS NOT NULL AND r.entity_key<>'' AND r.address_base IS NOT NULL AND r.address_base<>'' THEN 'name+address'
  ELSE 'name-only(singleton)'
END"""

def main():
    con=duckdb.connect(); con.execute("SET threads=4")
    # UEI crosswalk from SAM.gov: unambiguous (name,address) -> single UEI only (precision)
    con.execute(f"""CREATE OR REPLACE TABLE sam_xwalk AS
      SELECT entity_key ek, address_base ab, any_value(json_extract_string(attributes,'$.uei')) uei
      FROM read_parquet('{STORE}')
      WHERE dataset='federal:sam_entity' AND entity_key IS NOT NULL AND entity_key<>''
        AND address_base IS NOT NULL AND address_base<>''
      GROUP BY 1,2 HAVING count(DISTINCT json_extract_string(attributes,'$.uei'))=1""")
    con.execute(f"""CREATE OR REPLACE TABLE cmap AS
      SELECT r.record_id, {CANON_ID} canonical_entity_id, {CANON_LINK} entity_link,
        CASE WHEN {CANON_LINK}='name+address' THEN 0.6
             WHEN {CANON_LINK}='name-only(singleton)' THEN 0.3
             WHEN {CANON_LINK}='UEI(SAM name+address)' THEN 0.9 ELSE 0.99 END entity_confidence,
        r.entity_name, r.dataset, r.source_dataset
      FROM read_parquet('{STORE}') r
      LEFT JOIN sam_xwalk x ON x.ek=r.entity_key AND x.ab=r.address_base""")
    con.execute(f"COPY (SELECT record_id, canonical_entity_id, entity_link, entity_confidence FROM cmap) TO '{DATA}/canonical_map.parquet' (FORMAT PARQUET)")
    con.execute(f"""COPY (
      SELECT canonical_entity_id,
        CASE WHEN canonical_entity_id LIKE 'NA:%' THEN 'MEDIUM'
             WHEN canonical_entity_id LIKE 'REC:%' THEN 'LOW' ELSE 'HIGH' END tier,
        any_value(entity_link) link, count(*) n_records,
        count(DISTINCT source_dataset) n_sources,
        max(entity_name) sample_name, list(DISTINCT source_dataset)[1:6] sources
      FROM cmap GROUP BY 1,2) TO '{DATA}/canonical_entity.parquet' (FORMAT PARQUET)""")

    tot=con.execute("SELECT count(*) FROM cmap").fetchone()[0]
    ents=con.execute("SELECT count(DISTINCT canonical_entity_id) FROM cmap").fetchone()[0]
    tiers=con.execute("SELECT tier, count(*) FROM read_parquet('%s/canonical_entity.parquet') GROUP BY 1 ORDER BY 2 DESC"%DATA).fetchall()
    print(f"records {tot:,} -> canonical entities {ents:,}")
    print("by tier:", {t:n for t,n in tiers})

    # ACCEPTANCE: no canonical entity merges >1 distinct EIN (EIN-anchored)
    bad=con.execute(f"""WITH e AS (SELECT c.canonical_entity_id, count(DISTINCT json_extract_string(r.attributes,'$.ein')) eins
        FROM read_parquet('{STORE}') r JOIN cmap c USING(record_id)
        WHERE r.dataset='federal:irs_990' GROUP BY 1) SELECT count(*) FROM e WHERE eins>1""").fetchone()[0]
    print(f"\nACCEPTANCE — canonical entities merging >1 distinct EIN: {bad}  (was: 397,407 orgs wrongly merged by name-key)")
    for nm in ["KNIGHTS OF COLUMBUS","ROTARY INTERNATIONAL","AMERICAN LEGION"]:
        d=con.execute(f"""SELECT count(DISTINCT c.canonical_entity_id) FROM read_parquet('{STORE}') r JOIN cmap c USING(record_id)
           WHERE r.dataset='federal:irs_990' AND r.entity_key ILIKE '%{nm}%'""").fetchone()[0]
        print(f"  '{nm}': now {d:,} distinct canonical entities (name-key gave 1)")

if __name__=="__main__": main()
