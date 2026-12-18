#!/usr/bin/env python3
"""
ENTITY-RESOLUTION-AT-SCALE test (the critical deliverable). The sample proved
GE/JPMorgan unify; now validate across millions. entity_key = name normalization
(suffix-stripped). At scale this WILL over-merge distinct orgs that share a
normalized name (churches, chapters, common LLC names). Surface it honestly:
total entities, multi-source unification, and a FALSE-MERGE spot-check.
"""
import os, duckdb, json
HERE=os.path.dirname(os.path.abspath(__file__)); ROOT=os.path.dirname(HERE)
STORE=f"{ROOT}/data/records.parquet"
con=duckdb.connect()
def q(sql): return con.execute(sql).fetchall()

tot=q(f"SELECT count(*) FROM read_parquet('{STORE}')")[0][0]
ents=q(f"SELECT count(DISTINCT entity_key) FROM read_parquet('{STORE}') WHERE entity_key IS NOT NULL AND entity_key<>''")[0][0]
fed=q(f"SELECT count(*) FROM read_parquet('{STORE}') WHERE dataset LIKE 'federal:%'")[0][0]
multi=q(f"""WITH e AS (SELECT entity_key, count(DISTINCT source_dataset) s FROM read_parquet('{STORE}')
   WHERE entity_key IS NOT NULL AND entity_key<>'' GROUP BY 1)
   SELECT count(*) FROM e WHERE s>=2""")[0][0]
multi_fedcity=q(f"""WITH e AS (SELECT entity_key,
     count(DISTINCT CASE WHEN dataset LIKE 'federal:%' THEN 'f' END) f,
     count(DISTINCT CASE WHEN dataset NOT LIKE 'federal:%' THEN dataset END) c
   FROM read_parquet('{STORE}') WHERE entity_key IS NOT NULL AND entity_key<>'' GROUP BY 1)
   SELECT count(*) FROM e WHERE f>=1 AND c>=1""")[0][0]

print("=== ENTITY RESOLUTION AT SCALE ===")
print(f"total records           {tot:,}")
print(f"federal records         {fed:,}")
print(f"distinct entity_keys    {ents:,}")
print(f"unify across 2+ sources {multi:,}")
print(f"unify federal + city    {multi_fedcity:,}")

print("\n=== FALSE-MERGE spot-check (entity_key collapsing DISTINCT legal orgs) ===")
# Each IRS record has a distinct EIN. One entity_key -> many EINs = distinct orgs merged.
fm=q(f"""SELECT entity_key, count(DISTINCT json_extract_string(attributes,'$.ein')) eins,
      count(DISTINCT json_extract_string(attributes,'$.state')) states, count(*) recs
   FROM read_parquet('{STORE}')
   WHERE dataset='federal:irs_990' AND entity_key IS NOT NULL AND entity_key<>''
   GROUP BY 1 HAVING eins>1 ORDER BY eins DESC LIMIT 12""")
if fm:
    merged_keys=q(f"""WITH e AS (SELECT entity_key, count(DISTINCT json_extract_string(attributes,'$.ein')) eins
        FROM read_parquet('{STORE}') WHERE dataset='federal:irs_990' GROUP BY 1)
        SELECT count(*), sum(eins) FROM e WHERE eins>1""")[0]
    print(f"IRS entity_keys that merge >1 distinct EIN: {merged_keys[0]:,} keys collapsing {merged_keys[1]:,} legal orgs")
    print("worst offenders (name -> distinct EINs merged under one entity_key):")
    for k,eins,states,recs in fm:
        print(f"  {k[:44]:46} {eins:>5} EINs / {states} states")
    print("\nVERDICT: name-normalization entity_key OVER-MERGES at scale (common names collapse).")
    print("It is fine as a JOIN HINT + for distinctive names (GE, JPMorgan), but a production")
    print("canonical business_entity needs a stronger key (EIN/CIK/address disambiguation).")

print("\n=== TRUE unification still holds (distinctive names) ===")
for name in ["GENERAL ELECTRIC","JPMORGAN","LOCKHEED"]:
    r=q(f"""SELECT list(DISTINCT dataset_type) FROM read_parquet('{STORE}')
       WHERE entity_key ILIKE '%{name}%'""")
    if r and r[0][0]: print(f"  {name:18} -> {sorted(set(r[0][0]))}")
