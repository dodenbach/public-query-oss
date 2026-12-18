#!/usr/bin/env python3
"""
Ownership bridge — FULL local build (no Modal): the COMPLETE modal_ownership.py
resolution ported locally, adding STORE-CANONICAL adoption on top of the validated
cluster+self version (ingest/ownership_bridge_local.py). Precedence (precision):
  (a) cluster whose store-matched members point to EXACTLY ONE strong canonical id
      -> adopt it (shell-LLC -> real parent, incl UEI/SAM/EIN/CIK)
  (b) coherent owner-mailing cluster -> OWNCL:state:md5(mail)
  (c) lone owner matched to a single store canonical id -> adopt it
  (d) self -> NA:md5(nkey|mail_ab)
Person-exclusion (from the validated version) applied at extraction: is_entity gate
+ serve's looks_personal + bare LAST-FIRST, minus any strong org token (& / AND are
NOT org tokens). full_store = local data/records/*.parquet (14.5M entity records).

Output: data/bridge/owns_edges.parquet + owner_entity.parquet (schema == modal_ownership).
"""
import os, sys, glob, duckdb
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "server"))
import store

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LAKE = os.path.join(ROOT, "..", "data", "lake", "parcels")
RECS = os.path.join(ROOT, "data", "records")
OUT = os.environ.get("PQ_BRIDGE_OUT") or os.path.join(ROOT, "data", "bridge"); os.makedirs(OUT, exist_ok=True)
STATES = sys.argv[1] if len(sys.argv) > 1 else "*"
P = f"{LAKE}/{STATES}/*.parquet"

ORG = (r"L\s?L\s?C|\bINC\b|CORP|\bCO\b|\bLP\b|LLP|LLLP|\bLTD\b|COMPANY|TRUST|\bTR\b|ASSOC|ASSN|"
       r"PARTNER|HOLDING|PROPERT|ENTERPRISE|ESTATE|FAMILY|FARM|RANCH|\bLAND\b|CATTLE|RENTAL|"
       r"HOMES?|BUILDER|DEVELOP|INVEST|REALT|MGMT|MANAGEMENT|GROUP|FUND|CAPITAL|VENTURE|\bLLC\b|\bPLC\b|"
       r"BANK|MORTGAGE|CHURCH|SCHOOL|DISTRICT|\bISD\b|CITY|COUNTY|STATE|AUTHORITY|\bHOA\b|FOUNDATION|\bDIST\b")
BARE_PERSON = r"^[A-Z][A-Za-z-]+[, ]+[A-Z][A-Za-z-]+(\s+[A-Z]\.?)?(\s+(JR|SR|II|III|IV))?$"

# CANON_ID mirrors resolver.py (from modal_ownership.py) — r=record row, x=SAM xwalk
CANON_ID = r"""CASE
  WHEN json_extract_string(r.attributes,'$.uei')<>'' AND json_extract_string(r.attributes,'$.uei') IS NOT NULL THEN 'UEI:'||json_extract_string(r.attributes,'$.uei')
  WHEN json_extract_string(r.attributes,'$.ein')<>'' AND json_extract_string(r.attributes,'$.ein') IS NOT NULL THEN 'EIN:'||json_extract_string(r.attributes,'$.ein')
  WHEN json_extract_string(r.attributes,'$.cik')<>'' AND json_extract_string(r.attributes,'$.cik') IS NOT NULL THEN 'CIK:'||json_extract_string(r.attributes,'$.cik')
  WHEN json_extract_string(r.attributes,'$.npi')<>'' AND json_extract_string(r.attributes,'$.npi') IS NOT NULL THEN 'NPI:'||json_extract_string(r.attributes,'$.npi')
  WHEN r.dataset='federal:fdic' THEN 'FDIC:'||replace(r.record_id,'federal:fdic:','')
  WHEN r.dataset='federal:fec'  THEN 'FEC:'||replace(r.record_id,'federal:fec:','')
  WHEN x.uei IS NOT NULL THEN 'UEI:'||x.uei
  WHEN r.entity_key<>'' AND r.entity_key IS NOT NULL AND r.address_base<>'' AND r.address_base IS NOT NULL THEN 'NA:'||md5(r.entity_key||'|'||r.address_base)
  ELSE 'REC:'||r.record_id END"""

con = duckdb.connect(); con.execute("PRAGMA threads=6"); con.execute("SET preserve_insertion_order=false")
con.execute(store._MACROS)
con.execute(r"CREATE OR REPLACE MACRO mnorm(x) AS nullif(trim(regexp_replace(upper(x),'[^A-Za-z0-9]+',' ','g')),'');")

print("1) entity owners (double person-exclusion) ...", flush=True)
con.execute(f"""CREATE OR REPLACE TABLE owners AS
  SELECT state,
    CASE WHEN parcel IS NOT NULL AND parcel<>'' THEN parcel
         ELSE 'SYN:'||state||':'||md5(base(situs_addr)||'|'||coalesce(situs_city,'')) END parcel_id,
    CASE WHEN parcel IS NOT NULL AND parcel<>'' THEN 'apn' ELSE 'synthesized' END parcel_id_kind,
    county, collapse(owner) owner_name, entkey(owner) nkey, base(mail_addr) mail_ab,
    mnorm(concat_ws(' ', mail_addr, CAST(mail_zip AS VARCHAR))) mail_norm
  FROM read_parquet('{P}', union_by_name=true)
  WHERE is_entity=true AND coalesce(excluded_owner,false)=false
    AND owner IS NOT NULL AND owner<>'' AND entkey(owner) IS NOT NULL AND entkey(owner)<>''
    AND (parcel IS NOT NULL AND parcel<>'' OR situs_addr IS NOT NULL AND situs_addr<>'')
    AND NOT ((looks_personal(collapse(owner)) OR regexp_matches(collapse(owner),'{BARE_PERSON}'))
             AND NOT regexp_matches(collapse(owner),'{ORG}'))""")
print("   owners:", con.execute("SELECT count(*) FROM owners").fetchone()[0], flush=True)

print("2) load persisted store_match (strong-id federal dossier crosswalk) ...", flush=True)
SM = os.path.join(ROOT, "data", "bridge", "store_match.parquet")
if os.path.exists(SM):
    con.execute(f"CREATE OR REPLACE TABLE store_match AS SELECT * FROM read_parquet('{SM}')")
    print("   strong store match-keys:", con.execute("SELECT count(*) FROM store_match").fetchone()[0], flush=True)
else:
    con.execute("CREATE OR REPLACE TABLE store_match(nkey VARCHAR, ab VARCHAR, canonical_entity_id VARCHAR, tier VARCHAR, link VARCHAR)")
    print("   store_match.parquet ABSENT -> cluster+self only (run build_store_match.py first)", flush=True)

print("3) clusters + resolve (cluster+store -> cluster -> store -> self) ...", flush=True)
con.execute("""CREATE OR REPLACE TABLE clusters AS
  SELECT state, mail_norm FROM owners WHERE mail_norm IS NOT NULL GROUP BY 1,2
  HAVING count(DISTINCT parcel_id)>=2 AND count(DISTINCT split_part(trim(owner_name),' ',1))<=3""")
con.execute("""CREATE OR REPLACE TABLE owner_tagged AS
  SELECT o.*, sm.canonical_entity_id store_id, sm.tier store_tier, sm.link store_link,
         CASE WHEN c.mail_norm IS NOT NULL THEN true ELSE false END in_cluster
  FROM owners o LEFT JOIN store_match sm ON sm.nkey=o.nkey AND sm.ab=o.mail_ab
                LEFT JOIN clusters c ON c.state=o.state AND c.mail_norm=o.mail_norm""")
con.execute("""CREATE OR REPLACE TABLE cluster_store AS
  SELECT state, mail_norm, any_value(store_id) store_id, any_value(store_tier) store_tier, any_value(store_link) store_link
  FROM owner_tagged WHERE in_cluster AND store_id IS NOT NULL
  GROUP BY 1,2 HAVING count(DISTINCT store_id)=1""")
con.execute("""CREATE OR REPLACE TABLE resolved AS
  SELECT ot.state, ot.county, ot.parcel_id, ot.parcel_id_kind, ot.owner_name, ot.nkey, ot.mail_ab, ot.mail_norm,
    CASE WHEN ot.in_cluster AND cs.store_id IS NOT NULL THEN cs.store_id
         WHEN ot.in_cluster THEN 'OWNCL:'||ot.state||':'||md5(ot.mail_norm)
         WHEN ot.store_id IS NOT NULL THEN ot.store_id
         ELSE 'NA:'||md5(ot.nkey||'|'||coalesce(ot.mail_ab,'')) END resolved_entity_id,
    CASE WHEN ot.in_cluster AND cs.store_id IS NOT NULL THEN 'cluster->'||cs.store_link
         WHEN ot.in_cluster THEN 'owner-cluster'
         WHEN ot.store_id IS NOT NULL THEN ot.store_link ELSE 'name+address(self)' END link_type,
    CASE WHEN ot.in_cluster AND cs.store_id IS NOT NULL THEN cs.store_tier
         WHEN ot.in_cluster THEN 'MEDIUM'
         WHEN ot.store_id IS NOT NULL THEN ot.store_tier ELSE 'LOW' END tier
  FROM owner_tagged ot LEFT JOIN cluster_store cs ON cs.state=ot.state AND cs.mail_norm=ot.mail_norm""")

print("4) persist owns_edges + owner_entity ...", flush=True)
con.execute(f"""COPY (
  SELECT resolved_entity_id, parcel_id, any_value(parcel_id_kind) parcel_id_kind,
         any_value(state) parcel_state, any_value(county) parcel_county,
         any_value(owner_name) owner_name, any_value(nkey) owner_nkey,
         any_value(mail_norm) owner_mail_norm, any_value(link_type) link_type, any_value(tier) tier
  FROM resolved GROUP BY resolved_entity_id, parcel_id
) TO '{OUT}/owns_edges.parquet' (FORMAT PARQUET)""")
con.execute(f"""COPY (
  SELECT resolved_entity_id, mode(owner_name) rep_name,
         count(DISTINCT parcel_id) n_parcels, count(DISTINCT owner_nkey) n_owner_names,
         count(DISTINCT parcel_state) n_states, list(DISTINCT parcel_state) states,
         any_value(link_type) link_type, any_value(tier) tier,
         (resolved_entity_id NOT LIKE 'OWNCL:%' AND resolved_entity_id NOT LIKE 'NA:%') has_strong_id,
         (resolved_entity_id LIKE 'UEI:%' OR resolved_entity_id LIKE 'EIN:%' OR resolved_entity_id LIKE 'CIK:%' OR resolved_entity_id LIKE 'NA:%') dossier_candidate
  FROM read_parquet('{OUT}/owns_edges.parquet') GROUP BY resolved_entity_id
) TO '{OUT}/owner_entity.parquet' (FORMAT PARQUET)""")
from collections import Counter
ne, noe = (con.execute(f"SELECT count(*) FROM read_parquet('{OUT}/owns_edges.parquet')").fetchone()[0],
           con.execute(f"SELECT count(*) FROM read_parquet('{OUT}/owner_entity.parquet')").fetchone()[0])
print(f"\nowns_edges: {ne:,} | owner_entity: {noe:,}")
print("link_type mix:", con.execute(f"SELECT link_type, count(*) FROM read_parquet('{OUT}/owner_entity.parquet') GROUP BY 1 ORDER BY 2 DESC").fetchall())
strong = con.execute(f"SELECT count(*) FROM read_parquet('{OUT}/owner_entity.parquet') WHERE has_strong_id").fetchone()[0]
print(f"owner-entities with a STRONG canonical id (UEI/EIN/CIK/store-adopted): {strong:,}")
