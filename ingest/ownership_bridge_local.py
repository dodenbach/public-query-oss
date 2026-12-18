#!/usr/bin/env python3
"""
Ownership bridge — LOCAL build (no Modal), porting the EXACT resolution logic from
ingest/modal_ownership.py so the API's built-but-unfed /parcel + /entity/{id}/owns
endpoints light up with real ownership/portfolio/shell-LLC data.

This VALIDATION build runs the moat core: entity-owner extraction (person-exclusion
by construction: is_entity=true AND NOT excluded_owner) + coherent owner-mailing
CLUSTERS (>=2 parcels, <=3 owner first-tokens per mail drop = numbered shell-LLCs
collapsed into ONE owner-entity, catches institutional investors) + self name+addr
NA ids. STORE-CANONICAL adoption (owner -> UEI/SAM canonical) is layered on in the
full post-launch build; the cluster+self resolution is the bulk of the portfolio value.

Output: data/bridge/owns_edges.parquet + owner_entity.parquet (schema == modal_ownership).
Usage: ownership_bridge_local.py [state_glob]   (default all local states)
"""
import os, sys, duckdb
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "server"))
import store

HERE = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(HERE)
LAKE = os.path.join(ROOT, "..", "data", "lake", "parcels")
OUT = os.path.join(ROOT, "data", "bridge"); os.makedirs(OUT, exist_ok=True)
STATES = sys.argv[1] if len(sys.argv) > 1 else "*"
P = f"{LAKE}/{STATES}/*.parquet"

# ORG-suffix tokens: presence => a named BUSINESS even if it starts with a person name
# (keeps "EDWARD D JONES & CO LP"; only bare individuals without any org token are dropped).
# Strong business/org tokens ONLY. Deliberately EXCLUDES '&' and 'AND' — those appear in
# person couples ("JOHN AND NANCY BANKS", "JAMES & MARY SMITH") and are NOT a reliable
# business signal; a real firm ("Smith & Jones LLC") still carries LLC/INC. Precision toward
# person-exclusion: an ampersand-joined pair with no strong token is treated as individuals.
ORG = (r"L\s?L\s?C|\bINC\b|CORP|\bCO\b|\bLP\b|LLP|LLLP|\bLTD\b|COMPANY|TRUST|\bTR\b|ASSOC|ASSN|"
       r"PARTNER|HOLDING|PROPERT|ENTERPRISE|ESTATE|FAMILY|FARM|RANCH|\bLAND\b|CATTLE|RENTAL|"
       r"HOMES?|BUILDER|DEVELOP|INVEST|REALT|MGMT|MANAGEMENT|GROUP|FUND|CAPITAL|VENTURE|\bLLC\b|\bPLC\b|"
       r"CHURCH|MINISTR|SCHOOL|DISTRICT|\bISD\b|CITY|COUNTY|STATE|AUTHORITY|\bHOA\b|FOUNDATION|\bDIST\b")
BARE_PERSON = r"^[A-Z][A-Za-z-]+[, ]+[A-Z][A-Za-z-]+(\s+[A-Z]\.?)?(\s+(JR|SR|II|III|IV))?$"

con = duckdb.connect()
con.execute("PRAGMA threads=6")
con.execute(store._MACROS)          # canonical macros + looks_personal / is_biz_safe (the serve's own classifier)
con.execute(r"CREATE OR REPLACE MACRO mnorm(x) AS nullif(trim(regexp_replace(upper(x),'[^A-Za-z0-9]+',' ','g')),'');")

print("1) extracting entity owners (DOUBLE person-exclusion) from local lake ...", flush=True)
# Gate 1: the lake is_entity flag (necessary but NOT sufficient — it leaks bare individuals
# like 'BANKS, SAMUEL LEE'). Gate 2 (added): drop any owner that is person-shaped
# (looks_personal OR bare LAST-FIRST) AND carries NO org token. Named businesses that start
# with a person name (Edward D Jones & Co LP) keep their org token and pass.
con.execute(f"""CREATE OR REPLACE TABLE owners AS
  SELECT state,
    CASE WHEN parcel IS NOT NULL AND parcel<>'' THEN parcel
         ELSE 'SYN:'||state||':'||md5(base(situs_addr)||'|'||coalesce(situs_city,'')) END parcel_id,
    CASE WHEN parcel IS NOT NULL AND parcel<>'' THEN 'apn' ELSE 'synthesized' END parcel_id_kind,
    county, collapse(owner) owner_name, entkey(owner) nkey, base(mail_addr) mail_ab,
    mnorm(concat_ws(' ', mail_addr, CAST(mail_zip AS VARCHAR))) mail_norm
  FROM read_parquet('{P}', union_by_name=true)
  WHERE is_entity=true AND coalesce(excluded_owner,false)=false
    AND owner IS NOT NULL AND owner<>''
    AND (parcel IS NOT NULL AND parcel<>'' OR situs_addr IS NOT NULL AND situs_addr<>'')
    AND entkey(owner) IS NOT NULL AND entkey(owner)<>''
    AND NOT (
      (looks_personal(collapse(owner)) OR regexp_matches(collapse(owner), '{BARE_PERSON}'))
      AND NOT regexp_matches(collapse(owner), '{ORG}')
    )""")
nrow, nparc, nst = con.execute("SELECT count(*), count(DISTINCT parcel_id), count(DISTINCT state) FROM owners").fetchone()
print(f"   entity-owner parcel rows: {nrow:,} | distinct parcels {nparc:,} | {nst} states", flush=True)

print("2) coherent owner-mailing clusters (shell-LLC collapse) ...", flush=True)
con.execute("""CREATE OR REPLACE TABLE clusters AS
  SELECT state, mail_norm, count(DISTINCT parcel_id) n_parcels,
         count(DISTINCT split_part(trim(owner_name),' ',1)) n_first_tokens
  FROM owners WHERE mail_norm IS NOT NULL GROUP BY 1,2
  HAVING count(DISTINCT parcel_id)>=2 AND count(DISTINCT split_part(trim(owner_name),' ',1))<=3""")
ncl = con.execute("SELECT count(*) FROM clusters").fetchone()[0]
print(f"   coherent clusters: {ncl:,}", flush=True)

print("3) resolving owners -> entity ids (cluster -> self NA) ...", flush=True)
con.execute("""CREATE OR REPLACE TABLE resolved AS
  SELECT o.state, o.county, o.parcel_id, o.parcel_id_kind, o.owner_name, o.nkey, o.mail_ab, o.mail_norm,
    CASE WHEN c.mail_norm IS NOT NULL THEN 'OWNCL:'||o.state||':'||md5(o.mail_norm)
         ELSE 'NA:'||md5(o.nkey||'|'||coalesce(o.mail_ab,'')) END resolved_entity_id,
    CASE WHEN c.mail_norm IS NOT NULL THEN 'owner-cluster' ELSE 'name+address(self)' END link_type,
    CASE WHEN c.mail_norm IS NOT NULL THEN 'MEDIUM' ELSE 'LOW' END tier
  FROM owners o LEFT JOIN clusters c ON c.state=o.state AND c.mail_norm=o.mail_norm""")

print("4) persisting owns_edges + owner_entity ...", flush=True)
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
         (resolved_entity_id LIKE 'NA:%') dossier_candidate
  FROM read_parquet('{OUT}/owns_edges.parquet') GROUP BY resolved_entity_id
) TO '{OUT}/owner_entity.parquet' (FORMAT PARQUET)""")

ne, noe = (con.execute(f"SELECT count(*) FROM read_parquet('{OUT}/owns_edges.parquet')").fetchone()[0],
           con.execute(f"SELECT count(*) FROM read_parquet('{OUT}/owner_entity.parquet')").fetchone()[0])
print(f"\nowns_edges: {ne:,} | owner_entity (distinct owner-entities): {noe:,}")
print("\n=== VALIDATION: top portfolios (shell-LLC clusters collapsed) ===")
for r in con.execute(f"""SELECT rep_name, n_parcels, n_owner_names, n_states, link_type
    FROM read_parquet('{OUT}/owner_entity.parquet') WHERE link_type='owner-cluster'
    ORDER BY n_parcels DESC LIMIT 12""").fetchall():
    print(f"  {str(r[0])[:38]:38} parcels={r[1]:>6} distinct_LLC_names={r[2]:>4} states={r[3]}")
print("\n=== person-leak check: any resolved owner look like an individual? ===")
leak = con.execute(f"""SELECT count(*) FROM read_parquet('{OUT}/owner_entity.parquet')
  WHERE NOT regexp_matches(rep_name,'LLC|INC|CORP|\\bCO\\b|LP|LLP|LTD|COMPANY|TRUST|PROPERTIES|HOLDINGS|HOMES|GROUP|ENTERPRISE|ASSOC|PARTNERS|BANK|FUND|CAPITAL|REALTY|MANAGEMENT|INVEST|VENTURES|DEVELOPMENT')""").fetchone()[0]
print(f"  owner-entities WITHOUT a business token: {leak} (lake is_entity gate should keep this low)")
