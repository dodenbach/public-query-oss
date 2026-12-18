"""
OWNERSHIP BRIDGE — resolve parcel OWNERS into the canonical-entity graph so a
business entity carries an explicit `owns` edge to the parcels it OWNS, not just
the parcels it is co-located at. Before this, the parcel owner was a display
string fetched live from the read-only lake and NEVER persisted or resolved; the
two halves of the store (entity graph + property spine) joined only by
co-location (record address -> parcel). This makes it ONE graph joined by
ownership, unlocking beneficial-ownership / portfolio / shell-company queries.

METHOD (precision over recall):
  1. Extract entity owners from the READ-ONLY lake: is_entity=true AND NOT
     excluded_owner (individuals are is_entity=false -> NEVER indexed as a person;
     standing person-level exclusion). Owner mailing address = the entity-side
     address for matching + clustering.
  2. Resolve each entity owner to a canonical entity, in strict precedence:
     (a) STORE-CANONICAL — owner (name + mailing street) matches the store's
         canonical entity crosswalk (built from records.parquet via the resolver's
         own CANON_ID logic incl. the SAM UEI crosswalk) for EXACTLY ONE canonical
         id -> adopt it (UEI/EIN/CIK/FDIC/NPI = HIGH, NA name+address = MEDIUM).
         Ambiguous (name+addr -> >1 canonical) is dropped, never false-attached.
     (b) OWNER-CLUSTER — reuses the resolve-entities.ts coherent-mailing-cluster
         definition (>=2 parcels at one mailing address whose owner names share
         <=3 distinct first-tokens; the validated rule that catches Invitation
         Homes / MCH SFR and drops tax-servicer PO boxes). Collapses many numbered
         shell LLCs at one mail drop into ONE canonical owner-entity (OWNCL:...).
         If a coherent cluster's store-matched members point to EXACTLY ONE strong
         canonical id, the whole cluster adopts it (the shell -> real-parent unmask).
     (c) SELF name+address — a lone business owner keeps its own NA:md5(name|addr)
         id (same namespace as the resolver, so a future store record joins it).
  3. Persist an explicit `owns` edge: canonical_entity_id -> parcel_id(s), to the
     volume store. Owner was never persisted before — this is the change.

COMPLIANCE: business/LLC/corp/trust/org owners only (is_entity); INDIVIDUAL owners
never become a person entity. Owner = public assessor record. Precision over
recall (candidate/skip when ambiguous; never false-attach ownership). Lake is
strictly READ-ONLY. Isolated from production.

Run:  modal run --detach ingest/modal_ownership.py::resolve
      modal run ingest/modal_ownership.py::demo --entity-id 'UEI:...'
"""
import modal

app = modal.App("pq-ownership")
img = modal.Image.debian_slim().pip_install("duckdb==1.1.3")
vol = modal.Volume.from_name("YOUR-R2-BUCKET")          # READ-ONLY 40-state parcel lake
fed = modal.Volume.from_name("pq-federal-bulk")   # records.parquet + pq_spine/ (owns edge lands here)

# Normalization shared with server/store.py + resolver.py (identical macros = joinable keys)
MACROS = r"""
CREATE OR REPLACE MACRO collapse(x) AS regexp_replace(upper(trim(x)),'\s+',' ','g');
CREATE OR REPLACE MACRO stdsuf(x) AS regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(x,'\bAVENUE\b','AVE'),'\bSTREET\b','ST'),'\bBOULEVARD\b','BLVD'),'\bDRIVE\b','DR'),'\bROAD\b','RD'),'\bPLACE\b','PL'),'\bCOURT\b','CT'),'\bPARKWAY\b','PKWY'),'\bTERRACE\b','TER');
CREATE OR REPLACE MACRO base(x) AS coalesce(nullif(regexp_extract(stdsuf(collapse(x)),'^(.*\s(?:ST|AVE|AV|BLVD|DR|RD|PL|CT|LN|PKWY|TER|WAY|HWY|SQ|PLZ|CIR|XING|ROW|PATH|PT|TRL|WALK))(?:\s|$)',1),''),stdsuf(collapse(x)));
CREATE OR REPLACE MACRO entkey(x) AS regexp_replace(regexp_replace(collapse(x),'[.,]',''),'\b(LLC|L L C|INC|INCORPORATED|CORP|CORPORATION|CO|LP|LLP|LTD|COMPANY)\b$','');
CREATE OR REPLACE MACRO mnorm(x) AS nullif(trim(regexp_replace(upper(x),'[^A-Za-z0-9]+',' ','g')),'');
"""

# store canonical id + link, mirrors resolver.py CANON_ID/CANON_LINK (r=record, x=SAM xwalk)
CANON_ID = r"""
CASE
  WHEN json_extract_string(r.attributes,'$.uei')<>'' AND json_extract_string(r.attributes,'$.uei') IS NOT NULL THEN 'UEI:'||json_extract_string(r.attributes,'$.uei')
  WHEN json_extract_string(r.attributes,'$.ein')<>'' AND json_extract_string(r.attributes,'$.ein') IS NOT NULL THEN 'EIN:'||json_extract_string(r.attributes,'$.ein')
  WHEN json_extract_string(r.attributes,'$.cik')<>'' AND json_extract_string(r.attributes,'$.cik') IS NOT NULL THEN 'CIK:'||json_extract_string(r.attributes,'$.cik')
  WHEN json_extract_string(r.attributes,'$.npi')<>'' AND json_extract_string(r.attributes,'$.npi') IS NOT NULL THEN 'NPI:'||json_extract_string(r.attributes,'$.npi')
  WHEN r.dataset='federal:fdic' THEN 'FDIC:'||replace(r.record_id,'federal:fdic:','')
  WHEN r.dataset='federal:fec'  THEN 'FEC:'||replace(r.record_id,'federal:fec:','')
  WHEN x.uei IS NOT NULL THEN 'UEI:'||x.uei
  WHEN r.entity_key<>'' AND r.entity_key IS NOT NULL AND r.address_base<>'' AND r.address_base IS NOT NULL THEN 'NA:'||md5(r.entity_key||'|'||r.address_base)
  ELSE 'REC:'||r.record_id
END"""


@app.function(image=img, volumes={"/lake": vol, "/fed": fed}, timeout=10800, cpu=16.0, memory=131072)
def resolve():
    import duckdb, os, json, glob
    con = duckdb.connect(); con.execute("SET threads=16"); con.execute("SET preserve_insertion_order=false")
    os.makedirs("/fed/pq_spine", exist_ok=True)
    con.execute("PRAGMA temp_directory='/fed/pq_spine/tmp'"); con.execute("SET max_temp_directory_size='200GiB'")
    con.execute(MACROS)
    OUT = "/fed/pq_spine"

    # FULL staged store = records.parquet + every soc_* (SoS/license bulk) + gov_* (gov/legal,
    # spending, USASpending history). The owner->entity match runs against ALL of it, so new
    # SoS/business entities (TX franchise, etc.) are matchable when the bridge is re-run.
    _cols = "record_id, dataset, entity_key, entity_name, address_base, attributes"
    _extra = sorted(glob.glob("/fed/soc_*.parquet")) + sorted(glob.glob("/fed/gov_*.parquet"))
    _parts = [f"SELECT {_cols} FROM read_parquet('/fed/records.parquet')"] + \
             [f"SELECT {_cols} FROM read_parquet('{p}')" for p in _extra]
    con.execute("CREATE OR REPLACE VIEW full_store AS " + " UNION ALL BY NAME ".join(_parts))
    print(f"   full store = records.parquet + {len(_extra)} soc_/gov_ files", flush=True)

    # ---- 1) ENTITY OWNERS from the READ-ONLY lake -------------------------------
    # parcel_id derivation IDENTICAL to modal_spine.py so owns edges join the spine.
    # Gate: is_entity (business/LLC/corp/trust/org) AND NOT excluded_owner. Individuals
    # (is_entity=false) are never extracted -> standing person-level exclusion.
    print("1) extracting entity owners from read-only lake ...", flush=True)
    con.execute("""CREATE OR REPLACE TABLE owners AS
      SELECT state,
        -- float-coercion strip on the APN (canon.SQL_CLEAN_PARCEL): '379.0'->'379' so the
        -- owns edge carries the real identifier, not a float-destroyed one (eval finding).
        CASE WHEN parcel IS NOT NULL AND parcel<>''
             THEN CASE WHEN regexp_full_match(CAST(parcel AS VARCHAR),'[0-9]+\\.0+')
                       THEN split_part(CAST(parcel AS VARCHAR),'.',1) ELSE CAST(parcel AS VARCHAR) END
             ELSE 'SYN:'||state||':'||md5(base(situs_addr)||'|'||coalesce(situs_city,'')) END parcel_id,
        CASE WHEN parcel IS NOT NULL AND parcel<>'' THEN 'apn' ELSE 'synthesized' END parcel_id_kind,
        county,
        collapse(owner) owner_name,
        entkey(owner) nkey,
        base(mail_addr) mail_ab,
        mnorm(concat_ws(' ', mail_addr, mail_city, mail_state, CAST(mail_zip AS VARCHAR))) mail_norm
      FROM read_parquet('/lake/parcels/*/*.parquet', union_by_name=true)
      WHERE is_entity=true AND coalesce(excluded_owner,false)=false
        AND owner IS NOT NULL AND owner<>''
        AND (parcel IS NOT NULL AND parcel<>'' OR situs_addr IS NOT NULL AND situs_addr<>'')
        AND entkey(owner) IS NOT NULL AND entkey(owner)<>''""")
    n_owner_rows, n_parcels_all, n_states = con.execute(
        "SELECT count(*), count(DISTINCT parcel_id), count(DISTINCT state) FROM owners").fetchone()
    print(f"   entity-owner parcel rows: {n_owner_rows:,} | distinct parcels {n_parcels_all:,} | {n_states} states", flush=True)

    # ---- 2) STORE canonical crosswalk keyed by (nkey, address_base) -------------
    # Build the store's canonical ids (resolver logic incl. SAM UEI crosswalk), then
    # a precision-gated lookup: (nkey, addr_base) -> canonical id ONLY where it maps
    # to EXACTLY ONE canonical entity. name+address that is ambiguous is dropped.
    print("2) building store canonical crosswalk (name+address -> canonical) ...", flush=True)
    con.execute("""CREATE OR REPLACE TABLE sam_xwalk AS
      SELECT entity_key ek, address_base ab, any_value(json_extract_string(attributes,'$.uei')) uei
      FROM full_store
      WHERE dataset='federal:sam_entity' AND entity_key<>'' AND entity_key IS NOT NULL
        AND address_base<>'' AND address_base IS NOT NULL
      GROUP BY 1,2 HAVING count(DISTINCT json_extract_string(attributes,'$.uei'))=1""")
    con.execute(f"""CREATE OR REPLACE TABLE store_canon AS
      SELECT entkey(coalesce(r.entity_name, r.entity_key)) nkey, r.address_base ab,
             {CANON_ID} canonical_entity_id
      FROM full_store r
      LEFT JOIN sam_xwalk x ON x.ek=r.entity_key AND x.ab=r.address_base
      WHERE r.address_base<>'' AND r.address_base IS NOT NULL
        AND entkey(coalesce(r.entity_name, r.entity_key)) IS NOT NULL
        AND entkey(coalesce(r.entity_name, r.entity_key))<>''""")
    # precision gate: keep only (nkey, ab) that resolve to a single canonical id
    con.execute("""CREATE OR REPLACE TABLE store_match AS
      SELECT nkey, ab, any_value(canonical_entity_id) canonical_entity_id,
             CASE WHEN any_value(canonical_entity_id) LIKE 'NA:%' THEN 'MEDIUM'
                  WHEN any_value(canonical_entity_id) LIKE 'REC:%' THEN 'LOW' ELSE 'HIGH' END tier,
             regexp_extract(any_value(canonical_entity_id),'^([A-Z]+):',1) link
      FROM store_canon
      WHERE canonical_entity_id NOT LIKE 'REC:%'
      GROUP BY 1,2 HAVING count(DISTINCT canonical_entity_id)=1""")
    nmatchkeys = con.execute("SELECT count(*) FROM store_match").fetchone()[0]
    print(f"   store canonical match-keys (precision-gated): {nmatchkeys:,}", flush=True)

    # ---- 3) COHERENT MAILING CLUSTERS (reuse resolve-entities.ts definition) -----
    # A mailing address is ONE investor entity iff its owners share <=3 distinct
    # first-tokens (drops registered-agent / tax-servicer drops) AND it holds >=2
    # parcels. This is the exact coherence rule validated in the old lead product.
    # ADDRESS-FREQUENCY SUPPRESSION (the Rocket lesson, 2026-08-15): a SERVICER / bank /
    # property-manager MAILING address (e.g. Rocket Mortgage's mailroom) is shared by
    # hundreds of UNRELATED owners nationwide, so unrelated parcels folded into the
    # servicer's entity (the eval: two Maricopa individuals absorbed into Rocket). The
    # local per-state coherence guards can't catch it — one state samples only a few of
    # the servicer's parcels. So exclude GLOBALLY high-fanout mailing addresses (shared by
    # > 25 distinct owner-name keys across ALL states) from clustering entirely; a real
    # family/investor address has a handful of names, a servicer has hundreds.
    con.execute("""CREATE OR REPLACE TABLE mail_fanout AS
      SELECT mail_norm, count(DISTINCT nkey) dn
      FROM owners WHERE mail_norm IS NOT NULL GROUP BY 1""")
    nsvc = con.execute("SELECT count(*) FROM mail_fanout WHERE dn > 25").fetchone()[0]
    print(f"   servicer/mail-drop addresses excluded (>25 distinct owners): {nsvc:,}", flush=True)
    print("3) deriving coherent owner-mailing clusters ...", flush=True)
    con.execute("""CREATE OR REPLACE TABLE clusters AS
      SELECT o.state, o.mail_norm,
             count(DISTINCT o.parcel_id) n_parcels,
             count(DISTINCT o.nkey) n_names,
             count(DISTINCT split_part(trim(o.owner_name),' ',1)) n_first_tokens,
             mode(o.owner_name) rep_name
      FROM owners o JOIN mail_fanout f USING (mail_norm)
      WHERE o.mail_norm IS NOT NULL AND f.dn <= 25
      GROUP BY 1,2
      HAVING count(DISTINCT o.parcel_id)>=2 AND count(DISTINCT split_part(trim(o.owner_name),' ',1))<=3""")
    ncl = con.execute("SELECT count(*) FROM clusters").fetchone()[0]
    print(f"   coherent clusters: {ncl:,}", flush=True)

    # ---- 4) RESOLVE each owner row -> resolved_entity_id (strict precedence) ------
    print("4) resolving owners -> canonical entities ...", flush=True)
    # 4a) owner rows tagged with their store-match (if any) and cluster membership
    con.execute("""CREATE OR REPLACE TABLE owner_tagged AS
      SELECT o.*, sm.canonical_entity_id store_id, sm.tier store_tier, sm.link store_link,
             CASE WHEN c.mail_norm IS NOT NULL THEN true ELSE false END in_cluster
      FROM owners o
      LEFT JOIN store_match sm ON sm.nkey=o.nkey AND sm.ab=o.mail_ab
      LEFT JOIN clusters c ON c.state=o.state AND c.mail_norm=o.mail_norm""")
    # 4b) for each coherent cluster, does it resolve to EXACTLY ONE strong store id?
    #     (the shell -> real-parent adoption; precision-gated on distinct=1)
    con.execute("""CREATE OR REPLACE TABLE cluster_store AS
      SELECT state, mail_norm,
             any_value(store_id) store_id,
             any_value(store_tier) store_tier, any_value(store_link) store_link
      FROM owner_tagged
      WHERE in_cluster AND store_id IS NOT NULL
      GROUP BY 1,2 HAVING count(DISTINCT store_id)=1""")
    # 4c) final per-owner-row resolution
    con.execute("""CREATE OR REPLACE TABLE resolved AS
      SELECT ot.state, ot.county, ot.parcel_id, ot.parcel_id_kind, ot.owner_name,
             ot.nkey, ot.mail_ab, ot.mail_norm,
             CASE
               WHEN ot.in_cluster AND cs.store_id IS NOT NULL THEN cs.store_id
               WHEN ot.in_cluster THEN 'OWNCL:'||ot.state||':'||md5(ot.mail_norm)
               WHEN ot.store_id IS NOT NULL THEN ot.store_id
               ELSE 'NA:'||md5(ot.nkey||'|'||coalesce(ot.mail_ab,''))
             END resolved_entity_id,
             CASE
               WHEN ot.in_cluster AND cs.store_id IS NOT NULL THEN 'cluster->'||cs.store_link
               WHEN ot.in_cluster THEN 'owner-cluster'
               WHEN ot.store_id IS NOT NULL THEN ot.store_link
               ELSE 'name+address(self)'
             END link_type,
             CASE
               WHEN ot.in_cluster AND cs.store_id IS NOT NULL THEN cs.store_tier
               WHEN ot.in_cluster THEN 'MEDIUM'
               WHEN ot.store_id IS NOT NULL THEN ot.store_tier
               ELSE 'LOW'
             END tier
      FROM owner_tagged ot
      LEFT JOIN cluster_store cs ON cs.state=ot.state AND cs.mail_norm=ot.mail_norm""")

    # ---- 5) PERSIST the owns edges + the owner-entity crosswalk -------------------
    print("5) persisting owns edges + owner-entity crosswalk ...", flush=True)
    con.execute(f"""COPY (
      SELECT resolved_entity_id, parcel_id,
             any_value(parcel_id_kind) parcel_id_kind,
             any_value(state) parcel_state, any_value(county) parcel_county,
             any_value(owner_name) owner_name, any_value(nkey) owner_nkey,
             any_value(mail_norm) owner_mail_norm,
             any_value(link_type) link_type, any_value(tier) tier
      FROM resolved GROUP BY resolved_entity_id, parcel_id
    ) TO '{OUT}/owns_edges.parquet' (FORMAT PARQUET)""")
    con.execute(f"""COPY (
      SELECT resolved_entity_id,
             mode(owner_name) rep_name,
             count(DISTINCT parcel_id) n_parcels,
             count(DISTINCT owner_nkey) n_owner_names,
             count(DISTINCT parcel_state) n_states,
             list(DISTINCT parcel_state) states,
             any_value(link_type) link_type, any_value(tier) tier,
             (resolved_entity_id NOT LIKE 'OWNCL:%' AND resolved_entity_id NOT LIKE 'NA:%') has_strong_id,
             (resolved_entity_id LIKE 'UEI:%' OR resolved_entity_id LIKE 'EIN:%'
              OR resolved_entity_id LIKE 'CIK:%' OR resolved_entity_id LIKE 'NA:%') dossier_candidate
      FROM (SELECT resolved_entity_id, parcel_id, owner_name, owner_nkey, parcel_state, link_type, tier
            FROM read_parquet('{OUT}/owns_edges.parquet'))
      GROUP BY resolved_entity_id
    ) TO '{OUT}/owner_entity.parquet' (FORMAT PARQUET)""")
    fed.commit()

    # ---- 6) METRICS (the payoff), computed over the FULL data --------------------
    print("6) metrics ...", flush=True)
    E = f"read_parquet('{OUT}/owner_entity.parquet')"
    G = f"read_parquet('{OUT}/owns_edges.parquet')"
    tot_entities, tot_parcels, tot_edges = con.execute(
        f"SELECT count(*), (SELECT count(DISTINCT parcel_id) FROM {G}), (SELECT count(*) FROM {G}) FROM {E}").fetchone()
    by_tier = dict(con.execute(f"SELECT tier, count(*) FROM {E} GROUP BY 1 ORDER BY 2 DESC").fetchall())
    by_link = dict(con.execute(f"SELECT link_type, count(*) FROM {E} GROUP BY 1 ORDER BY 2 DESC").fetchall())
    # canonical business entities (store dossier ids) that now carry an owns edge
    dossier_entities = con.execute(
        f"SELECT count(*) FROM {E} WHERE resolved_entity_id LIKE 'UEI:%' OR resolved_entity_id LIKE 'EIN:%' OR resolved_entity_id LIKE 'CIK:%' OR resolved_entity_id LIKE 'FDIC:%' OR resolved_entity_id LIKE 'NPI:%'").fetchone()[0]
    # multi-LLC shell clusters collapsed: OWNCL/cluster-adopted entities with >=2 distinct owner names
    collapsed = con.execute(f"""SELECT count(*) n_clusters, sum(n_owner_names) names_collapsed, sum(n_parcels) parcels
      FROM {E} WHERE link_type LIKE 'owner-cluster%' OR link_type LIKE 'cluster->%'""").fetchone()
    biggest = con.execute(f"""SELECT resolved_entity_id, rep_name, n_parcels, n_owner_names, tier, link_type, states
      FROM {E} ORDER BY n_parcels DESC LIMIT 25""").fetchall()
    # biggest that ALSO carry a store dossier (owns + dossier on one canonical id)
    biggest_dossier = con.execute(f"""SELECT resolved_entity_id, rep_name, n_parcels, tier, link_type
      FROM {E} WHERE resolved_entity_id LIKE 'UEI:%' OR resolved_entity_id LIKE 'EIN:%' OR resolved_entity_id LIKE 'CIK:%'
      ORDER BY n_parcels DESC LIMIT 15""").fetchall()

    print(f"\n=== OWNERSHIP BRIDGE — metrics over the full lake+store ===", flush=True)
    print(f"owner-entities carrying an owns edge : {tot_entities:,}", flush=True)
    print(f"parcels that gained an owner-entity  : {tot_parcels:,}", flush=True)
    print(f"total owns edges                     : {tot_edges:,}", flush=True)
    print(f"  of which carry a STORE dossier id (UEI/EIN/CIK/FDIC/NPI): {dossier_entities:,}", flush=True)
    print(f"by tier: {by_tier}", flush=True)
    print(f"by link_type: {by_link}", flush=True)
    print(f"multi-LLC clusters collapsed: {collapsed[0]:,} clusters | {collapsed[1]:,} owner-names -> {collapsed[2]:,} parcels", flush=True)
    print(f"\nBIGGEST PORTFOLIOS:", flush=True)
    for r in biggest:
        print(f"  {r[2]:>7,} parcels | {r[3]:>4} names | {r[4]:6} | {r[5]:22} | {r[6]} | {r[0][:40]:40} | {r[1][:40]}", flush=True)
    print(f"\nBIGGEST PORTFOLIOS THAT ALSO CARRY A STORE DOSSIER (owns + dossier on one id):", flush=True)
    for r in biggest_dossier:
        print(f"  {r[2]:>7,} parcels | {r[3]:6} | {r[4]:18} | {r[0][:40]:40} | {r[1][:40]}", flush=True)

    metrics = {"owner_entities": tot_entities, "parcels_with_owner": tot_parcels, "owns_edges": tot_edges,
               "entity_owner_parcel_rows": n_owner_rows, "distinct_entity_owned_parcels": n_parcels_all,
               "states": n_states, "store_match_keys": nmatchkeys, "coherent_clusters": ncl,
               "dossier_entities_with_owns": dossier_entities, "by_tier": by_tier, "by_link_type": by_link,
               "clusters_collapsed": collapsed[0], "owner_names_collapsed": collapsed[1],
               "biggest_portfolios": [{"id": r[0], "rep_name": r[1], "n_parcels": r[2], "n_owner_names": r[3],
                                       "tier": r[4], "link_type": r[5], "states": r[6]} for r in biggest],
               "biggest_with_dossier": [{"id": r[0], "rep_name": r[1], "n_parcels": r[2]} for r in biggest_dossier]}
    with open(f"{OUT}/ownership_metrics.json", "w") as f:
        json.dump(metrics, f, default=str)
    fed.commit()
    print("\nMETRICS_JSON " + json.dumps(metrics, default=str), flush=True)
    return metrics


@app.function(image=img, volumes={"/lake": vol, "/fed": fed}, timeout=1800, cpu=8.0, memory=32768)
def spotcheck():
    """False-merge audit: for the biggest portfolios, list the distinct owner names
    folded into each canonical entity so a human can eyeball coherence."""
    import duckdb
    con = duckdb.connect(); con.execute("SET threads=8"); con.execute(MACROS)
    OUT = "/fed/pq_spine"
    top = con.execute(f"""SELECT resolved_entity_id, rep_name, n_parcels, n_owner_names, tier, link_type
      FROM read_parquet('{OUT}/owner_entity.parquet') ORDER BY n_parcels DESC LIMIT 15""").fetchall()
    out = []
    for eid, rep, npar, nnm, tier, lt in top:
        names = con.execute(f"""SELECT DISTINCT owner_name FROM read_parquet('{OUT}/owns_edges.parquet')
          WHERE resolved_entity_id=? ORDER BY 1 LIMIT 25""", [eid]).fetchall()
        out.append({"id": eid, "rep_name": rep, "n_parcels": npar, "n_owner_names": nnm, "tier": tier,
                    "link_type": lt, "owner_names": [n[0] for n in names]})
        print(f"\n{eid}  ({npar:,} parcels, {nnm} names, {tier}, {lt})", flush=True)
        for n in names: print(f"    - {n[0]}", flush=True)
    import json
    return out


@app.function(image=img, volumes={"/lake": vol, "/fed": fed}, timeout=1800, cpu=8.0, memory=32768)
def measure_recorder():
    """Part 3 measurement: recorder record counts, attach split (parcel-key vs
    geometry/address), distinct parcels touched, and a re-verified example of an
    owner-entity that gained a lien (UCC) dossier this pass."""
    import duckdb, glob, json
    con = duckdb.connect(); con.execute("SET threads=8"); con.execute(MACROS)
    out = {"sources": []}
    for nm in ["soc_cook_sales", "soc_ct_sales", "soc_nyc_sales", "soc_co_ucc", "soc_ct_ucc"]:
        p = f"/fed/{nm}.parquet"
        r = con.execute(f"""SELECT count(*), any_value(dataset_type),
            sum((nullif(CAST(parcel AS VARCHAR),'') IS NOT NULL)::INT) parcelkey,
            sum((nullif(CAST(parcel AS VARCHAR),'') IS NULL AND lat IS NOT NULL)::INT) geo,
            sum((nullif(CAST(entity_key AS VARCHAR),'') IS NOT NULL)::INT) ent,
            sum((event_date IS NOT NULL)::INT) dated
            FROM read_parquet('{p}')""").fetchone()
        out["sources"].append({"file": nm, "records": r[0], "type": r[1], "parcel_key": r[2],
                               "geo_ready": r[3], "business_entity": r[4], "dated": r[5]})
    # Cook parcels that actually match the lake (real parcel-key attach)
    cook_hit = con.execute("""SELECT count(DISTINCT s.parcel)
      FROM read_parquet('/fed/soc_cook_sales.parquet') s
      SEMI JOIN read_parquet('/lake/parcels/IL/*.parquet') l ON l.parcel=s.parcel
      WHERE s.parcel IS NOT NULL""").fetchone()[0]
    out["cook_sales_parcels_matching_lake"] = cook_hit
    # RE-VERIFIED EXAMPLE: an owner-entity (owns parcels) whose canonical id also carries a
    # UCC lien this pass. Build UCC canonical ids (NA name+address) and intersect with owns.
    con.execute("""CREATE OR REPLACE TABLE ucc AS
      SELECT DISTINCT 'NA:'||md5(entity_key||'|'||address_base) cid, entity_name
      FROM (SELECT entity_key, address_base, entity_name FROM read_parquet('/fed/soc_co_ucc.parquet')
            UNION ALL BY NAME SELECT entity_key, address_base, entity_name FROM read_parquet('/fed/soc_ct_ucc.parquet'))
      WHERE entity_key<>'' AND entity_key IS NOT NULL AND address_base<>'' AND address_base IS NOT NULL""")
    ex = con.execute("""SELECT e.resolved_entity_id, e.rep_name, e.n_parcels, e.n_states
      FROM read_parquet('/fed/pq_spine/owner_entity.parquet') e
      SEMI JOIN ucc u ON u.cid=e.resolved_entity_id
      WHERE e.n_parcels>=5 ORDER BY e.n_parcels DESC LIMIT 10""").fetchall()
    out["owner_with_lien_examples"] = [{"id": r[0], "rep_name": r[1], "n_parcels": r[2], "n_states": r[3]} for r in ex]
    print(json.dumps(out, indent=1, default=str), flush=True)
    return out

@app.function(image=img, volumes={"/fed": fed}, timeout=900, cpu=4.0, memory=16384)
def demo(entity_id: str = ""):
    """One business showing BOTH the parcels it OWNS and its full store dossier on a
    single canonical id. If entity_id is blank, pick the biggest portfolio that also
    carries a strong store dossier id."""
    import duckdb, json
    con = duckdb.connect(); con.execute("SET threads=4")
    OUT = "/fed/pq_spine"
    if not entity_id:
        entity_id = con.execute(f"""SELECT resolved_entity_id FROM read_parquet('{OUT}/owner_entity.parquet')
          WHERE resolved_entity_id LIKE 'UEI:%' OR resolved_entity_id LIKE 'EIN:%' OR resolved_entity_id LIKE 'CIK:%'
          ORDER BY n_parcels DESC LIMIT 1""").fetchone()[0]
    owns = con.execute(f"""SELECT parcel_id, parcel_state, parcel_county, owner_name, tier, link_type
      FROM read_parquet('{OUT}/owns_edges.parquet') WHERE resolved_entity_id=? ORDER BY parcel_state LIMIT 25""",
      [entity_id]).fetchall()
    n_owned = con.execute(f"SELECT count(*) FROM read_parquet('{OUT}/owns_edges.parquet') WHERE resolved_entity_id=?", [entity_id]).fetchone()[0]
    # dossier: store records that resolve to this canonical id (recompute id inline)
    dossier = []
    if entity_id.startswith(("UEI:", "EIN:", "CIK:", "NPI:")):
        pref, val = entity_id.split(":", 1)
        jk = {"UEI": "uei", "EIN": "ein", "CIK": "cik", "NPI": "npi"}[pref]
        dossier = con.execute(f"""SELECT dataset_type, source_dataset, entity_name, address, CAST(event_date AS VARCHAR)
          FROM read_parquet('/fed/records.parquet')
          WHERE json_extract_string(attributes,'$.{jk}')=? ORDER BY dataset_type LIMIT 25""", [val]).fetchall()
    result = {"entity_id": entity_id, "n_parcels_owned": n_owned,
              "owned_parcels_sample": [{"parcel_id": r[0], "state": r[1], "county": r[2], "owner_name": r[3],
                                        "tier": r[4], "link_type": r[5]} for r in owns],
              "dossier_datasets": sorted({r[0] for r in dossier}),
              "dossier_sample": [{"dataset_type": r[0], "source": r[1], "name": r[2], "address": r[3], "date": r[4]} for r in dossier]}
    print(json.dumps(result, indent=1, default=str), flush=True)
    return result


@app.local_entrypoint()
def main(mode: str = "resolve", entity_id: str = ""):
    import json
    if mode == "resolve":
        print(json.dumps(resolve.remote(), indent=1, default=str))
    elif mode == "spotcheck":
        print(json.dumps(spotcheck.remote(), indent=1, default=str))
    elif mode == "demo":
        print(json.dumps(demo.remote(entity_id=entity_id), indent=1, default=str))
