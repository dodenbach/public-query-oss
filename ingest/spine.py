#!/usr/bin/env python3
"""
Parcel lake -> UNIVERSAL SPINE. Derives a normalized parcel index from the
READ-ONLY 34-state lake (~64.6M parcels), then attaches a parcel_id to every
store record (place AND entity) whose physical address resolves onto the spine.
parcel_id becomes the one join key across every dataset.

Method = the feasibility-spike address join (identical base()-address
normalization on both sides), keyed within STATE to keep '123 MAIN ST' in
different states from colliding. PRECISION: a record resolves to a single
parcel only when exactly ONE parcel carries that (state, base-address); when
several do (corner/condo/multi-city), we keep the candidate SET with cardinality
and never collapse to a false single link (mirrors the spike's rule).

Writes (data/, gitignored, isolated from production):
  parcel_index.parquet  state,county,parcel,addr_base,situs_addr,situs_city,situs_zip,owner  (derived; lake untouched)
  parcel_map.parquet    record_id -> parcel_id + geo + match metadata (PLACE-ONLY; no owner baked in)

Lake is READ-ONLY and never mutated. Owner (public assessor roll) is fetched
live only in the location-lookup answer, never persisted into the store.
"""
import os, duckdb
HERE=os.path.dirname(os.path.abspath(__file__)); ROOT=os.path.dirname(HERE)
STORE=f"{ROOT}/data/records.parquet"; DATA=f"{ROOT}/data"
LAKE=os.environ.get("PQ_LAKE_GLOB", "data/lake/parcels/*/*.parquet")
IDX=f"{DATA}/parcel_index.parquet"; PMAP=f"{DATA}/parcel_map.parquet"

# base()-address normalization, shared with server/store.py (feasibility method)
MACROS = r"""
CREATE OR REPLACE MACRO collapse(x) AS regexp_replace(upper(trim(x)),'\s+',' ','g');
CREATE OR REPLACE MACRO stdsuf(x) AS
  regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(x,
  '\bAVENUE\b','AVE'),'\bSTREET\b','ST'),'\bBOULEVARD\b','BLVD'),'\bDRIVE\b','DR'),'\bROAD\b','RD'),
  '\bPLACE\b','PL'),'\bCOURT\b','CT'),'\bPARKWAY\b','PKWY'),'\bTERRACE\b','TER');
CREATE OR REPLACE MACRO base(x) AS coalesce(nullif(regexp_extract(stdsuf(collapse(x)),
  '^(.*\s(?:ST|AVE|AV|BLVD|DR|RD|PL|CT|LN|PKWY|TER|WAY|HWY|SQ|PLZ|CIR|XING|ROW|PATH|PT|TRL|WALK))(?:\s|$)',1),''),
  stdsuf(collapse(x)));
"""

STATES = ('AL','AK','AZ','AR','CA','CO','CT','DE','FL','GA','HI','ID','IL','IN','IA','KS','KY','LA','ME','MD',
 'MA','MI','MN','MS','MO','MT','NE','NV','NH','NJ','NM','NY','NC','ND','OH','OK','OR','PA','RI','SC','SD','TN',
 'TX','UT','VT','VA','WA','WV','WI','WY','DC')
NAME2AB = {'ALABAMA':'AL','ALASKA':'AK','ARIZONA':'AZ','ARKANSAS':'AR','CALIFORNIA':'CA','COLORADO':'CO',
 'CONNECTICUT':'CT','DELAWARE':'DE','FLORIDA':'FL','GEORGIA':'GA','HAWAII':'HI','IDAHO':'ID','ILLINOIS':'IL',
 'INDIANA':'IN','IOWA':'IA','KANSAS':'KS','KENTUCKY':'KY','LOUISIANA':'LA','MAINE':'ME','MARYLAND':'MD',
 'MASSACHUSETTS':'MA','MICHIGAN':'MI','MINNESOTA':'MN','MISSISSIPPI':'MS','MISSOURI':'MO','MONTANA':'MT',
 'NEBRASKA':'NE','NEVADA':'NV','NEW HAMPSHIRE':'NH','NEW JERSEY':'NJ','NEW MEXICO':'NM','NEW YORK':'NY',
 'NORTH CAROLINA':'NC','NORTH DAKOTA':'ND','OHIO':'OH','OKLAHOMA':'OK','OREGON':'OR','PENNSYLVANIA':'PA',
 'RHODE ISLAND':'RI','SOUTH CAROLINA':'SC','SOUTH DAKOTA':'SD','TENNESSEE':'TN','TEXAS':'TX','UTAH':'UT',
 'VERMONT':'VT','VIRGINIA':'VA','WASHINGTON':'WA','WEST VIRGINIA':'WV','WISCONSIN':'WI','WYOMING':'WY'}

_ST = "(" + ",".join(f"'{s}'" for s in STATES) + ")"
_NAMECASE = " ".join(f"WHEN upper(jurisdiction) LIKE '%{n}%' THEN '{a}'" for n,a in NAME2AB.items())

# record_state derivation cascade (see module docstring)
REC_STATE = f"""
CASE
  WHEN upper(coalesce(json_extract_string(attributes,'$.state'),'')) IN {_ST}
       THEN upper(json_extract_string(attributes,'$.state'))
  WHEN regexp_extract(upper(trim(address)),' ([A-Z]{{2}}) [0-9]{{5}}(-[0-9]{{4}})?$',1) IN {_ST}
       THEN regexp_extract(upper(trim(address)),' ([A-Z]{{2}}) [0-9]{{5}}(-[0-9]{{4}})?$',1)
  WHEN regexp_extract(upper(trim(address)),' ([A-Z]{{2}})$',1) IN {_ST}
       THEN regexp_extract(upper(trim(address)),' ([A-Z]{{2}})$',1)
  WHEN regexp_extract(upper(trim(jurisdiction)),'[, (]([A-Z]{{2}})\\)?$',1) IN {_ST}
       THEN regexp_extract(upper(trim(jurisdiction)),'[, (]([A-Z]{{2}})\\)?$',1)
  {_NAMECASE}
END"""

def _con():
    con=duckdb.connect()
    con.execute("SET threads=4")
    con.execute("SET preserve_insertion_order=false")
    con.execute(f"SET temp_directory='{DATA}/_tmp'")
    con.execute("SET max_temp_directory_size='7GiB'")  # disk-safe: error cleanly, never fill the disk
    con.execute(MACROS); return con

def build_index():
    """Index EVERY situs-bearing parcel across the 34-state lake. parcel_id = the
    real assessor APN where the serving extract carries one (8 states), else a
    transparently-labeled synthesized location key SYN:<st>:<hash(addr|city)> so the
    address bridge reaches all 34 states. parcel_id_kind records which it is; a
    synthesized key is a location anchor, NEVER presented as an assessor APN."""
    con=_con()
    print("building parcel index from read-only lake (34 states) ...")
    con.execute(f"""COPY (
      SELECT state, county,
        CASE WHEN parcel IS NOT NULL AND parcel<>'' THEN parcel
             ELSE 'SYN:'||state||':'||md5(base(situs_addr)||'|'||coalesce(situs_city,'')) END parcel_id,
        CASE WHEN parcel IS NOT NULL AND parcel<>'' THEN 'apn' ELSE 'synthesized' END parcel_id_kind,
        base(situs_addr) addr_base,
        situs_addr, situs_city, CAST(situs_zip AS VARCHAR) situs_zip, owner
      FROM read_parquet('{LAKE}', union_by_name=true)
      WHERE situs_addr IS NOT NULL AND situs_addr<>''
    ) TO '{IDX}' (FORMAT PARQUET)""")
    r=con.execute(f"""SELECT count(*), count(DISTINCT state),
        sum(CASE WHEN parcel_id_kind='apn' THEN 1 ELSE 0 END)
        FROM read_parquet('{IDX}')""").fetchone()
    print(f"  parcel_index: {r[0]:,} rows | {r[1]} states | real-APN {r[2]:,} / synthesized {r[0]-r[2]:,} -> {IDX}")

def attach():
    """Attach parcel_id to every record, two tiers (precision-first):
    TIER A parcel-key — a record carrying an exact assessor key (its `parcel`
      column, or attrs.pin / attrs.bbl, e.g. Cook sales PIN, NYC sales BBL)
      matches the index parcel_id directly within its state. Exact key = HIGH.
    TIER B address — (state, base-address): unique -> single parcel_id (matched);
      multi -> candidate set kept, not collapsed.
    Leanness: reduce the 30.6M-parcel index to only the keys that appear in the
    store BEFORE aggregating, so we never group the whole index."""
    con=_con()
    con.execute(f"""CREATE OR REPLACE TABLE recs AS
      SELECT record_id, dataset, key_type, address, address_base,
             {REC_STATE} rec_state,
             regexp_replace(coalesce(nullif(parcel,''),
               json_extract_string(attributes,'$.pin'),
               json_extract_string(attributes,'$.bbl')), '\\.[0-9]*$','') pkey
      FROM read_parquet('{STORE}')""")
    # TIER A: exact parcel key, keyed within state
    con.execute("""CREATE OR REPLACE TABLE pkeys AS
      SELECT DISTINCT rec_state state, pkey FROM recs
      WHERE pkey IS NOT NULL AND pkey<>'' AND rec_state IS NOT NULL""")
    con.execute(f"""CREATE OR REPLACE TABLE keymatch AS
      SELECT p.state, p.parcel_id, any_value(p.parcel_id_kind) kind, any_value(p.county) county
      FROM read_parquet('{IDX}') p SEMI JOIN pkeys k ON k.state=p.state AND k.pkey=p.parcel_id
      GROUP BY 1,2""")
    con.execute("""CREATE OR REPLACE TABLE reckeys AS
      SELECT DISTINCT rec_state state, address_base addr_base
      FROM recs
      WHERE address_base IS NOT NULL AND address_base<>'' AND rec_state IS NOT NULL""")
    # only parcels sitting at an address that some store record carries
    con.execute(f"""CREATE OR REPLACE TABLE relevant AS
      SELECT p.state, p.addr_base, p.parcel_id, p.parcel_id_kind, p.county
      FROM read_parquet('{IDX}') p
      SEMI JOIN reckeys k ON k.state=p.state AND k.addr_base=p.addr_base
      WHERE p.addr_base IS NOT NULL AND p.addr_base<>''""")
    con.execute("""CREATE OR REPLACE TABLE keyidx AS
      SELECT state, addr_base,
             count(DISTINCT parcel_id) n_parcels,
             any_value(parcel_id) parcel_any,
             any_value(parcel_id_kind) kind_any,
             any_value(county) county_any,
             list(DISTINCT parcel_id)[1:8] parcel_candidates
      FROM relevant GROUP BY 1,2""")
    con.execute(f"""COPY (
      SELECT r.record_id, r.dataset, r.key_type, r.rec_state,
             CASE WHEN km.parcel_id IS NOT NULL THEN km.parcel_id
                  WHEN k.n_parcels=1 THEN k.parcel_any END parcel_id,
             CASE WHEN km.parcel_id IS NOT NULL THEN km.kind
                  WHEN k.n_parcels=1 THEN k.kind_any END parcel_id_kind,
             CASE WHEN km.parcel_id IS NOT NULL THEN km.county
                  WHEN k.n_parcels=1 THEN k.county_any END parcel_county,
             r.rec_state parcel_state,
             CASE WHEN km.parcel_id IS NOT NULL THEN 'parcel_key'
                  WHEN k.state IS NULL THEN 'unmatched'
                  WHEN k.n_parcels=1 THEN 'address_unique'
                  ELSE 'address_ambiguous' END match_method,
             CASE WHEN km.parcel_id IS NOT NULL THEN 1 ELSE coalesce(k.n_parcels,0) END match_cardinality,
             CASE WHEN km.parcel_id IS NOT NULL THEN 0.95
                  WHEN k.n_parcels=1 THEN 0.85
                  WHEN k.n_parcels>1 THEN 0.5 ELSE NULL END match_confidence,
             CASE WHEN km.parcel_id IS NOT NULL THEN NULL ELSE k.parcel_candidates END parcel_candidates
      FROM recs r
      LEFT JOIN keymatch km
        ON km.state=r.rec_state AND km.parcel_id=r.pkey
       AND r.pkey IS NOT NULL AND r.pkey<>'' AND r.rec_state IS NOT NULL
      LEFT JOIN keyidx k
        ON k.state=r.rec_state AND k.addr_base=r.address_base
       AND r.address_base IS NOT NULL AND r.address_base<>'' AND r.rec_state IS NOT NULL
    ) TO '{PMAP}' (FORMAT PARQUET)""")
    n=con.execute(f"SELECT count(*) FROM read_parquet('{PMAP}')").fetchone()[0]
    print(f"  parcel_map: {n:,} rows -> {PMAP}")

def report():
    """Efficient: aggregate store and parcel_map to one row per dataset, then join
    on dataset (no record-level cartesian)."""
    con=_con()
    con.execute(f"""CREATE OR REPLACE TABLE sa AS
      SELECT dataset, count(*) tot,
             sum(CASE WHEN address IS NOT NULL AND address<>'' THEN 1 ELSE 0 END) addressed
      FROM read_parquet('{STORE}') GROUP BY 1""")
    con.execute(f"""CREATE OR REPLACE TABLE ma AS
      SELECT dataset,
             sum(CASE WHEN parcel_state IS NOT NULL THEN 1 ELSE 0 END) st,
             sum(CASE WHEN match_method='parcel_key' THEN 1 ELSE 0 END) pk,
             sum(CASE WHEN match_method='address_unique' THEN 1 ELSE 0 END) uniq,
             sum(CASE WHEN match_method='address_ambiguous' THEN 1 ELSE 0 END) amb,
             sum(CASE WHEN parcel_id_kind='apn' THEN 1 ELSE 0 END) apn,
             sum(CASE WHEN parcel_id_kind='synthesized' THEN 1 ELSE 0 END) syn
      FROM read_parquet('{PMAP}') GROUP BY 1""")
    tot,addr,st,pk,uniq,amb,apn,syn=con.execute("""
      SELECT sum(s.tot), sum(s.addressed), sum(m.st), sum(m.pk), sum(m.uniq), sum(m.amb), sum(m.apn), sum(m.syn)
      FROM sa s JOIN ma m USING (dataset)""").fetchone()
    print(f"\nSTORE {tot:,} records | with address {addr:,} | state-derived {st:,}")
    print(f"  PARCEL-KEY (exact PIN/BBL)  : {pk:,}")
    print(f"  resolved to a UNIQUE parcel : {uniq:,}  ({100*uniq/addr:.1f}% of addressed)")
    print(f"  ambiguous (candidate set)   : {amb:,}  ({100*amb/addr:.1f}% of addressed)")
    print(f"  attached (key+unique+ambig) : {pk+uniq+amb:,}")
    print(f"  of attached: real-APN parcel {apn:,} | synthesized location key {syn:,}")
    print("\nJOIN RATE per source (records with an address OR an exact parcel key):")
    rows=con.execute("""
      SELECT s.dataset, s.addressed, s.tot, m.pk, m.uniq, m.amb
      FROM sa s JOIN ma m USING (dataset)
      WHERE s.addressed>=100 OR m.pk>0 ORDER BY greatest(s.addressed, m.pk) DESC LIMIT 30""").fetchall()
    print(f"  {'dataset':38s} {'addressed':>10s} {'pkey':>9s} {'unique':>9s} {'ambig':>7s} {'join%':>7s}")
    for ds,a,t,pk_,u,am in rows:
        denom=max(a if a>=100 else t, 1)
        print(f"  {ds:38s} {a:>10,} {pk_:>9,} {u:>9,} {am:>7,} {100*(pk_+u+am)/denom:>6.1f}%")

if __name__=="__main__":
    import sys
    cmd=sys.argv[1] if len(sys.argv)>1 else "all"
    if cmd in ("index","all"): build_index()
    if cmd in ("attach","all"): attach()
    if cmd in ("report","all"): report()
