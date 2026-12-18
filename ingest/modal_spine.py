"""
Rebuild the PLACE SPINE from the FULL YOUR-R2-BUCKET volume (40 states, real APN for 22),
ON MODAL, and re-run the place-join for every addressed record in the store. The
local serving extract spine.py uses has real APNs for only 8 states; the volume lake
has 22. Read-only on the lake; writes parcel_index_v2 + parcel_map_v2 to the volume.

Tiers (precision-first): (A) parcel-key — a record carrying an APN matches the index
APN directly; (B) address-string — (state, base-address) -> unique parcel attaches,
ambiguous kept as a candidate SET (never false-attach). No geometry exists in this
lake, so the geocode->point-in-polygon tier (the spike's ~97% recovery, which used a
SEPARATE parcel-centroid source) is NOT available here — reported honestly.

Compliance: parcels + owner = public property records. Owner is property-record
metadata, never a person index. No person-level resolution.

Run: modal run ingest/modal_spine.py::run
"""
import modal
app = modal.App("pq-spine")
img = modal.Image.debian_slim().pip_install("duckdb==1.1.3")
vol = modal.Volume.from_name("YOUR-R2-BUCKET")
fed = modal.Volume.from_name("pq-federal-bulk")   # holds records.parquet

MACROS = r"""
CREATE OR REPLACE MACRO collapse(x) AS regexp_replace(upper(trim(x)),'\s+',' ','g');
CREATE OR REPLACE MACRO stdsuf(x) AS regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(x,'\bAVENUE\b','AVE'),'\bSTREET\b','ST'),'\bBOULEVARD\b','BLVD'),'\bDRIVE\b','DR'),'\bROAD\b','RD'),'\bPLACE\b','PL'),'\bCOURT\b','CT'),'\bPARKWAY\b','PKWY'),'\bTERRACE\b','TER');
CREATE OR REPLACE MACRO base(x) AS coalesce(nullif(regexp_extract(stdsuf(collapse(x)),'^(.*\s(?:ST|AVE|AV|BLVD|DR|RD|PL|CT|LN|PKWY|TER|WAY|HWY|SQ|PLZ|CIR|XING|ROW|PATH|PT|TRL|WALK))(?:\s|$)',1),''),stdsuf(collapse(x)));
"""
STATES = ('AL','AK','AZ','AR','CA','CO','CT','DE','FL','GA','HI','ID','IL','IN','IA','KS','KY','LA','ME','MD',
 'MA','MI','MN','MS','MO','MT','NE','NV','NH','NJ','NM','NY','NC','ND','OH','OK','OR','PA','RI','SC','SD','TN',
 'TX','UT','VT','VA','WA','WV','WI','WY','DC')
NAME2AB = {'ALABAMA':'AL','ARIZONA':'AZ','ARKANSAS':'AR','CALIFORNIA':'CA','COLORADO':'CO','CONNECTICUT':'CT',
 'DELAWARE':'DE','FLORIDA':'FL','GEORGIA':'GA','IDAHO':'ID','ILLINOIS':'IL','INDIANA':'IN','IOWA':'IA','KANSAS':'KS',
 'KENTUCKY':'KY','LOUISIANA':'LA','MAINE':'ME','MARYLAND':'MD','MASSACHUSETTS':'MA','MICHIGAN':'MI','MINNESOTA':'MN',
 'MISSISSIPPI':'MS','MISSOURI':'MO','MONTANA':'MT','NEBRASKA':'NE','NEVADA':'NV','NEW JERSEY':'NJ','NEW MEXICO':'NM',
 'NEW YORK':'NY','NORTH CAROLINA':'NC','NORTH DAKOTA':'ND','OHIO':'OH','OKLAHOMA':'OK','OREGON':'OR','PENNSYLVANIA':'PA',
 'RHODE ISLAND':'RI','SOUTH CAROLINA':'SC','SOUTH DAKOTA':'SD','TENNESSEE':'TN','TEXAS':'TX','UTAH':'UT','VERMONT':'VT',
 'VIRGINIA':'VA','WASHINGTON':'WA','WEST VIRGINIA':'WV','WISCONSIN':'WI','WYOMING':'WY'}
_ST = "(" + ",".join(f"'{s}'" for s in STATES) + ")"
_NAMECASE = " ".join(f"WHEN upper(jurisdiction) LIKE '%{n}%' THEN '{a}'" for n, a in NAME2AB.items())
REC_STATE = f"""
CASE
  WHEN upper(coalesce(json_extract_string(attributes,'$.state'),'')) IN {_ST} THEN upper(json_extract_string(attributes,'$.state'))
  WHEN regexp_extract(upper(trim(address)),' ([A-Z]{{2}}) [0-9]{{5}}(-[0-9]{{4}})?$',1) IN {_ST} THEN regexp_extract(upper(trim(address)),' ([A-Z]{{2}}) [0-9]{{5}}(-[0-9]{{4}})?$',1)
  WHEN regexp_extract(upper(trim(address)),' ([A-Z]{{2}})$',1) IN {_ST} THEN regexp_extract(upper(trim(address)),' ([A-Z]{{2}})$',1)
  WHEN regexp_extract(upper(trim(jurisdiction)),'[, (]([A-Z]{{2}})\\)?$',1) IN {_ST} THEN regexp_extract(upper(trim(jurisdiction)),'[, (]([A-Z]{{2}})\\)?$',1)
  {_NAMECASE}
END"""

@app.function(image=img, volumes={"/lake": vol, "/fed": fed}, timeout=7200, cpu=16.0, memory=65536)
def run():
    import duckdb, os
    con = duckdb.connect(); con.execute("SET threads=16"); con.execute("SET preserve_insertion_order=false")
    os.makedirs("/fed/pq_spine", exist_ok=True)
    con.execute("PRAGMA temp_directory='/fed/pq_spine/tmp'"); con.execute("SET max_temp_directory_size='200GiB'")
    con.execute(MACROS)
    IDX = "/fed/pq_spine/parcel_index_v2.parquet"
    # 1) BUILD INDEX from the full volume lake (real APN, else synthesized location key). Skip if present.
    if not os.path.exists(IDX):
        con.execute(f"""COPY (
          SELECT state, county,
            CASE WHEN parcel IS NOT NULL AND parcel<>'' THEN parcel
                 ELSE 'SYN:'||state||':'||md5(base(situs_addr)||'|'||coalesce(situs_city,'')) END parcel_id,
            CASE WHEN parcel IS NOT NULL AND parcel<>'' THEN 'apn' ELSE 'synthesized' END parcel_id_kind,
            base(situs_addr) addr_base, situs_addr, situs_city, owner
          FROM read_parquet('/lake/parcels/*/*.parquet', union_by_name=true)
          WHERE situs_addr IS NOT NULL AND situs_addr<>''
        ) TO '{IDX}' (FORMAT PARQUET)""")
        fed.commit()   # persist the index immediately so a later failure can't corrupt it
    ir = con.execute(f"SELECT count(*), count(DISTINCT state), sum(CASE WHEN parcel_id_kind='apn' THEN 1 ELSE 0 END) FROM read_parquet('{IDX}')").fetchone()
    print(f"index: {ir[0]:,} parcels | {ir[1]} states | real-APN {ir[2]:,}", flush=True)
    # 2) ATTACH — records.parquet addressed records, rec_state, semi-join keyidx
    con.execute(f"""CREATE OR REPLACE TABLE recs AS
      SELECT record_id, dataset, key_type, address_base, {REC_STATE} rec_state
      FROM read_parquet('/fed/records.parquet')""")
    con.execute("""CREATE OR REPLACE TABLE reckeys AS SELECT DISTINCT rec_state st, address_base ab
      FROM recs WHERE address_base<>'' AND address_base IS NOT NULL AND rec_state IS NOT NULL""")
    con.execute(f"""CREATE OR REPLACE TABLE keyidx AS
      SELECT state, addr_base, count(DISTINCT parcel_id) n, any_value(parcel_id) pid,
             any_value(parcel_id_kind) kind, any_value(county) county, list(DISTINCT parcel_id)[1:8] cands
      FROM (SELECT p.state, p.addr_base, p.parcel_id, p.parcel_id_kind, p.county
            FROM read_parquet('{IDX}') p SEMI JOIN reckeys k ON k.st=p.state AND k.ab=p.addr_base
            WHERE p.addr_base<>'') GROUP BY 1,2""")
    con.execute(f"""COPY (
      SELECT r.record_id, r.dataset, r.key_type, r.rec_state parcel_state,
        CASE WHEN k.n=1 THEN k.pid END parcel_id, CASE WHEN k.n=1 THEN k.kind END parcel_id_kind,
        CASE WHEN k.state IS NULL THEN 'unmatched' WHEN k.n=1 THEN 'address_unique' ELSE 'address_ambiguous' END match_method,
        coalesce(k.n,0) n_parcels
      FROM recs r LEFT JOIN keyidx k ON k.state=r.rec_state AND k.addr_base=r.address_base
        AND r.address_base<>'' AND r.address_base IS NOT NULL AND r.rec_state IS NOT NULL
    ) TO '/fed/pq_spine/parcel_map_v2.parquet' (FORMAT PARQUET)""")
    PM = "/fed/pq_spine/parcel_map_v2.parquet"
    # 3) METRICS: overall, place-only, per-state, per-tier
    addr = con.execute("SELECT count(*) FROM read_parquet('/fed/records.parquet') WHERE address IS NOT NULL AND address<>''").fetchone()[0]
    ov = con.execute(f"""SELECT
        sum(CASE WHEN match_method IN ('address_unique','address_ambiguous') THEN 1 ELSE 0 END) attached,
        sum(CASE WHEN match_method='address_unique' THEN 1 ELSE 0 END) uniq,
        sum(CASE WHEN parcel_id_kind='apn' THEN 1 ELSE 0 END) apn FROM read_parquet('{PM}')""").fetchone()
    plc = con.execute(f"""SELECT count(*) tot,
        sum(CASE WHEN m.match_method IN ('address_unique','address_ambiguous') THEN 1 ELSE 0 END) att
        FROM read_parquet('/fed/records.parquet') r JOIN read_parquet('{PM}') m USING(record_id)
        WHERE r.key_type='place' AND r.address IS NOT NULL AND r.address<>''""").fetchone()
    per_state = con.execute(f"""SELECT parcel_state,
        count(*) n, sum(CASE WHEN match_method IN ('address_unique','address_ambiguous') THEN 1 ELSE 0 END) att,
        sum(CASE WHEN parcel_id_kind='apn' THEN 1 ELSE 0 END) apn
        FROM read_parquet('{PM}') WHERE parcel_state IS NOT NULL GROUP BY 1 ORDER BY n DESC LIMIT 45""").fetchall()
    print(f"ADDRESSED {addr:,} | attached {ov[0]:,} ({100*ov[0]/addr:.1f}%) | unique {ov[1]:,} | real-APN {ov[2]:,}", flush=True)
    print(f"PLACE records: {plc[0]:,} addressed, attached {plc[1]:,} ({100*plc[1]/plc[0]:.1f}%)  <- the property category", flush=True)
    import json as _json
    metrics = {"index_parcels": ir[0], "index_states": ir[1], "index_apn": ir[2],
               "addressed": addr, "attached": ov[0], "unique": ov[1], "apn_attached": ov[2],
               "place_total": plc[0], "place_attached": plc[1],
               "per_state": [{"st": s, "n": n, "att": a, "apn": ap} for s, n, a, ap in per_state]}
    with open("/fed/pq_spine/metrics.json", "w") as f:
        _json.dump(metrics, f, default=str)
    fed.commit(); vol.commit()
    print("METRICS_JSON " + _json.dumps(metrics, default=str), flush=True)
    return metrics

@app.function(image=img, volumes={"/lake": vol, "/fed": fed}, timeout=1800, cpu=8.0, memory=32768)
def walk(state: str = "NC"):
    """Walk-an-address demo: a real-APN parcel in a (formerly synthesized) state with
    owner (from the lake) + the store records that resolve there."""
    import duckdb
    con = duckdb.connect(); con.execute("SET threads=8")
    IDX = "/fed/pq_spine/parcel_index_v2.parquet"; PM = "/fed/pq_spine/parcel_map_v2.parquet"
    # a real-APN parcel in the state with the most distinct record types
    row = con.execute(f"""
      WITH j AS (SELECT p.parcel_id, r.dataset_type, r.entity_name, r.address
                 FROM read_parquet('{PM}') p JOIN read_parquet('/fed/records.parquet') r USING(record_id)
                 WHERE p.parcel_id_kind='apn' AND p.parcel_state='{state}' AND p.parcel_id IS NOT NULL)
      SELECT parcel_id, count(DISTINCT dataset_type) nt, list(DISTINCT dataset_type) type_list,
             list(DISTINCT entity_name)[1:6] name_list, any_value(address) addr
      FROM j GROUP BY 1 ORDER BY nt DESC LIMIT 1""").fetchone()
    if not row: return {"state": state, "found": False}
    pid = row[0]
    owner = con.execute(f"""SELECT any_value("owner"), any_value(situs_addr), any_value(situs_city)
      FROM read_parquet('{IDX}') WHERE parcel_id='{pid}' AND state='{state}'""").fetchone()
    return {"state": state, "parcel_id": pid, "n_types": row[1], "type_list": row[2],
            "sample_names": row[3], "record_address": row[4],
            "owner": owner[0], "situs": f"{owner[1]}, {owner[2]}"}

@app.local_entrypoint()
def main(walk_state: str = ""):
    import json
    if walk_state:
        print("WALK " + json.dumps(walk.remote(state=walk_state), default=str))
    else:
        print(json.dumps(run.remote(), indent=1, default=str))
