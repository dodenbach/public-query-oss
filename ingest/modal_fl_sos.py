"""
Florida SoS (Sunbiz) corporate data -> business_entity, ON MODAL. Official state bulk
via the state's PUBLISHED PUBLIC SFTP (documented free public records). Creds from env
by NAME (FL_SFTP_USER/FL_SFTP_PASS via Modal secret 'fl-sftp'), never hardcoded.

Fixed-width cordata (1440 chars): CorpNum 1/12, Name 13/192, Status 205/1, FilingType
206/15, Addr1 221/42, City 305/28, State 333/2, Zip 335/10. Officers (person names,
field 37+) are NEVER read. Keep Active ('A'); business/entity-level only.

Run: modal run ingest/modal_fl_sos.py::fl_sos            (walk + download + parse)
     modal run ingest/modal_fl_sos.py::fl_sos --list_only True   (discover the tree)
"""
import modal
app = modal.App("fl-sos")
img = modal.Image.debian_slim().pip_install("duckdb==1.1.3", "paramiko==3.4.0")
vol = modal.Volume.from_name("pq-federal-bulk", create_if_missing=True)
HOST = "sftp.floridados.gov"

@app.function(image=img, volumes={"/out": vol}, timeout=5400, cpu=4.0, memory=16384,
              secrets=[modal.Secret.from_name("fl-sftp")])
def fl_sos(list_only: bool = False):
    import os, paramiko, zipfile, glob, datetime, duckdb
    user = os.environ["FL_SFTP_USER"]; pw = os.environ["FL_SFTP_PASS"]
    t = paramiko.Transport((HOST, 22)); t.connect(username=user, password=pw)
    sftp = paramiko.SFTPClient.from_transport(t)
    found = []
    def walk(path, depth=0):
        if depth > 4: return
        try: items = sftp.listdir_attr(path)
        except Exception: return
        for it in items:
            full = (path.rstrip("/") + "/" + it.filename)
            import stat as _s
            if _s.S_ISDIR(it.st_mode):
                walk(full, depth + 1)
            else:
                found.append((full, it.st_size))
    for root in ["/", "/Public", "/doc", "/Public/doc"]:
        walk(root)
    found = sorted(set(found), key=lambda x: -x[1])
    print("SFTP tree (top files by size):", flush=True)
    for f, sz in found[:25]:
        print(f"  {sz:>14,}  {f}", flush=True)
    if list_only:
        return {"files": found[:40]}
    # the ENTITY MASTER only: the quarterly cordata.zip (NOT the huge event logs)
    cands = [f for f, sz in found if os.path.basename(f).lower() == "cordata.zip"]
    if not cands:
        cands = [f for f, sz in found if "quarterly/cor" in f.lower() and f.lower().endswith(".zip")]
    print("candidate corporate master:", cands[:5], flush=True)
    os.makedirs("/out/_fltmp", exist_ok=True); local = []
    for c in cands[:2]:
        lp = "/out/_fltmp/" + os.path.basename(c)
        try:
            # prefetch=False + explicit read loop avoids the server's "insufficient resources" on big gets
            rf = sftp.open(c, "rb"); rf.prefetch = lambda *a, **k: None
            with open(lp, "wb") as out:
                while True:
                    chunk = rf.read(1 << 20)
                    if not chunk: break
                    out.write(chunk)
            rf.close()
            local.append(lp); print("  downloaded", lp, os.path.getsize(lp) // (1 << 20), "MB", flush=True)
        except Exception as e:
            print("  get fail", c, str(e)[:80], flush=True)
    sftp.close(); t.close()
    # unzip any zips
    txts = []
    for lp in local:
        if lp.lower().endswith(".zip"):
            try:
                with zipfile.ZipFile(lp) as z: z.extractall("/out/_fltmp/ex")
                txts += glob.glob("/out/_fltmp/ex/*")
            except Exception as e: print("unzip fail", lp, str(e)[:60], flush=True)
        else:
            txts.append(lp)
    txts = [x for x in txts if os.path.getsize(x) > 100000]
    print("parsing files:", [os.path.basename(x) for x in txts], flush=True)
    if not txts:
        return {"error": "no corporate data files found/downloaded", "tree": found[:40]}
    NOW = datetime.datetime.utcnow().isoformat() + "Z"
    con = duckdb.connect(); con.execute("PRAGMA threads=4")
    con.execute("PRAGMA temp_directory='/out/_fltmp/dtmp'")
    con.execute(r"""
    CREATE OR REPLACE MACRO collapse(x) AS regexp_replace(upper(trim(x)),'\s+',' ','g');
    CREATE OR REPLACE MACRO stdsuf(x) AS regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(x,'\bAVENUE\b','AVE'),'\bSTREET\b','ST'),'\bBOULEVARD\b','BLVD'),'\bDRIVE\b','DR'),'\bROAD\b','RD'),'\bPLACE\b','PL'),'\bCOURT\b','CT'),'\bPARKWAY\b','PKWY'),'\bTERRACE\b','TER');
    CREATE OR REPLACE MACRO base(x) AS coalesce(nullif(regexp_extract(stdsuf(collapse(x)),'^(.*\s(?:ST|AVE|AV|BLVD|DR|RD|PL|CT|LN|PKWY|TER|WAY|HWY|SQ|PLZ|CIR|XING|ROW|PATH|PT|TRL|WALK))(?:\s|$)',1),''),stdsuf(collapse(x)));
    CREATE OR REPLACE MACRO entkey(x) AS regexp_replace(regexp_replace(collapse(x),'[.,]',''),'\b(LLC|L L C|INC|INCORPORATED|CORP|CORPORATION|CO|LP|LLP|LTD|COMPANY)\b$','');
    """)
    con.execute(f"""CREATE OR REPLACE TABLE lines AS
      SELECT line FROM read_csv({txts!r}, delim=chr(31), header=false, quote='', columns={{'line':'VARCHAR'}}, ignore_errors=true)
      WHERE length(line)>=344""")
    con.execute(f"""CREATE OR REPLACE TABLE t AS
    WITH s AS (SELECT
      trim(substr(line,1,12)) corpnum, trim(substr(line,13,192)) nm, trim(substr(line,205,1)) status,
      trim(substr(line,206,15)) ftype, trim(substr(line,221,42)) a1, trim(substr(line,305,28)) city,
      trim(substr(line,333,2)) state, trim(substr(line,335,10)) zip
      FROM lines WHERE trim(substr(line,205,1))='A' AND trim(substr(line,13,192))<>'')
    SELECT 'state_sos:FL:'||corpnum record_id, 'state_sos:FL' dataset, 'business_entity' dataset_type,
      'Florida (SoS)' jurisdiction, 'entity' key_type,
      collapse(coalesce(nullif(ftype,''),'BUSINESS ENTITY'))||' — '||collapse(nm) title,
      NULL::DATE event_date, collapse(trim(a1||' '||city)) address, base(trim(a1||' '||city)) address_base,
      NULL parcel, NULL::DOUBLE lat, NULL::DOUBLE lon,
      collapse(nm) entity_name, entkey(nm) entity_key, 'ACTIVE' status, NULL::DOUBLE amount,
      json_object('reg_number',corpnum,'entity_type',ftype,'status','Active','state',state,'zip',zip) attributes,
      'FL_sos' source_dataset, 'https://dos.fl.gov/sunbiz/other-services/data-downloads/' source_url,
      'Florida Department of State, Division of Corporations' source_license,
      CASE WHEN a1<>'' THEN 'entity+registered_address' ELSE 'entity_name' END provenance,
      CASE WHEN a1<>'' THEN 0.9 ELSE 0.8 END confidence, '{NOW}' pulled_at
    FROM s""")
    con.execute("COPY t TO '/out/soc_fl_sos.parquet' (FORMAT PARQUET)")
    n = con.execute("SELECT count(*) FROM t").fetchone()[0]
    con.close()
    # clean up the large raw extract from the volume; keep only the parquet
    import shutil
    shutil.rmtree("/out/_fltmp", ignore_errors=True)
    vol.commit()
    print(f"wrote /out/soc_fl_sos.parquet: {n:,} active FL entities", flush=True)
    return {"rows": n, "files": [os.path.basename(x) for x in txts]}

@app.local_entrypoint()
def main(list_only: bool = False):
    import json
    print(json.dumps(fl_sos.remote(list_only=list_only), indent=1, default=str))
