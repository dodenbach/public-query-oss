"""
SAM.gov PUBLIC entity extract -> UEI/DUNS crosswalk, ON MODAL. The authoritative
US business-entity registry: UEI, legal name, physical address, legacy DUNS, CAGE.
ONE bulk download (146MB ZIP), zero rate-limited API calls -> the ~10/day non-federal
API cap is irrelevant. Key via Modal secret 'sam-api-key' (env SAM_API_KEY), never
hardcoded.

Source: data-services/v1/extracts fileType=ENTITY sensitivity=PUBLIC frequency=MONTHLY
(GSA docs: non-federal basic keys CAN pull PUBLIC; file returned directly, no token).
Pipe-delimited SAM_PUBLIC_V2 layout; BOF/EOF header+trailer skipped.

COMPLIANCE: PUBLIC extract only (never sensitive/FOUO). EXCLUDE records with the
NO-PUBLIC-DISPLAY flag (field 119). Business/entity-level only; POC person-name
fields (47+) are NEVER extracted. Public-domain US-gov data (redistribution OK).

Fields (1-indexed -> 0-indexed col): UEI 1->c0, DUNS 2->c1, CAGE 4->c3,
EXTRACT_CODE 6->c5 (A=active), LEGAL_NAME 12->c11, PHYS_ADDR1 16->c15,
PHYS_CITY 18->c17, PHYS_STATE 19->c18, PHYS_ZIP 20->c19, ENTITY_STRUCT 28->c27,
NO_PUBLIC_DISPLAY 119->c118.

Run:  modal run ingest/modal_sam.py::sam_public --date 07/2026
Pull: modal volume get pq-federal-bulk sam_entity.parquet data/raw_federal_bulk/
"""
import modal

app = modal.App("sam-bulk")
img = modal.Image.debian_slim().pip_install("duckdb==1.1.3")
vol = modal.Volume.from_name("pq-federal-bulk", create_if_missing=True)
EXTRACT = "https://api.sam.gov/data-services/v1/extracts"

@app.function(image=img, volumes={"/out": vol}, timeout=3600, cpu=4.0, memory=16384,
              secrets=[modal.Secret.from_name("sam-api-key")])
def sam_public(date: str = "07/2026", sample: int = 0):
    import os, duckdb, urllib.request, urllib.parse, zipfile, glob
    key = os.environ["SAM_API_KEY"]
    url = f"{EXTRACT}?api_key={urllib.parse.quote(key)}&fileType=ENTITY&sensitivity=PUBLIC&frequency=MONTHLY&date={urllib.parse.quote(date)}"
    print("downloading SAM PUBLIC MONTHLY entity extract ...", flush=True)
    req = urllib.request.Request(url, headers={"User-Agent": "public-query research"})
    with urllib.request.urlopen(req, timeout=900) as r, open("/tmp/sam.zip", "wb") as f:
        while True:
            b = r.read(1 << 20)
            if not b: break
            f.write(b)
    print("downloaded", os.path.getsize("/tmp/sam.zip") // (1 << 20), "MB", flush=True)
    with zipfile.ZipFile("/tmp/sam.zip") as z:
        z.extractall("/tmp/sam")
    dat = max(glob.glob("/tmp/sam/*"), key=os.path.getsize)
    print("extracted", dat, os.path.getsize(dat) // (1 << 20), "MB", flush=True)
    con = duckdb.connect(); con.execute("PRAGMA threads=4")
    limit = f"LIMIT {sample}" if sample else ""
    # pipe-delimited, no header; null_padding for the short BOF/EOF lines; keep active + public-display
    # read each line whole (delim char absent from data), split on '|' -> 1-indexed array
    con.execute(f"""CREATE TABLE t AS
    WITH raw AS (
      SELECT str_split(line,'|') a FROM
        read_csv('{dat}', delim=chr(31), header=false, all_varchar=true,
                 ignore_errors=true, quote='', columns={{'line':'VARCHAR'}})),
    s AS (
      SELECT a FROM raw
      WHERE length(a[1])=12 AND a[6]='A'
        AND (a[119] IS NULL OR trim(a[119])='')             -- NO-PUBLIC-DISPLAY excluded
        AND a[12] IS NOT NULL AND trim(a[12])<>''
      {limit})
    SELECT a[1] rid,
      a[12] entity_raw,
      trim(coalesce(a[16],'')||' '||coalesce(a[18],'')) address_raw,
      NULL lat, NULL lon, NULL date_raw, a[6] status, NULL amount,
      'SAM registered entity' title_raw,
      json_object('uei',a[1],'duns',a[2],'cage',a[4],'state',a[19],
                  'zip',a[20],'entity_structure',a[28]) attrs
    FROM s""")
    con.execute("COPY t TO '/out/sam_entity.parquet' (FORMAT PARQUET)")
    vol.commit()
    n = con.execute("SELECT count(*) FROM t").fetchone()[0]
    nu = con.execute("SELECT count(DISTINCT rid) FROM t").fetchone()[0]
    print(f"wrote /out/sam_entity.parquet: {n:,} active public SAM entities ({nu:,} distinct UEI)", flush=True)
    return {"rows": n, "distinct_uei": nu}

@app.function(image=img, volumes={"/out": vol}, timeout=1800, cpu=2.0, memory=8192,
              secrets=[modal.Secret.from_name("sam-api-key")])
def sam_exclusions():
    """SAM.gov PUBLIC Exclusions (debarment) extract -> exclusion records.
    COMPLIANCE: keep Firm / Special Entity Designation / Vessel (entity-level);
    DROP Classification='Individual' (person-level) and its person-name fields.
    CSV V2 layout: Classification(1) Name(2) Addr1(8) City(12) State(13) Zip(15)
    UEI(18) ExclProgram(19) ExclAgency(20) ExclType(22) ActiveDate(24) TermDate(25)
    CAGE(29). Exclusions carry UEI -> auto-merge to the business via the crosswalk."""
    import os, duckdb, urllib.request, urllib.parse, zipfile, glob
    key = os.environ["SAM_API_KEY"]
    url = f"{EXTRACT}?api_key={urllib.parse.quote(key)}&fileType=EXCLUSION&sensitivity=PUBLIC"
    print("downloading SAM PUBLIC exclusions extract ...", flush=True)
    req = urllib.request.Request(url, headers={"User-Agent": "public-query research"})
    with urllib.request.urlopen(req, timeout=600) as r, open("/tmp/excl.zip", "wb") as f:
        while True:
            b = r.read(1 << 20)
            if not b: break
            f.write(b)
    print("downloaded", os.path.getsize("/tmp/excl.zip") // 1024, "KB", flush=True)
    with zipfile.ZipFile("/tmp/excl.zip") as z:
        z.extractall("/tmp/excl")
    dat = max(glob.glob("/tmp/excl/*"), key=os.path.getsize)
    con = duckdb.connect()
    names = ["c%d" % i for i in range(1, 32)]
    con.execute(f"""CREATE TABLE t AS
    WITH s AS (
      SELECT * FROM read_csv('{dat}', delim=',', quote='"', header=false, all_varchar=true,
              ignore_errors=true, null_padding=true, names={names})
      WHERE c1 IN ('Firm','Special Entity Designation','Vessel')     -- entity-level only; DROP Individual
        AND c2 IS NOT NULL AND trim(c2)<>'')
    SELECT coalesce(nullif(c18,''), c28, c2) rid,
      c2 entity_raw,
      trim(coalesce(c8,'')||' '||coalesce(c12,'')) address_raw,
      NULL lat, NULL lon, c24 date_raw, c22 status, NULL amount,
      'SAM exclusion — '||coalesce(c22,'') title_raw,
      json_object('uei',c18,'cage',c29,'classification',c1,'excluding_agency',c20,
                  'exclusion_program',c19,'exclusion_type',c22,'active_date',c24,
                  'termination_date',c25,'state',c13) attrs
    FROM s""")
    con.execute("COPY t TO '/out/sam_exclusions.parquet' (FORMAT PARQUET)")
    vol.commit()
    n = con.execute("SELECT count(*) FROM t").fetchone()[0]
    nu = con.execute("SELECT count(*) FROM t WHERE json_extract_string(attrs,'$.uei') IS NOT NULL AND json_extract_string(attrs,'$.uei')<>''").fetchone()[0]
    print(f"wrote /out/sam_exclusions.parquet: {n:,} entity exclusions ({nu:,} carry a UEI)", flush=True)
    return {"rows": n, "with_uei": nu}

@app.local_entrypoint()
def main(date: str = "07/2026", sample: int = 0):
    print(sam_public.remote(date=date, sample=sample))
