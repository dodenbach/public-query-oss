"""
Modal bulk jobs for the federal ENTITY BACKBONE (public-query depth pass).
Heavy download + parse on Modal; writes mapped-row parquet to a Modal Volume that
the local driver pulls + normalizes through the same gated pipeline. Deployable +
re-runnable. Only the genuinely-heavy full-file sources live here (IRS BMF ~1.8M,
NPPES full ~1.9M orgs); lighter sources (FDIC, SEC, EPA, event streams) run locally.

Run:  modal run ingest/modal_federal_bulk.py::irs_bmf
      modal run ingest/modal_federal_bulk.py::nppes_orgs
Pull: modal volume get pq-federal-bulk irs.parquet   data/raw_federal_bulk/
"""
import modal

app = modal.App("federal-bulk")
img = modal.Image.debian_slim().pip_install("duckdb==1.1.3")
vol = modal.Volume.from_name("pq-federal-bulk", create_if_missing=True)

@app.function(image=img, volumes={"/out": vol}, timeout=2400, cpu=4.0, memory=8192)
def irs_bmf():
    """IRS Exempt-Org Business Master File (all regions) -> mapped parquet. FULL."""
    import duckdb, urllib.request
    for i in (1,2,3,4):
        try: urllib.request.urlretrieve(f"https://www.irs.gov/pub/irs-soi/eo{i}.csv", f"/tmp/eo{i}.csv")
        except Exception as e: print("skip eo",i,e)
    con=duckdb.connect()
    con.execute("""COPY (
      SELECT CAST(EIN AS VARCHAR) rid, NAME entity_raw,
             nullif(trim(concat_ws(' ', STREET, CITY, STATE)),'') address_raw,
             NULL::VARCHAR lat, NULL::VARCHAR lon, NULL::VARCHAR date_raw, NULL::VARCHAR status,
             NULLIF(INCOME_AMT,'0') amount, 'IRS 990 nonprofit filing' title_raw,
             json_object('ein',EIN,'ntee',NTEE_CD,'state',STATE) attrs
      FROM read_csv_auto('/tmp/eo*.csv', union_by_name=true, ignore_errors=true, all_varchar=true)
      WHERE NAME IS NOT NULL AND trim(NAME)<>''
    ) TO '/out/irs.parquet' (FORMAT PARQUET)""")
    vol.commit()
    n=con.execute("SELECT count(*) FROM read_parquet('/out/irs.parquet')").fetchone()[0]
    print("IRS BMF rows:", n); return n

@app.function(image=img, volumes={"/out": vol}, timeout=5400, cpu=8.0, memory=16384)
def nppes_orgs(month_year: str = "July_2026"):
    """NPPES full monthly file, ORGANIZATIONS ONLY (Entity Type Code=2). Heavy (~9GB).
    Stages the download/unzip on the Volume (/out) which has capacity."""
    import duckdb, urllib.request, zipfile, glob, os
    os.makedirs("/out/nppes_tmp", exist_ok=True)
    zp="/out/nppes_tmp/nppes.zip"
    urls=[f"https://download.cms.gov/nppes/NPPES_Data_Dissemination_{month_year}_V2.zip",
          f"https://download.cms.gov/nppes/NPPES_Data_Dissemination_{month_year}.zip"]
    got=None
    for u in urls:
        try: urllib.request.urlretrieve(u, zp); got=u; break
        except Exception as e: print("miss",u,e)
    if not got: return {"error":"no NPPES file found for "+month_year}
    with zipfile.ZipFile(zp) as z:
        main=[n for n in z.namelist() if n.startswith("npidata_pfile") and n.endswith(".csv") and "fileheader" not in n][0]
        z.extract(main, "/out/nppes_tmp"); csv="/out/nppes_tmp/"+main
    con=duckdb.connect()
    con.execute(f"""COPY (
      SELECT "NPI" rid, "Provider Organization Name (Legal Business Name)" entity_raw,
        nullif(trim(concat_ws(' ', "Provider First Line Business Practice Location Address",
          "Provider Business Practice Location Address City Name",
          "Provider Business Practice Location Address State Name")),'') address_raw,
        NULL::VARCHAR lat, NULL::VARCHAR lon, "Provider Enumeration Date" date_raw,
        "NPI Deactivation Date" status, NULL::VARCHAR amount, 'Healthcare provider (NPI)' title_raw,
        json_object('npi',"NPI",'taxonomy',"Healthcare Provider Taxonomy Code_1") attrs
      FROM read_csv_auto('{csv}', all_varchar=true, ignore_errors=true)
      WHERE "Entity Type Code"='2' AND "Provider Organization Name (Legal Business Name)" IS NOT NULL
    ) TO '/out/nppes.parquet' (FORMAT PARQUET)""")
    vol.commit()
    n=con.execute("SELECT count(*) FROM read_parquet('/out/nppes.parquet')").fetchone()[0]
    print("NPPES orgs:", n); return n
