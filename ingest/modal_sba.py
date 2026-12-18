"""
SBA PPP bulk -> business_loan, ON MODAL. The highest-value bulk business source:
every PPP loan >= $150k (official SBA FOIA release), business-level, borrower NAME +
ADDRESS + amount + NAICS -> dual-keys cleanly (entity + parcel spine).

COMPLIANCE at the adapter:
  - DROP all demographic fields (Race, Ethnicity, Gender, Veteran) — never ingested.
  - EXCLUDE individual borrower types (Sole Proprietorship, Self-Employed Individuals,
    Independent Contractors) — entity/business borrowers only.

Writes /out/sba_ppp.parquet on the Volume in the mapped-row shape the local driver
normalizes (rid, entity_raw, address_raw, lat, lon, date_raw, status, amount,
title_raw, attrs). Deployable + re-runnable; the scheduled full-national job.

Run:  modal run ingest/modal_sba.py::ppp_150k
Pull: modal volume get pq-federal-bulk sba_ppp.parquet data/raw_federal_bulk/
"""
import modal

app = modal.App("sba-bulk")
img = modal.Image.debian_slim().pip_install("duckdb==1.1.3")
vol = modal.Volume.from_name("pq-federal-bulk", create_if_missing=True)
CSV = "https://data.sba.gov/sites/default/files/distribution/SBA-OCA-2022-07-001/public_150k_plus_240930.csv"

@app.function(image=img, volumes={"/out": vol}, timeout=3600, cpu=4.0, memory=16384)
def ppp_150k(sample: int = 0):
    import duckdb, urllib.request, os
    os.makedirs("/out", exist_ok=True)
    print("downloading SBA PPP 150k+ ...", flush=True)
    req = urllib.request.Request(CSV, headers={"User-Agent": "Mozilla/5.0 public-query research"})
    with urllib.request.urlopen(req, timeout=600) as r, open("/tmp/ppp.csv", "wb") as f:
        while True:
            b = r.read(1 << 20)
            if not b: break
            f.write(b)
    print("downloaded", os.path.getsize("/tmp/ppp.csv") // (1 << 20), "MB", flush=True)
    con = duckdb.connect()
    con.execute("PRAGMA threads=4")
    limit = f"LIMIT {sample}" if sample else ""
    # entity-only (drop individual borrower types); demographic columns NEVER selected
    con.execute(f"""CREATE TABLE t AS
    WITH s AS (SELECT * FROM read_csv('/tmp/ppp.csv', header=true, all_varchar=true, sample_size=-1,
                     ignore_errors=true, quote='"', escape='"')
               WHERE BorrowerName IS NOT NULL AND trim(BorrowerName)<>''
                 AND lower(coalesce(BusinessType,'')) NOT IN
                     ('sole proprietorship','self-employed individuals','independent contractors')
               {limit})
    SELECT LoanNumber rid,
      BorrowerName entity_raw,
      trim(coalesce(BorrowerAddress,'')||' '||coalesce(BorrowerCity,'')) address_raw,
      NULL lat, NULL lon,
      strftime(try_strptime(DateApproved,'%m/%d/%Y'),'%Y-%m-%d') date_raw,
      LoanStatus status,
      TRY_CAST(CurrentApprovalAmount AS DOUBLE) amount,
      'PPP loan' title_raw,
      json_object('state',BorrowerState,'zip',BorrowerZip,'naics',NAICSCode,
                  'business_type',BusinessType,'jobs_reported',JobsReported,
                  'forgiveness_amount',ForgivenessAmount,'servicing_lender',ServicingLenderName,
                  'loan_status',LoanStatus,'approval_amount',CurrentApprovalAmount) attrs
    FROM s""")
    con.execute("COPY t TO '/out/sba_ppp.parquet' (FORMAT PARQUET)")
    vol.commit()
    n = con.execute("SELECT count(*) FROM t").fetchone()[0]
    print(f"wrote /out/sba_ppp.parquet: {n:,} entity PPP loans", flush=True)
    return n

@app.local_entrypoint()
def main(sample: int = 0):
    print("rows:", ppp_150k.remote(sample=sample))
