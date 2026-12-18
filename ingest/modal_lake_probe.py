"""Probe the YOUR-R2-BUCKET volume: what does the RAW lake carry (geometry? real APNs?)
vs the serving parcels extract, per state. Read-only. Isolated."""
import modal
app = modal.App("lake-probe")
img = modal.Image.debian_slim().pip_install("duckdb==1.1.3")
vol = modal.Volume.from_name("YOUR-R2-BUCKET")

@app.function(image=img, volumes={"/lake": vol}, timeout=900, cpu=4.0, memory=8192)
def probe():
    import os, duckdb
    con = duckdb.connect()
    out = {}
    # 1) dir listing (shallow, no recursive glob)
    out["parcels_states"] = sorted(os.listdir("/lake/parcels")) if os.path.isdir("/lake/parcels") else []
    out["_raw_dirs"] = sorted(os.listdir("/lake/_raw")) if os.path.isdir("/lake/_raw") else []
    # 2) serving parcels schema (WA) — geometry present?
    def first_parquet(d):
        for root, _, files in os.walk(d):
            for f in files:
                if f.endswith(".parquet"): return os.path.join(root, f)
        return None
    wa = first_parquet("/lake/parcels/WA")
    if wa:
        out["serving_cols"] = [c[0] for c in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{wa}')").fetchall()]
    # 3) RAW schemas for synthesized states — geometry/apn?
    raw = {}
    for st in os.listdir("/lake/_raw"):
        fp = first_parquet(f"/lake/_raw/{st}")
        if fp:
            try:
                cols = [c[0] for c in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{fp}')").fetchall()]
                raw[st] = {"file": os.path.relpath(fp, "/lake/_raw"), "cols": cols}
            except Exception as e:
                raw[st] = {"err": str(e)[:80]}
    out["raw_schemas"] = raw
    # 4) per-state APN/situs coverage — read ONE county file per state (fast)
    cov = {}
    for st in sorted(os.listdir("/lake/parcels")):
        fp = first_parquet(f"/lake/parcels/{st}")
        if fp:
            try:
                r = con.execute(f"SELECT count(*), count(parcel), count(situs_addr) FROM read_parquet('{fp}')").fetchone()
                cov[st] = {"file_rows": r[0], "apn": r[1], "situs": r[2]}
            except Exception as e:
                cov[st] = {"err": str(e)[:60]}
    out["serving_sample_by_state"] = cov
    return out

@app.local_entrypoint()
def main():
    import json
    print(json.dumps(probe.remote(), indent=1, default=str))
