"""
CONTEXT / ALT-DATA LAYERS 2-4, ON MODAL (keyless official federal bulk):
  fema    - FEMA National Risk Index (county table: composite + per-hazard risk,
            expected annual loss) + OpenFEMA disaster declarations (county-keyed,
            DATED events, full history).
  qcew    - BLS QCEW county annual averages (total covered employment + wages),
            2019-2023 time series.
  storms  - NOAA NCEI Storm Events (county-keyed, DATED events w/ damage),
            2015-2025.

All are CONTEXT layers: aggregates/events keyed by GEOGRAPHY (county FIPS /
state), never entities, never person-level. Every row retains its date/vintage
(spatiotemporal). Writes ctx_*.parquet to the pq-federal-bulk volume in the
shared context schema:
  geo_level | geo_id | geo_name | source | context_type | period | attributes

Run: modal run --detach ingest/modal_context.py::main --step fema
     modal run --detach ingest/modal_context.py::main --step qcew
     modal run --detach ingest/modal_context.py::main --step storms
"""
import modal

app = modal.App("pq-context")
img = modal.Image.debian_slim().pip_install("duckdb==1.1.3")
vol = modal.Volume.from_name("pq-federal-bulk")
SEC = modal.Secret.from_name("pubquery-keys")
UA = {"User-Agent": "Mozilla/5.0 public-query research"}


def _get(url, t=300, binary=False, tries=5):
    import urllib.request, json, time
    for i in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=t) as r:
                return r.read() if binary else json.loads(r.read().decode("utf-8", "replace"))
        except Exception as e:
            if i == tries - 1:
                print(f"  GET fail {url[:100]}: {str(e)[:90]}", flush=True)
            time.sleep(3 + i * 2)
    return None


def _write(con, rows, name):
    import json
    con.execute("CREATE OR REPLACE TABLE t (geo_level VARCHAR, geo_id VARCHAR, geo_name VARCHAR, source VARCHAR, context_type VARCHAR, period VARCHAR, attributes VARCHAR)")
    con.executemany("INSERT INTO t VALUES (?,?,?,?,?,?,?)",
                    [(r["geo_level"], r["geo_id"], r["geo_name"], r["source"], r["context_type"], r["period"],
                      json.dumps(r["attributes"], default=str)) for r in rows])
    con.execute(f"COPY t TO '/out/{name}.parquet' (FORMAT PARQUET)")
    vol.commit()
    print(f"wrote /out/{name}.parquet: {len(rows):,} rows", flush=True)


@app.function(image=img, volumes={"/out": vol}, timeout=3600, cpu=4.0, memory=16384)
def fema():
    """FEMA NRI county risk table + OpenFEMA disaster declarations (dated, county)."""
    import duckdb, zipfile, io, csv, json
    con = duckdb.connect()
    rows = []
    # --- NRI county table (official static download) ---
    z = _get("https://hazards.fema.gov/nri/Content/StaticDocuments/DataDownload//NRI_Table_Counties/NRI_Table_Counties.zip", t=900, binary=True)
    if z:
        with zipfile.ZipFile(io.BytesIO(z)) as zf:
            csvn = [n for n in zf.namelist() if n.lower().endswith(".csv") and "table" in n.lower() or n.lower() == "nri_table_counties.csv"]
            csvn = csvn or [n for n in zf.namelist() if n.lower().endswith(".csv")]
            with zf.open(csvn[0]) as f:
                rd = csv.DictReader(io.TextIOWrapper(f, "utf-8", errors="replace"))
                for r in rd:
                    fips = (r.get("STCOFIPS") or "").zfill(5)
                    if not fips.strip("0"):
                        continue
                    rows.append({"geo_level": "county", "geo_id": fips,
                                 "geo_name": f"{r.get('COUNTY')} County, {r.get('STATE')}",
                                 "source": "fema_nri", "context_type": "hazard_risk",
                                 "period": "2023",   # NRI current release vintage
                                 "attributes": {"risk_score": r.get("RISK_SCORE"), "risk_rating": r.get("RISK_RATNG"),
                                                "expected_annual_loss_total": r.get("EAL_VALT"),
                                                "social_vulnerability": r.get("SOVI_SCORE"),
                                                "community_resilience": r.get("RESL_SCORE"),
                                                "flood_riverine_risk": r.get("RFLD_RISKS"), "flood_coastal_risk": r.get("CFLD_RISKS"),
                                                "wildfire_risk": r.get("WFIR_RISKS"), "tornado_risk": r.get("TRND_RISKS"),
                                                "hail_risk": r.get("HAIL_RISKS"), "hurricane_risk": r.get("HRCN_RISKS"),
                                                "earthquake_risk": r.get("ERQK_RISKS"), "drought_risk": r.get("DRGT_RISKS")}})
        print(f"NRI counties: {len(rows):,}", flush=True)
    # --- OpenFEMA disaster declarations (full history, dated, county FIPS) ---
    skip, n0 = 0, len(rows)
    while True:
        d = _get(f"https://www.fema.gov/api/open/v2/DisasterDeclarationsSummaries?$top=10000&$skip={skip}&$format=json")
        recs = (d or {}).get("DisasterDeclarationsSummaries", [])
        if not recs:
            break
        for r in recs:
            st, co = r.get("fipsStateCode") or "", r.get("fipsCountyCode") or ""
            if not st:
                continue
            gid = st + co if co and co != "000" else st
            rows.append({"geo_level": "county" if co and co != "000" else "state", "geo_id": gid,
                         "geo_name": f"{r.get('designatedArea')}, {r.get('state')}",
                         "source": "fema_disasters", "context_type": "disaster_declaration",
                         "period": (r.get("incidentBeginDate") or r.get("declarationDate") or "")[:10],
                         "attributes": {"disaster_number": r.get("disasterNumber"), "incident_type": r.get("incidentType"),
                                        "title": r.get("declarationTitle"), "state": r.get("state"),
                                        "declaration_date": (r.get("declarationDate") or "")[:10],
                                        "incident_end": (r.get("incidentEndDate") or "")[:10] or None}})
        if len(recs) < 10000:
            break
        skip += 10000
    print(f"disaster declarations: {len(rows)-n0:,}", flush=True)
    _write(con, rows, "ctx_fema")
    return {"rows": len(rows)}


@app.function(image=img, volumes={"/out": vol}, timeout=7200, cpu=8.0, memory=32768)
def qcew(years: str = "2019,2020,2021,2022,2023"):
    """BLS QCEW county annual averages — total covered employment + average weekly
    wage per county per year (own_code=0 total covered, agglvl_code=70 county total)."""
    import duckdb, zipfile, io, os
    con = duckdb.connect(); con.execute("SET threads=8")
    rows = []
    for yr in [y.strip() for y in years.split(",")]:
        z = _get(f"https://data.bls.gov/cew/data/files/{yr}/csv/{yr}_annual_singlefile.zip", t=1800, binary=True)
        if not z:
            print(f"  {yr}: download failed", flush=True); continue
        p = f"/tmp/qcew_{yr}.zip"
        open(p, "wb").write(z)
        with zipfile.ZipFile(p) as zf:
            csvn = [n for n in zf.namelist() if n.endswith(".csv")][0]
            zf.extract(csvn, "/tmp")
        con.execute(f"""CREATE OR REPLACE TABLE q AS
          SELECT area_fips, own_code, agglvl_code, annual_avg_emplvl, annual_avg_wkly_wage, total_annual_wages, annual_avg_estabs
          FROM read_csv('/tmp/{csvn}', all_varchar=true)
          WHERE own_code='0' AND agglvl_code='70'""")
        for fips, emp, wage, tot, est in con.execute(
                "SELECT area_fips, annual_avg_emplvl, annual_avg_wkly_wage, total_annual_wages, annual_avg_estabs FROM q").fetchall():
            if not fips or not fips[:2].isdigit():
                continue
            rows.append({"geo_level": "county", "geo_id": fips.zfill(5), "geo_name": None,
                         "source": "bls_qcew", "context_type": "area_employment", "period": yr,
                         "attributes": {"avg_employment": emp, "avg_weekly_wage": wage,
                                        "total_annual_wages": tot, "establishments": est}})
        os.remove(p); os.remove(f"/tmp/{csvn}")
        print(f"  {yr}: counties {sum(1 for r in rows if r['period']==yr):,}", flush=True)
    _write(con, rows, "ctx_bls_qcew")
    return {"rows": len(rows)}


@app.function(image=img, volumes={"/out": vol}, timeout=7200, cpu=4.0, memory=16384)
def storms(y0: int = 2015, y1: int = 2025):
    """NOAA NCEI Storm Events — dated, county-keyed events with damage. County FIPS
    from STATE_FIPS+CZ_FIPS where CZ_TYPE='C' (county); zone rows kept at state level."""
    import duckdb, gzip, io, csv, re
    con = duckdb.connect()
    idx = _get("https://www.ncei.noaa.gov/pub/data/swdi/stormevents/csvfiles/", t=120, binary=True)
    names = re.findall(r'href="(StormEvents_details-ftp_v1\.0_d(\d{4})_c\d+\.csv\.gz)"', idx.decode("utf-8", "replace")) if idx else []
    rows = []
    for fn, yr in sorted(set(names)):
        if not (y0 <= int(yr) <= y1):
            continue
        z = _get(f"https://www.ncei.noaa.gov/pub/data/swdi/stormevents/csvfiles/{fn}", t=900, binary=True)
        if not z:
            continue
        n0 = len(rows)
        rd = csv.DictReader(io.TextIOWrapper(gzip.GzipFile(fileobj=io.BytesIO(z)), "utf-8", errors="replace"))
        for r in rd:
            if (r.get("CZ_TYPE") or "").strip() != "C":
                continue   # county-keyed only (zones are forecast zones, not FIPS counties)
            st, cz = (r.get("STATE_FIPS") or "").strip(), (r.get("CZ_FIPS") or "").strip()
            if not st.isdigit() or not cz.isdigit():
                continue
            dmg = r.get("DAMAGE_PROPERTY") or ""
            rows.append({"geo_level": "county", "geo_id": st.zfill(2) + cz.zfill(3),
                         "geo_name": f"{r.get('CZ_NAME')}, {r.get('STATE')}",
                         "source": "noaa_storm_events", "context_type": "storm_event",
                         "period": (r.get("BEGIN_DATE_TIME") or "")[:9],
                         "attributes": {"event_type": r.get("EVENT_TYPE"), "begin": r.get("BEGIN_DATE_TIME"),
                                        "damage_property": dmg, "damage_crops": r.get("DAMAGE_CROPS"),
                                        "deaths_direct": r.get("DEATHS_DIRECT"), "magnitude": r.get("MAGNITUDE"),
                                        "year": r.get("YEAR")}})
        print(f"  {yr}: +{len(rows)-n0:,} county events", flush=True)
    _write(con, rows, "ctx_noaa_storms")
    return {"rows": len(rows)}


@app.function(image=img, volumes={"/out": vol}, secrets=[SEC], timeout=3600, cpu=4.0, memory=16384)
def eia():
    """EIA energy context (state-keyed, ANNUAL time series retained):
      - electricity retail price by state + sector (residential/commercial/
        industrial/all) -> context_type='energy_price', one row per state-year
        with the sector prices folded into attributes.
      - net generation by state + fuel type -> context_type='energy_generation',
        one row per state-year with the generation mix in attributes.
    Key: EIA_API_KEY BY NAME from the pubquery-keys Modal Secret."""
    import os, duckdb, urllib.parse, json
    key = os.environ["EIA_API_KEY"]
    con = duckdb.connect()

    def page(route, params):
        rows, offset = [], 0
        while True:
            q = {"api_key": key, "frequency": "annual", "offset": offset, "length": 5000, **params}
            u = f"https://api.eia.gov/v2/{route}/data/?" + urllib.parse.urlencode(q, doseq=True)
            d = _get(u, t=180)
            recs = ((d or {}).get("response") or {}).get("data", [])
            if not recs:
                break
            rows += recs
            if len(recs) < 5000:
                break
            offset += len(recs)
        return rows

    # ---- retail price by state + sector ----
    price = page("electricity/retail-sales",
                 {"data[0]": "price", "data[1]": "sales",
                  "facets[sectorid][]": ["RES", "COM", "IND", "ALL"]})
    print(f"retail-sales rows: {len(price):,}", flush=True)
    # fold sectors -> one row per (state, year)
    by = {}
    SECN = {"RES": "residential", "COM": "commercial", "IND": "industrial", "ALL": "all_sectors"}
    for r in price:
        st, yr, sec = r.get("stateid"), str(r.get("period")), r.get("sectorid")
        if not st or len(st) != 2 or sec not in SECN:
            continue
        k = (st, yr)
        by.setdefault(k, {"state_name": r.get("stateDescription")})
        by[k][f"price_cents_kwh_{SECN[sec]}"] = r.get("price")
        by[k][f"sales_gwh_{SECN[sec]}"] = r.get("sales")
    rows = [{"geo_level": "state", "geo_id": st, "geo_name": v.pop("state_name"),
             "source": "eia", "context_type": "energy_price", "period": yr, "attributes": v}
            for (st, yr), v in by.items()]
    print(f"energy_price state-years: {len(rows):,}", flush=True)

    # ---- net generation by state + fuel ----
    gen = page("electricity/electric-power-operational-data",
               {"data[0]": "generation", "facets[sectorid][]": ["99"]})
    print(f"generation rows: {len(gen):,}", flush=True)
    gby = {}
    for r in gen:
        st, yr = r.get("location"), str(r.get("period"))
        ft, val = r.get("fueltypeid"), r.get("generation")
        if not st or len(st) != 2 or not ft or val is None:
            continue
        k = (st, yr)
        gby.setdefault(k, {"state_name": r.get("stateDescription"), "mix_gwh": {}})
        gby[k]["mix_gwh"][ft] = val
    n0 = len(rows)
    for (st, yr), v in gby.items():
        mix = v["mix_gwh"]
        total = mix.get("ALL")
        rows.append({"geo_level": "state", "geo_id": st, "geo_name": v["state_name"],
                     "source": "eia", "context_type": "energy_generation", "period": yr,
                     "attributes": {"total_gwh": total,
                                    **{f"gen_gwh_{k.lower()}": x for k, x in mix.items() if k != "ALL"}}})
    print(f"energy_generation state-years: {len(rows)-n0:,}", flush=True)
    _write(con, rows, "ctx_eia")
    yrs = sorted({r["period"] for r in rows})
    return {"rows": len(rows), "states": len({r["geo_id"] for r in rows}),
            "year_min": yrs[0] if yrs else None, "year_max": yrs[-1] if yrs else None}


@app.local_entrypoint()
def main(step: str = "fema", years: str = "2019,2020,2021,2022,2023"):
    import json
    if step == "fema":
        print(json.dumps(fema.remote(), indent=1))
    elif step == "qcew":
        print(json.dumps(qcew.remote(years=years), indent=1))
    elif step == "storms":
        print(json.dumps(storms.remote(), indent=1))
    elif step == "eia":
        print(json.dumps(eia.remote(), indent=1))
