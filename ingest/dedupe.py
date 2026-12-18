#!/usr/bin/env python3
"""
DEDUPE-BY-SOURCE (consolidation task 4). Some underlying datasets were ingested
twice (e.g. Chicago building permits: the v1 seed 20k + the Socrata connector's
1.5k sample, both source_dataset='ydr8-5enu'). Key on source_dataset: when the
same source appears in more than one dataset-file, keep the largest, drop the
rest. File-level so it survives rebuilds. Every drop logged. Then rebuild.
"""
import os, glob, json, duckdb
import socrata_connector as S
OUT=S.OUT; MAN=S.MAN

def main():
    con=duckdb.connect()
    files={}
    for f in glob.glob(f"{OUT}/*.parquet"):
        try:
            sd,n=con.execute(f"SELECT any_value(source_dataset), count(*) FROM read_parquet('{f}')").fetchone()
        except Exception: continue
        files[f]=(sd,n)
    from collections import defaultdict
    bysrc=defaultdict(list)
    for f,(sd,n) in files.items(): bysrc[sd].append((f,n))
    dropped=[]
    for sd,lst in bysrc.items():
        if len(lst)<2: continue
        lst.sort(key=lambda x:-x[1])          # keep largest
        keep=lst[0]
        for f,n in lst[1:]:
            os.remove(f); dropped.append({"source_dataset":sd,"dropped_file":os.path.basename(f),
                "dropped_records":n,"kept_file":os.path.basename(keep[0]),"kept_records":keep[1]})
    json.dump(dropped,open(f"{MAN}/dedupe.json","w"),indent=1)
    print(f"DEDUPE: {len(dropped)} duplicate-source dataset-files removed")
    for d in dropped:
        print(f"  source {d['source_dataset']}: dropped {d['dropped_records']} ({d['dropped_file']}), "
              f"kept {d['kept_records']} ({d['kept_file']})")
    S.rebuild_store()

if __name__=="__main__": main()
