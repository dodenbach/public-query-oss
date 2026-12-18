#!/usr/bin/env python3
"""
RECOVER schema-map DEFERRED datasets via the LLM schema-mapper (consolidation
task 3). The deterministic mapper deferred datasets whose key column it couldn't
identify. Re-run them through the LLM to find the address/entity/geo key, and
ingest the good ones. Smarter MAPPING only — compliance/authority gates untouched;
compliance-deferred datasets are NOT recovered. Every decision logged.
"""
import os, json, re
import socrata_connector as S
import classify as C   # reuse anthropic client + model

MAN=S.MAN; BOUND=25
TOOL=[{"name":"map","description":"Map dataset columns to unified roles (column name or null).",
 "input_schema":{"type":"object","properties":{r:{"type":["string","null"]} for r in
   ["address","entity","lat","lon","date","status","amount","title"]},"required":["address","entity","lat","lon"]}}]

def llm_map(cols, samples):
    prompt=("Map these public-dataset columns to unified roles. Return the exact column name for each "
            "role, or null if none fits.\n- address: a street/physical address column\n- entity: a "
            "business/person/vendor/recipient NAME column\n- lat/lon: latitude/longitude\n- date: the "
            "primary event date\n- status/amount/title: status, dollar amount, descriptive type.\n\n"
            f"COLUMNS: {cols}\nSAMPLE ROWS: {json.dumps(samples)[:1200]}")
    m=C.CLI.messages.create(model=C.MODEL,max_tokens=400,tools=TOOL,
        tool_choice={"type":"tool","name":"map"},messages=[{"role":"user","content":prompt}])
    for b in m.content:
        if b.type=="tool_use": return b.input
    return {}

def main():
    rej=json.load(open(f"{MAN}/rejections.json"))
    sm=[x for x in rej if x["verdict"]=="defer" and "schema-map" in x["reason"]][:BOUND]
    print(f"recovering up to {len(sm)} schema-map-deferred datasets via LLM mapper")
    log=[]; recovered=0
    for c0 in sm:
        dom,ds=c0["domain"],c0["id"]
        rows=S.soda_pull(dom,ds,None,500)
        if not rows: log.append({**meta(c0),"result":"skip","why":"empty pull"}); continue
        cols=[k for k in rows[0] if not k.startswith(":")]
        mp=llm_map([k.lower() for k in cols], rows[:2])
        low2orig={k.lower():k for k in cols}
        def col(role):
            v=mp.get(role); return low2orig.get(v.lower()) if v and v.lower() in low2orig else None
        m={"address":col("address"),"entity":col("entity"),"lat":col("lat"),"lon":col("lon"),
           "date":col("date"),"status":col("status"),"amount":col("amount"),"title":col("title")}
        key = "place" if (m["address"] or (m["lat"] and m["lon"])) else "entity" if m["entity"] else None
        if not key:
            log.append({**meta(c0),"result":"still-deferred","why":"LLM found no address/entity/geo key"}); continue
        mapped=[]
        for r in rows:
            addr=r.get(m["address"]); ent=r.get(m["entity"])
            lat=r.get(m["lat"]); lon=r.get(m["lon"])
            if key=="place" and not (addr or (lat and lon)): continue
            if key=="entity" and not ent: continue
            mapped.append({"rid":str(r.get(":id") or len(mapped)),"address_raw":addr,"lat":lat,"lon":lon,
              "entity_raw":ent,"date_raw":r.get(m["date"]),"status":r.get(m["status"]),
              "amount":r.get(m["amount"]),"title_raw":r.get(m["title"]),
              "attrs":{k:r[k] for k in cols[:8]}})
        if len(mapped) < 0.30*len(rows):
            log.append({**meta(c0),"result":"quality-reject","why":f"{len(mapped)}/{len(rows)} keyed"}); continue
        c={"domain":dom,"id":ds,"type":c0["type"],"key_type":key,"mapping":m,
           "license":f"{dom} (open data portal)"}
        rawp=f"{S.RAW}/recover_{ds}.json"; json.dump({"meta":S.base_meta(c),"rows":mapped},open(rawp,"w"))
        S.normalize_to_parquet(rawp,c)
        recovered+=1
        log.append({**meta(c0),"result":"RECOVERED","key_type":key,"ingested":len(mapped),
                    "mapped_via":{k:v for k,v in m.items() if v}})
        print(f"  RECOVERED {c0['name'][:38]:40} key={key} rows={len(mapped)}")
    json.dump(log,open(f"{MAN}/recovery.json","w"),indent=1)
    print(f"\nrecovered {recovered}/{len(sm)}; rest still-deferred (no key even with LLM) — logged, not force-ingested")
    S.rebuild_store()

def meta(c0): return {"domain":c0["domain"],"id":c0["id"],"name":c0["name"],"orig_type":c0["type"]}

if __name__=="__main__": main()
