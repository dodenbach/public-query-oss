"""SAM entity candidate driver — streams the .dat out of the monthly zip.

DISK-SAFE: the ~1.2GB member is NEVER extracted; zipfile.open() gives a streaming
handle and TextIOWrapper decodes line-by-line into run_pipe_lines. Machine is under
the 20G don't-spill threshold, so nothing large is materialized.

Usage:
  /usr/local/bin/python3 ingest/drive_sam.py ./staging/sam_entity/SAM_PUBLIC_MONTHLY_V2_20260802.ZIP
"""
from __future__ import annotations
import io, json, sys, zipfile

sys.path.insert(0, "ingest"); sys.path.insert(0, "server")
import store, run
from adapters import sam_entity as A


def main(zip_path: str):
    with zipfile.ZipFile(zip_path) as z:
        members = [m for m in z.namelist() if m.lower().endswith(".dat")]
        assert len(members) == 1, f"expected 1 .dat member, found {members}"
        member = members[0]
        with z.open(member) as raw:                      # streaming, not extracted
            text = io.TextIOWrapper(raw, encoding="utf-8", errors="replace")
            out = run.run_pipe_lines("sam_entity", A, text, store=store,
                                     n_fields=A.N_FIELDS, dedup=True)
    out["member"] = member
    print(json.dumps(out))


if __name__ == "__main__":
    main(sys.argv[1])
