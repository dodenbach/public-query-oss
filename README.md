# public-query

A queryable API over public and government records, built so that **individuals stay out of the served data by construction**.

This is the extracted, open-sourced core of a working system: connectors for roughly 200 public-data endpoints, a normalization and join pipeline, a person-safety classifier with an executable equivalence proof, a per-source redistribution-licensing register, and a Cloudflare Worker gateway that serves point reads and aggregates from an Iceberg lake over R2 SQL.

**The data is not included.** What is included is the machinery for building the thing, and the reasoning about why it is built this way.

---

## Why this exists

Public records are public, so the data is not the hard part. The hard parts are:

1. **Access.** Every jurisdiction publishes differently. Solving one platform (Socrata, ArcGIS Hub, CKAN) reaches thousands of datasets with near-zero marginal code; solving one dataset reaches one.
2. **Normalization and join.** Records only become useful when an entity in one dataset can be tied to a parcel, an address, or an entity in another.
3. **Licensing.** "Public" and "redistributable" are not the same claim, and the difference is per source.
4. **Person safety.** Public records are full of named individuals. Serving them back as a queryable API is a materially different act from a county publishing a roll, and it deserves a deliberate gate rather than a filename convention.

The fourth point is the part most worth reading.

## Person safety

Individuals are withheld **at rest**, in the served table, not filtered at read time. A classifier decides whether a name is a business or a person, and the gate is **fail-closed**: `person` and `ambiguous` both block, and only a positive `business` determination passes.

The interesting parts:

- **`server/store.py`** carries the classifier. It combines a hardcoded given-name list, US Census 1990 given names and surnames, legal-suffix patterns, role-suffix handling (`TR`, `TTEE`, `EST`, life-estate, parentheticals), and institution vocabulary.
- **`qa/person_detector_testset_v1.json`** is a 68-case adjudicated fixture: 35 person, 32 business, 1 ambiguous. Each case pins a specific failure mode observed in real data, such as a surname that collides with an org token, a given-name-led organization, or a foreign legal form.
- **`qa/classifier_v2_gate.py`** and **`qa/classifier_v2_sql_gate.py`** enforce it, including a **Python-to-SQL parity check** so the DuckDB implementation and the Python implementation cannot silently diverge.
- **`qa/resolution/person_gate_equivalence_proof.py`** produces an executable equivalence proof with a pinned hash, so a change to the gate has to be argued rather than merged.

> **The fixture names are synthetic.** Every personal-name token was replaced with a different token carrying an identical classifier membership signature, so the classifier follows the same path while no real individual is named. Ten names remain: all are registered business entities, which are public record.

## Licensing register

`legal/license_register.csv` records a per-source redistribution decision: source URL, the license as stated by the publisher, a verdict, and the basis for it.

| verdict | sources |
|---|---|
| ALLOWED | 296 |
| UNKNOWN | 51 |
| ATTRIBUTION-REQUIRED | 33 |
| RESTRICTED | 14 |
| **total** | **394** |

`RESTRICTED` sources are catalogued and deliberately not served. This file is probably the most reusable thing in the repository: it is adjudication work, not code.

## Layout

```
server/      query engine, REST and MCP surfaces, person-safety classifier
ingest/      ~200 source adapters, platform connectors, entity resolution
batch/       sharded re-mask orchestrator for the person-safety pass
qa/          gates, equivalence proofs, parity checks
legal/       per-source redistribution licensing register
docs/        agent (MCP) quickstart
```

## The API surface

REST endpoints in `server/api.py`:

| endpoint | what it returns |
|---|---|
| `/datasets` | every dataset with counts, dates and license |
| `/record/{id}`, `/parcel/{id}`, `/context`, `/address` | one record, or everything tied to a parcel or address |
| `/search`, `/entity` | free-text search, and one resolved entity across sources |
| `/entity/{id}/owns` | the parcels an entity owns |

The same queries are exposed as MCP tools in `server/mcp_server.py`, so agents can query it directly.

## Running it

This was extracted from a live deployment, so it assumes infrastructure you will have to provision yourself. Every account-specific identifier has been replaced with a `YOUR_*` placeholder; search for `YOUR_` to find what needs filling in.

What you need:

- Object storage for the lake (the original used Cloudflare R2 with R2 SQL)
- A compute target for the heavy query path (the original used Modal; any container host works)
- Python 3.11+ and Node 18+

The parts that run standalone right now, with no infrastructure at all:

```bash
# person-safety gates
PQ_CLASSIFIER_V2=1 python3 qa/classifier_v2_gate.py
PQ_CLASSIFIER_V2=1 python3 qa/classifier_v2_sql_gate.py
python3 qa/test_withheld_sentinel.py

```

## Keys and credentials

**No keys ship with this repository**, and there is no shared or demo deployment to point at. Copy `.env.example` to `.env` and fill in only what the parts you actually run need. Two categories:

**Upstream data-source keys.** The ingest adapters pull from federal and state APIs (api.data.gov, SAM, USPTO, EIA, FMCSA, Senate LDA, Florida DOR). Those keys are issued to you by the publishing agency, are free, and are rate-limited per key. They are not transferable and are not included here.

**Your own infrastructure.** Object storage and compute for the lake. Yours to provision.


## Engineering notes worth reading

A few lessons from running it are more broadly useful than the incidents that taught them:

- **An upstream failure must never read as "no data."** A 403 from the query engine once collapsed into a clean `200 found:false`, so every record in the table read as absent for weeks and nothing alerted. The fix is that a miss requires **positive proof** (`success === true` AND zero rows), never the absence of a detected error.
- **An empty result is never evidence of absence without a positive control.** Any probe that can return empty needs a companion assertion that the path works at all.
- **A test fixture written by the person fixing a defect is blind to the case they did not model.** Get the adversarial cases from someone who did not write the fix, and mutation-check the old predicate to watch it go red.

### A known sharp edge

The withheld-name sentinel is a literal string, and several SQL expressions in `server/store.py` compare against it by **byte equality**. Within one build the write path and the compare path share the constant, so they agree. Across builds they need not: rows written under one sentinel and read by a build with a different one stop matching, and the affected `CASE` expressions then populate entity linkage for a record whose name is withheld. It fails silently, and the sentinel contains a non-ASCII em dash that an editor or formatter will happily normalize.

`qa/test_withheld_sentinel.py` pins it so that change is loud instead of quiet. It is a guard, not a fix; the durable fix is to stop keying suppression on a display string.

## Status, honestly

This is extracted from a system that ran in production, not a greenfield library. Consequences:

- Some modules reference a specific deployment shape and will need adapting.
- The heavy query path assumed a particular container host.
- Coverage numbers in `COVERAGE.md` describe a past snapshot, not a current live count; `scripts/coverage_report.py` regenerates a fuller report from your own store.
- There is no published dataset. You bring your own sources; the register tells you which ones may be redistributed.

Issues and pull requests are welcome. There is no roadmap commitment.

## License

Apache License 2.0. See `LICENSE`.

Using this to build something that serves personal data about individuals is a choice you make and take responsibility for. The person-safety gate is here because it was judged the right default, and it is only a default.
