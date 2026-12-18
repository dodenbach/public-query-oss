# Lake job spec — one sampled run, four artifacts that gate the entity-resolution tier model

Author: two independent reviewers, 2026-08-26. This is a PROPOSAL for the maintainer (paid Modal + lake read = his
gate). One build-time run over a 10% business-name sample produces four artifacts; (c) and (d) are free
riders on (b)'s join, so it is ONE scan, not four jobs.

## Person-safety is designed IN, not caveated (read first)
The token-frequency table this job builds could ITSELF have been a person-data leak — a DF table over raw
lake names is a persistent name store, and a DF=1 rare token is a re-identification signal about a specific
individual ([[owner_name_linkage_scope]]: no persistent name store). So by design:
- **Tokenize ONLY records the classifier calls BUSINESS.** Filter BEFORE tokenizing. The table is the
  business-name analogue of the PUBLIC census surname lists — aggregate frequency ABOUT business tokens —
  never a private frequency table over live person names.
- **The artifact header states the filter and why**, so no one later "improves coverage" by removing it.
- **Acceptance test proves the filter WORKED, not just intended** (below). The table is not adopted by
  anything until it passes.

## The run — SAMPLE BY ENTITY, not by record (this distinction is load-bearing)
Sampling 10% of records INDEPENDENTLY would decimate the joins: both sides of a cross-dataset strong-id
pair survive at 0.10 x 0.10 = **1%**, so (b) recall_fixture and (c) collision_negatives collapse by two
orders of magnitude and the recall number would measure the SAMPLING, not the resolver (review caught
this — the defect came from applying a token-table sample rate to a join). So:
- **(a)/(b)/(c) — sample by ENTITY:** draw 10% of distinct STRONG-ID VALUES (UEI/EIN/CIK/LEI) and take ALL
  records belonging to them. Joins stay intact within every sampled entity; cross-dataset recurrence
  survives at FULL rate; the cost saving is the same. token_df (a) is derived from this entity-sampled
  population PLUS an independent record-level sample of the non-strong-id business names; state BOTH rates
  in the metadata.
- **(d) disjointness — INDEPENDENT UNIFORM RECORD SAMPLE, never the entity-sample.** An entity-sample is by
  construction enriched in strong-id-bearing records, which is exactly the quantity (d) measures — computing
  (d) on it would quietly CONFIRM our own hypothesis. Uniform record sample only.
- Entropy floor rationale (unchanged): it only needs COMMON tokens accurate; rare tokens land "distinctive"
  regardless of DF=3 vs 11; common frequencies converge fast. Full scan only later, IF a pre-registered
  trigger fires (see falsifiers), with evidence.
- **Canary:** emit the first few thousand `token_df` rows EARLY so review loads them into the harness
  while the rest runs — schema mismatch (and missing reproducibility metadata) is caught at row ~3,000, not
  after paying for the whole scan.

## Tokenizer consistency (do not "simplify" this back)
token_df MUST be tokenized with the resolver's own normalizer (`ingest/entity_resolve.py::norm_name`,
mirrored as the `nname` SQL macro), NOT the production `entkey` macro. entkey strips only the FIRST
punctuation occurrence (leaks 'L.L.C.' fragments) and normalizes to a different space. The entropy floor
has to be measured in the SAME space the matching happens in, or the IDF you look up is not the IDF of the
token you matched on — the self-reference class one level down. Verified: nname('GREYSTAR MANAGEMENT,
L.L.C.') = 'GREYSTAR MANAGEMENT', nname('SMITH & WESSON CORP.') = 'SMITH AND WESSON'.

## Independent verification without R2 access
review's machine has NO R2 read (creds live in the Modal secret). So the job also emits
**_accept_input.json** — the exact slice their pre-registered gate consumes: `rare_tail` (all tokens df
1..3), `head` (top-1000 by df), `totals` (n_tokens, total_docs, df_histogram) — written to R2 AND printed
to stdout as `ACCEPT-INPUT-JSON:` so it reaches them via the terminal. They compute the person-token rates
themselves, against their own census lists, with thresholds pre-registered before the data existed; the job
only picks the slice, and that pick is mechanically defined by their spec (df 1..3, top 1000), auditable via
the df_histogram. This preserves independence: I never run their gate and report it. (Durable fix, the maintainer's
call: a read-only R2 credential on the machine — reads are already in-scope.)

## Four artifacts (schemas pinned — one run must suffice)
- **(a) token_df.parquet** — `token, df, total_docs` + header metadata. The global entropy floor. The SAME
  table is used at generation AND at scoring, or we reintroduce the self-reference this fixes.
- **(b) recall_fixture.parquet** — `record_id, dataset, strong_id_kind, strong_id_value, entity_name,
  address` for entities whose strong id RECURS ACROSS datasets (sam_entity / usaspending / 990). Cross-
  dataset only; within-dataset recurrence flatters the number.
- **(c) collision_negatives.parquet** — pairs with HIGH name similarity but CONFLICTING strong ids of the
  same kind. The true-negative harvest; falls out of (b)'s join. Makes calibration measurable at all.
- **(d) disjointness.csv** — per dataset: `n_records, pct_with_strong_id, pct_with_address, pct_with_both`.

## Reproducibility metadata (three fields that save a second paid run)
Record in every artifact's metadata: **lake snapshot id/date, sample RANDOM SEED, classifier version used
for the business filter, exact token normalizer version.** Without seed + classifier version we cannot tell
a later difference from a data change vs a sampling difference vs a code change — and that ambiguity is what
forces buying the run twice.

## What each artifact UNBLOCKS
- (a) → the entropy floor; kills the local-IDF false-bridge class (GREYSTAR GLOBAL ↔ CUSHMAN GLOBAL).
- (b) → real name-bridge RECALL, measurable for the first time.
- (c) → attachment CALIBRATION against real negatives (today: unmeasurable, shipped uncalibrated).
- (d) → settles whether the tier model's PREMISE (disjoint populations → name-bridge is the center) is true.

## Pre-registered FALSIFIERS — what would make us change course (write before the numbers, per review)
Every criterion below can come back and tell us we were WRONG. Pre-registering removes the temptation to
explain a bad result away.
- **Disjointness:** if `pct_with_both` is materially non-trivial across the big datasets → the name-bridge
  is NOT the center of the moat; T1 name+address covers more than assumed → REDIRECT effort to T1 coverage.
- **Recall:** if the name-bridge recovers only a small fraction of known cross-dataset strong-id recurrences
  even WITH the global table → name-based linkage is not the mechanism → the answer is ingesting more strong
  ids / more corroborating dimensions, NOT tuning similarity thresholds.
- **Calibration:** if confidence cannot separate collision_negatives from true attachments → REMOVE the
  confidence field from the entity view (a number people will filter on is worse than no number), don't ship
  it uncalibrated-but-present.
- **Entropy floor:** if the SAMPLED table does not change the GREYSTAR/CUSHMAN false-bridge outcome →
  sampling was too coarse → that is the pre-registered trigger for the full scan, with evidence.

## Acceptance test (review runs it before the table is used by anything) — PRE-REGISTERED THRESHOLD
Verify-the-property, not trust-the-flag. Bar fixed BEFORE the data exists (2026-08-26):
- person-token rate = fraction of tokens appearing in `_SURNAMES_COMMON` or `_GIVEN_CLEAN` (server/store.py).
- Compute it for the RARE tail (DF 1..3) and for the HEAD (top 1,000 tokens by DF).
- **REJECT if `rare_tail_rate > 3.0 x head_rate`, OR if `rare_tail_rate > 0.40` absolute.**
Rationale (so the threshold is not arbitrary): legitimate business names DO contain surnames (SMITH
PLUMBING), but those tokens RECUR and land in the HEAD. A person-name leak produces many near-unique
surnames concentrated in the RARE tail. The ratio self-normalises against legitimate surname usage; the
absolute ceiling catches the case where head and tail are both contaminated. Either condition fires =
reject and do not adopt.

## Cost / dry-run first (minimise-Modal, price-before-committing)
Precise Modal cost can't be asserted without measuring throughput, so DON'T guess — CALIBRATE it. The job
takes a `--sample-rate`; run a **tiny dry-run first (~0.5% entity-sample)** that exercises the FULL pipeline
and emits the canary rows + metadata. That dry-run (a) validates schemas/metadata cheaply, (b) MEASURES
actual wall-clock and container cost, so the 10% run is quoted with a real number, not a guess. Expected
shape: a mid-size container (est. 8-16 CPU / 32-64GB) reading the strong-id subset + sampled business names
from R2 + the sam/usaspending/990 join; the dry-run's measured rate × 20 gives the 10% figure and × (full
strong-id count / sampled) gives the full-scan fallback figure. Both go in front of the maintainer before the 10% run
if he wants the number; he pre-approved the plan, so the dry-run proceeds and the measured cost is reported.

## Cost / ask
One paid Modal run over a 10% business-name sample of the lake + the sam/usaspending/990 strong-id join.
Deliberately sampled to keep it cheap. The resolver (`ingest/entity_resolve.py`) is ready to consume
`token_df` as the entropy floor and run at scale; it needs the lake read + this table as input.
