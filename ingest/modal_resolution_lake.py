"""Entity-resolution lake job — sampled scan, four artifacts that gate the tier model.
Spec: qa/resolution/lake_job_spec.md (two independent reviewers, 2026-08-26; the maintainer approved the plan).

PERSON-SAFETY IS DESIGNED IN, and the token table's inclusion bar is STRICTER than the serve mask's
(review ruling 2026-08-26): an entity can be safe to DISPLAY (a public legal entity on a property
roll) but unsafe to TOKENIZE (tokenizing 'SMITH FAMILY REVOCABLE TRUST' extracts SMITH as a name-frequency
artifact). So token_df is built with THREE guards, none of which is the crude classifier alone:
  1. HYBRID DF: any token in the public census lists (_SURNAMES_COMMON 7500 / _GIVEN_CLEAN 4992) is
     EXCLUDED from the lake table — its IDF comes from the PUBLIC census frequency at generation instead.
     The lake artifact then carries ZERO lake-derived person-name statistics BY CONSTRUCTION; a census-name
     token appearing in it is a hard bug, not a judgement call. (Dropping name tokens entirely would make
     SMITH maximally-distinctive and bridge SMITH PLUMBING<->SMITH ROOFING — the hybrid keeps the frequency.)
  2. PERSON-VEHICLE patterns (FAMILY/REVOCABLE/LIVING/... TRUST, ESTATE OF, LIFE ESTATE) are individuals'
     estate vehicles wearing institutional words — excluded from TOKENIZATION (not from serving), so the
     rare surname the census lists cannot route never tokenizes.
  3. Affirmative biz-vocab pre-filter (coarse; necessary not sufficient — it passes trusts, hence 1+2).

STRONG-IDs come from the CANONICAL_MAP (canonical_entity_id='UEI:...'/'EIN:...'/'CIK:...'/'LEI:...'),
NOT attributes — the first dry-run proved attributes don't carry them (sid=0 everywhere).

DRY-RUN reads a FIXED set of datasets FULLY (records + their canonical_map, so the join aligns — sampling
records and canonical_map independently would decimate the join). Full run: dry_datasets='' = all datasets.
"""
import modal, os, json, hashlib

HERE = os.environ.get("PQ_SERVER_DIR", "server")
app = modal.App("pq-resolution-lake")
R2 = modal.Secret.from_name("r2-credentials")
img = (modal.Image.debian_slim().pip_install("duckdb==1.1.3", "boto3")
       .add_local_file(f"{HERE}/census_surnames_common_v1.json", "/root/surnames.json", copy=True)
       .add_local_file(f"{HERE}/census_given_names_v1.json", "/root/given.json", copy=True)
       # store.py = the SINGLE SOURCE of the v2 person/biz classifier (store._MACROS); imported, never copied, so the
       # resolution person gate can't fork from serve's. store reads these two census JSONs at import under their
       # canonical names in its own dir (/root), and they are baked into store._MACROS's _V2_SQL arrays.
       .add_local_file(f"{HERE}/store.py", "/root/store.py", copy=True)
       .add_local_file(f"{HERE}/census_given_names_v1.json", "/root/census_given_names_v1.json", copy=True)
       .add_local_file(f"{HERE}/census_surnames_common_v1.json", "/root/census_surnames_common_v1.json", copy=True))

BUCKET = "YOUR-R2-BUCKET"
REC_ALL = f"s3://{BUCKET}/pubquery/served_p/records/*/*.parquet"
CMAP_ALL = f"s3://{BUCKET}/pubquery/served_p/canonical_map/*/*.parquet"
CLASSIFIER_VERSION = ("biz-vocab-affirmative-v1 + census-hybrid-exclusion + person-vehicle FAIL-CLOSED v4 "
    "(2026-08-27): institutional whitelist DELETED. ANY name carrying trust/estate vocabulary "
    "(TRUSTS?/TRUSTEES?/TRS|TRUS|TRU|TR|PTRN/ESTATE OF/LIFE ESTATE/ET AL/ET UX) is a person vehicle with NO "
    "institutional rescue — the whitelist matched a term ANYWHERE and licensed the whole name (incl. a "
    "surname), a SCOPE defect no vocabulary curation closes (BANK->MUNICIPAL->CHURCH/UNIVERSITY each reopened "
    "it). is_person_vehicle_wl (frozen v6 whitelist rule) + is_person_vehicle_prev retained ONLY to MEASURE the "
    "recall cost of the delete; drop them with WHITELIST_TERMS/WL_RE/STREET_SUF after sign-off. A [rule-hash] "
    "of the assembled MACROS is appended at module load (below) so a macro edit that skips this prose still "
    "changes the version — the fix for the twice-seen unbumped-version defect (NORMALIZER_VERSION, then this)")
# v4 (2026-08-26): UNICODE-AWARE. The 10% run exposed leak_punct_only=100 from Unicode punctuation the ASCII
# [[:punct:]] never touched — curly apostrophes (O'HARA), curly quotes ("FANNIE MAE"), NBSP, guillemets, from
# Word/Excel exports + international filings. This is the FOURTH normalizer change, so per review it is now
# a WHITELIST character class (define what's ALLOWED, strip the rest) so the next unanticipated character is
# closed by construction: keep Unicode letter/number/space, strip everything else.
# v5 (2026-08-27): SUBCATEGORY NARROWING. The v4 run leaked leak_punct_only=1 on 'SCHMID³' — a superscript
# three (\p{No}) rode through because \p{N} is THREE subcategories (Nd decimal, Nl letter-number, No other)
# and we wanted only ONE. Then the census audit's ASCII strip removed it, false-matching census SCHMID: a
# decorative Unicode numeral had SMUGGLED a surname past the person-name filter. review tested the whole
# CLASS not the reported char and found the same evasion via \p{Nl} (SCHMIDⅠ), and — the one my \p{N}->\p{Nd}
# fix would have MISSED — via \p{Lm} MODIFIER LETTERS (SCHMIDᵀ), which live in \p{L} not \p{N}. So the fix
# narrows BOTH classes to their content subcategories, ONCE, by reading the class definition instead of
# discovering evaders one round at a time: keep Lu/Ll/Lt/Lo (real letters) + Nd (decimal digits) + space.
# Dropped: Lm (modifier letters), Nl (roman-numeral chars), No (super/subscripts, circled numbers) — all
# typography that can hide a name behind it. Decimal digits ARE content (3M, 7-ELEVEN, MACY5) so Nd stays.
# This is review's answer to the pre-registered STOP: yes nname should own this (normalizing away typography
# IS its job, and this is not another enumerated punctuation patch) — the lesson is to enumerate subcategories
# now, not evaders later. SQL uses \p{Lu}\p{Ll}\p{Lt}\p{Lo}\p{Nd} (RE2 supports the 2-letter category codes);
# the Python twin CANNOT use \p{...} (re rejects it — the engine trap) so it keeps a char iff
# unicodedata.category(ch) in {Lu,Ll,Lt,Lo,Nd}, the exact subcategory twin. Verified 0-divergence across
# both engines over a battery covering every kept AND dropped subcategory (see the twin test). Diacritics are
# KEPT here (CAFÉ->CAFÉ, É is Lu/Ll); the accent FOLD happens at the census anti-join, not in nname.
# NFC PRE-NORMALIZATION (2026-08-27, same v5 batch): a combining mark is category Mn, NOT in the
# keep-class, so an NFD-decomposed accent becomes a SPACE and SPLITS the token (NFD MUÑOZ -> 'MUN OZ'), and
# then censusfold sees MUN/OZ (neither folds to MUNOZ) so an NFD-encoded person EVADES the census exclusion we
# just fixed for JOSÉ. Fix: nfc_normalize() BEFORE the keep-class strip (SQL nfc_normalize; Python
# unicodedata.normalize('NFC',...)), so NFD and NFC of the same name compose to identical tokens. macOS emits
# NFD and public feeds pass it through, so the run also counts entity_name != nfc_normalize(entity_name) to
# make the class size a measurement not an assumption.
NORMALIZER_VERSION = "nname v5 (twin norm_name; NFC pre-normalize + keep-class \\p{Lu}\\p{Ll}\\p{Lt}\\p{Lo}\\p{Nd}+space, subcategory-narrowed from v4 \\p{L}\\p{N}; keeps diacritics); base() for address"

# Commercial-trust whitelist, SINGLE SOURCE OF TRUTH (review #3: two hand-maintained copies of a safety
# list drift). The is_person_vehicle macro AND the stratum-A probe BOTH interpolate WL_RE (via __WL__), so
# they cannot disagree.
#
# REBUILT from the INPUT DOMAIN, 2026-08-26 (review), after the n=400 probe proved the old whitelist
# leaking: stratum A came back ~95% person vehicles, rescued overwhelmingly by REALTY / NOMINEE / INVESTMENT,
# and the Gate C rare tail carried the exact census-invisible surnames it predicted (FAFEL, FIDDES, LEKA,
# PESUT, ODONOGHUE, PECKER). The rule now: KEEP ONLY words a private individual's estate vehicle cannot
# plausibly wear. Everything an individual CAN wear is removed, even words that "sound" institutional:
#   - CHARITABLE: a charitable REMAINDER trust is a classic PERSONAL estate instrument -> removed.
#   - FOUNDATION, TITLE: title-holding trust is a standard personal device -> removed.
#   - LAND: removed; real institutions recovered by the PHRASES 'COMMUNITY LAND' / 'CONSERVATION LAND'.
#     Accepted cost, signed off: LEE LAND TRUST fails closed (LEE is a MA town AND a surname; the name
#     alone cannot distinguish them, so we exclude).
#   - INDENTURE: REMOVED (confirming run) — 'INDENTURE OF TRUST OF <person>' is a PERSONAL
#     instrument and was rescuing surname leaks (LAPRISE, HAVICAN).
#   - BANK: REMOVED (2026-08-27, reversing their own v5 ruling to KEEP it). The whitelist semantic
#     is "this term identifies the trust's OWNER as an INSTITUTION" — UNIVERSITY/HOSPITAL/CHURCH/CITY OF appear
#     as the PRINCIPAL. A BANK routinely appears as the AGENT: trustee for a PRIVATE INDIVIDUAL. So BANK fails
#     the list's own semantic, the REALTY defect on a KEPT term. The v4 KRUEL forensic proved it LIVE (KRUEL,
#     a census-invisible surname, reached token_df df=2 via 'KRUEL'S TRUST - WEST SUB BANK TR'), and the two
#     inverted-name/possessive markers below caught only 2 of >=7 bank-as-trustee shapes ('JOHN SMITH TRUST,
#     FIRST BANK TRUSTEE' / 'BANK OF AMERICA N TR PELTON TRUST' still leaked) — a blacklist patch on a term that
#     does not mean what the list requires. Measured, not asserted: bank BRAND tokens SURVIVE removal because
#     banks appear overwhelmingly in records with NO trust word (DEUTSCHE BANK AG, WACHOVIA BANK NA, FDIC
#     27,836 + fdic_branch 10,000); the loss is confined to names carrying BOTH a bank name AND a trust word
#     (bank-trust-company names lose tokens — coverage, not safety, the correct direction). Concentrated in the
#     Illinois land trust: STRATUM-A-COVERAGE showed recorder:il_ptax (26,948) + recorder:cook_sales (11,912)
#     = 83% of the top-7 rescued rows, that state's classic '<BANK> TRUST <number>' personal property vehicle.
WHITELIST_TERMS = ["PENSION", "UNIVERSITY", "COLLEGE", "SCHOOL", "HOSPITAL", "CHURCH",
    "MUNICIPAL", "CITY OF", "TOWN OF", "COMMUNITY LAND", "CONSERVATION LAND"]
WL_RE = "|".join(WHITELIST_TERMS)

# STREET-SUFFIX GUARD (confirming run): CHURCH/SCHOOL/COLLEGE/UNIVERSITY/BANK are also common MA
# street names, so '99 SCHOOL ST REALTY TRUST' was rescued by SCHOOL-as-street. A whitelist term counts as
# institutional ONLY when it is NOT immediately followed by a street suffix. review wrote this as a
# negative lookahead; DuckDB's RE2 engine has NO lookahead (verified: '(?!' is rejected), so the macro uses
# the RE2-equivalent STRIP-THEN-MATCH: delete every 'WL <suffix>' occurrence, then test for a surviving WL
# term. Verified identical to the lookahead on review's 22 cases.
STREET_SUF = "ST|STREET|AVE|AVENUE|DR|DRIVE|RD|ROAD|LN|LANE|PL|PLACE|CT|COURT|WAY|TER|TERRACE|BLVD|HWY|SQ|CIR"

# FROZEN pre-patch whitelist — retained ONLY so the confirming run can measure "records NEWLY excluded"
# (person-vehicle under the NEW rule but not the OLD) via is_person_vehicle_prev. Delete both after sign-off.
WHITELIST_TERMS_PREV = ["REALTY", "NOMINEE", "INVESTMENT", "PROPERTY", "PROPERTIES", "HOLDINGS", "CAPITAL",
    "BUSINESS", "COMMERCIAL", "LAND", "DEVELOPMENT", "MANAGEMENT", "PENSION", "CHARITABLE", "FOUNDATION",
    "BANK", "TITLE", "INDENTURE", "UNIVERSITY", "COLLEGE", "SCHOOL", "HOSPITAL", "CHURCH", "MUNICIPAL",
    "CITY OF", "TOWN OF"]
WL_PREV_RE = "|".join(WHITELIST_TERMS_PREV)

# ===== MACROS, split by ARTIFACT for artifact-scoped fingerprints (2026-08-28) =====
# The pre-split combined hash over MACROS+BIZ_RE+PERSON_VEHICLE stamped the NAME artifact token_df with the
# ADDRESS macros too, so a base() change invalidated token_df's identity though it cannot touch its content.
# Split into NAME_MACROS (produce token_df) and ADDR_MACROS (produce address keys); each artifact carries the
# hash of ONLY its own inputs. Comment-free by construction: explanatory prose lives in Python comments here,
# never inside the hashed r-strings, so a comment edit cannot move a fingerprint. See notes/"Entity Resolution
# Architecture (the moat)" for the per-macro rationale that used to live inline.
NAME_MACROS = r"""
CREATE OR REPLACE MACRO nname(x) AS trim(regexp_replace(regexp_replace(regexp_replace(
    nfc_normalize(regexp_replace(upper(x), '&',' AND ','g')), '[^\p{Lu}\p{Ll}\p{Lt}\p{Lo}\p{Nd} ]',' ','g'),
    '\b(L L C|LLC|LLLP|LLP|LP|INCORPORATED|INC|CORPORATION|CORP|CO|LIMITED|LTD|PLLC|PLC|PC|GMBH|REIT|PTE|PVT|SCSP|NA)\b',' ','g'),
    '\s+',' ','g'));
CREATE OR REPLACE MACRO censusfold(x) AS strip_accents(
  replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(
  upper(x),'ß','SS'),'ẞ','SS'),'Ø','O'),'ø','O'),'Ł','L'),'ł','L'),'Æ','AE'),'æ','AE'),'Đ','D'),'đ','D'),'Þ','TH'),'þ','TH'),'Ð','D'),'ð','D'));
"""
# ADDR_MACROS: base() UPGRADED to the interim twin canonical, byte-parity 0/684k with ingest/entity_resolve.py
# norm_addr2 (full suffix set + C/O strip + suite/FL-floor strip + KEEP city/state + drop zip). BRIDGE, not a
# permanent design: a regex approximating what the OpenAddresses gazetteer (components + POINT geocode) will do
# properly at 1c. Uses upper() (the one DuckDB-version-sensitive op; the Python twin pins it via _simple_upper)
# and ASCII-pinned whitespace/[0-9]. Self-contained: does NOT call collapse/stdsuf.
ADDR_MACROS = r"""
CREATE OR REPLACE MACRO base(x) AS regexp_extract(regexp_replace(regexp_replace(trim(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(upper(x), '[ \t\n\r\f]+', ' ', 'g'), '\bC\s*/\s*O\b[^0-9]*', '', 'g'), '\b[0-9]+(ST|ND|RD|TH)[ ]+(FLOOR|FL)\b', ' ', 'g'), '\b(SUITE|STE|FLOOR|UNIT|APT|APARTMENT|ROOM|RM|BLDG|BUILDING)\b[ #]*([A-Z0-9\-]*[0-9][A-Z0-9\-]*|[A-Z][ ]|[A-Z]$)?', '', 'g'), '#\s*[A-Z0-9\-]+', '', 'g'), '[ ][0-9]{5}(-[0-9]{4})?( |$)', ' ', 'g'), '\bFL[ ]+[0-9]{1,3}\b', ' ', 'g'), '\bSTREET\b', 'ST', 'g'), '\bAVENUE\b', 'AVE', 'g'), '\bBOULEVARD\b', 'BLVD', 'g'), '\bDRIVE\b', 'DR', 'g'), '\bROAD\b', 'RD', 'g'), '\bLANE\b', 'LN', 'g'), '\bCOURT\b', 'CT', 'g'), '\bPLACE\b', 'PL', 'g'), '\bTERRACE\b', 'TER', 'g'), '\bCIRCLE\b', 'CIR', 'g'), '\bHIGHWAY\b', 'HWY', 'g'), '\bPARKWAY\b', 'PKWY', 'g'), '\bSQUARE\b', 'SQ', 'g'), '\bTRAIL\b', 'TRL', 'g'), '\bPLAZA\b', 'PLZ', 'g'), '\bCOVE\b', 'CV', 'g'), '\bCROSSING\b', 'XING', 'g'), '\bPOINT\b', 'PT', 'g'), '\bRIDGE\b', 'RDG', 'g'), '\bROUTE\b', 'RTE', 'g'), '\bEXPRESSWAY\b', 'EXPY', 'g'), '\bFREEWAY\b', 'FWY', 'g'), '\bTURNPIKE\b', 'TPKE', 'g'), '\bEXTENSION\b', 'EXT', 'g'), '\bHEIGHTS\b', 'HTS', 'g'), '\bJUNCTION\b', 'JCT', 'g'), '\bLANDING\b', 'LNDG', 'g'), '\bMOUNTAIN\b', 'MTN', 'g'), '[^A-Z0-9 ]', ' ', 'g'), '[ \t\n\r\f]+', ' ', 'g')), '^0( .*)?$', '', 'g'), '^.*\b(UNKNOWN|NONE|NULL|VACANT|NO ADDRESS|NOT AVAILABLE|TBD|UNDECLARED)\b.*$', '', 'g'), '^([0-9].*|(?:ONE|TWO|THREE|FOUR|FIVE|SIX|SEVEN|EIGHT|NINE|TEN)\b.*|.*\b(?:ST|AVE|BLVD|DR|RD|LN|CT|PL|TER|CIR|HWY|PKWY|SQ|TRL|PLZ|CV|XING|PT|RDG|RTE|EXPY|FWY|TPKE|EXT|HTS|JCT|LNDG|MTN|WAY|AV)\b.*)$', 1);
"""
# LEGACY / FROZEN — NOT in any fingerprint. is_person_vehicle_wl/_prev produce the recall-cost DIFF, NOT token_df,
# so they were never inputs to it (review verified every call site: 366/403/1165 measurement-only, the bizrecs
# build references is_person_vehicle only). Excluding them means the eventual physical deletion of this block is a
# ZERO-hash-transition change. collapse/stdsuf kept as legacy (the new base() no longer uses them). DELETE this
# whole block + WHITELIST_TERMS(_PREV)/WL_RE/STREET_SUF + the ~100 lines of wl/prev measurement code after the
# recall-cost measurements are retired; the fingerprints will not move.
LEGACY_MACROS = r"""
CREATE OR REPLACE MACRO collapse(x) AS regexp_replace(upper(trim(x)),'\s+',' ','g');
CREATE OR REPLACE MACRO stdsuf(x) AS regexp_replace(regexp_replace(regexp_replace(regexp_replace(x,'\bAVENUE\b','AVE'),'\bSTREET\b','ST'),'\bBOULEVARD\b','BLVD'),'\bDRIVE\b','DR');
CREATE OR REPLACE MACRO is_person_vehicle_wl(x) AS (
  ((regexp_matches(x, '\bTRUSTS?\b') OR regexp_matches(x, '\bTRUSTEES?\b') OR regexp_matches(x, '\b(TRS|TRUS|TRU|TR|PTRN)\b'))
   AND (regexp_matches(x, '\b(FAMILY|REVOCABLE|IRREVOCABLE|LIVING|SURVIVOR|SURVIVORS|MARITAL|BYPASS|CREDIT SHELTER|TESTAMENTARY|I{2,3}|IV|JR|SR|REV|IRREV|LIV)\b')
        OR regexp_matches(x, '^\s*[A-Z][A-Z''\-]+,\s+[A-Z][A-Z''\-]+')
        OR regexp_matches(x, '\b[A-Z][A-Z\-]+''S\s+TRUST\b')
        OR NOT regexp_matches(regexp_replace(x, '\b(PENSION|UNIVERSITY|COLLEGE|SCHOOL|HOSPITAL|CHURCH|MUNICIPAL|CITY OF|TOWN OF|COMMUNITY LAND|CONSERVATION LAND)\s+(ST|STREET|AVE|AVENUE|DR|DRIVE|RD|ROAD|LN|LANE|PL|PLACE|CT|COURT|WAY|TER|TERRACE|BLVD|HWY|SQ|CIR)\b', '', 'g'), '\b(PENSION|UNIVERSITY|COLLEGE|SCHOOL|HOSPITAL|CHURCH|MUNICIPAL|CITY OF|TOWN OF|COMMUNITY LAND|CONSERVATION LAND)\b')))
  OR regexp_matches(x, '\bESTATE OF\b|\bLIFE ESTATE\b|\bET AL\b|\bET UX\b')
);
CREATE OR REPLACE MACRO is_person_vehicle_prev(x) AS (
  ((regexp_matches(x, '\bTRUSTS?\b') OR regexp_matches(x, '\bTRUSTEES?\b'))
   AND (regexp_matches(x, '\b(FAMILY|REVOCABLE|IRREVOCABLE|LIVING|SURVIVOR|SURVIVORS|MARITAL|BYPASS|CREDIT SHELTER|TESTAMENTARY)\b')
        OR NOT regexp_matches(x, '\b(REALTY|NOMINEE|INVESTMENT|PROPERTY|PROPERTIES|HOLDINGS|CAPITAL|BUSINESS|COMMERCIAL|LAND|DEVELOPMENT|MANAGEMENT|PENSION|CHARITABLE|FOUNDATION|BANK|TITLE|INDENTURE|UNIVERSITY|COLLEGE|SCHOOL|HOSPITAL|CHURCH|MUNICIPAL|CITY OF|TOWN OF)\b')))
  OR regexp_matches(x, '\bESTATE OF\b|\bLIFE ESTATE\b|\bET AL\b|\bET UX\b')
);
"""
MACROS = NAME_MACROS + ADDR_MACROS + LEGACY_MACROS   # runtime: every macro executed, measurement code intact
# NOTE: NAME_RULE_HASH is computed BELOW, after BIZ_RE and PERSON_VEHICLE, so it folds them in (BIZ_RE is the gate
# that decides which records tokenize at all -> it MUST be inside token_df's fingerprint). See NAME_RULE_HASH.
BIZ_RE = (r"\b(LLC|L\.?L\.?C|INC|INCORPORATED|CORP|CORPORATION|COMPANY|CO|LP|LLP|LTD|LIMITED|PLC|GMBH|AG|"
          r"NV|BV|PTY|TRUST|BANK|HOLDINGS?|GROUP|PARTNERS?|LABORATORIES|TECHNOLOGIES|SYSTEMS|"
          r"PHARMACEUTICALS?|INDUSTRIES|MANUFACTURING|MOTORS?|ENERGY|SOLUTIONS|UNIVERSITY|INSTITUTE|"
          r"FOUNDATION|ASSOCIATES|SERVICES|ENTERPRISES|REALTY|PROPERTIES|MANAGEMENT|DEVELOPMENT)\b")
# person estate vehicles wearing institutional words — safe to SERVE, unsafe to TOKENIZE
PERSON_VEHICLE = (r"\b(FAMILY|REVOCABLE|LIVING|IRREVOCABLE|SURVIVOR|SURVIVORS|MARITAL|BYPASS|CREDIT SHELTER|"
                  r"TESTAMENTARY)\b.{0,40}\bTRUST\b|\bTRUST\b.{0,40}\b(FAMILY|REVOCABLE|LIVING|IRREVOCABLE|"
                  r"SURVIVOR|MARITAL|BYPASS)\b|\bESTATE OF\b|\bLIFE ESTATE\b|\bLIV(ING)? TR\b|\bREV(OCABLE)? TR\b|"
                  r"\bTRUSTEE\b|\bET AL\b|\bET UX\b")
# DERIVED VERSION FINGERPRINT (2026-08-27; folded to cover BIZ_RE per review, same day). The
# version STRINGS above are hand-written prose and have drifted from the code TWICE (NORMALIZER_VERSION unbumped
# after the keep-class change; CLASSIFIER_VERSION left describing the v6 whitelist after the fail-closed delete).
# The durable fix is to DERIVE, not write: hash the WHOLE classifier surface and append 12 hex to BOTH version
# fields at module load, so any rule edit changes the hash even if the prose is forgotten and an artifact can
# never again claim it was produced by a rule other than the one that ran.
# WHAT IS IN THE HASH, and why each MUST be:
#   MACROS         — computed AFTER the __WL__/__SUF__/__WLPREV__ interpolation, so it covers whitelist CONTENT,
#                    not just the template (nname + censusfold + is_person_vehicle + the frozen measure macros).
#   BIZ_RE         — the gate that decides which records enter bizrecs AT ALL; the queued PC/PLLC edit changes
#                    the tokenized (person-adjacent) population, so it MUST move the fingerprint.
#   PERSON_VEHICLE — the serve-path person-vehicle regex; folded for the same reason.
# NOT hashed: the census lists (surnames.json/given.json) — a list change is already carried by the separate
# census_tokens_excluded=|union| meta count, which moves when the list moves, so the count is the fingerprint there.
# ARTIFACT-SCOPED FINGERPRINTS (2026-08-28; split from the pre-split combined hash 80d00ddd3021).
NAME_RULE_HASH = hashlib.sha1("\n".join([NAME_MACROS, BIZ_RE, PERSON_VEHICLE]).encode("utf-8")).hexdigest()[:12]
ADDR_RULE_HASH = hashlib.sha1(ADDR_MACROS.encode("utf-8")).hexdigest()[:12]
# MECHANICAL enforcement of the frozen-macro exclusion (review): the fingerprint scoping is only valid if the
# token_df build never calls a frozen macro. Assert it here so a future wiring of wl/prev into the artifact path
# STOPS the build instead of silently producing a table whose hash does not cover its own inputs. A convention in
# a comment is exactly the unenforced-load-bearing-decision defect we keep finding.
assert "is_person_vehicle_wl" not in NAME_MACROS and "is_person_vehicle_prev" not in NAME_MACROS, \
    "frozen measurement macros leaked into NAME_MACROS -> NAME_RULE_HASH would not cover token_df's true inputs"
# LINEAGE: the LIVE token_df at staging/resolution carries the pre-split combined hash 80d00ddd3021. The new scheme
# cannot reproduce that value (address macros no longer in scope), but the NAME RULE that produced it is
# byte-identical across the transition (qa/resolution/test_name_side_identity asserts the macro OUTPUT is
# unchanged). So: 80d00ddd3021 (pre-split, on the live token_df)  ==same name rule==  NAME_RULE_HASH (post-split).
CLASSIFIER_VERSION = f"{CLASSIFIER_VERSION} [name-rule-hash {NAME_RULE_HASH}]"
NORMALIZER_VERSION = f"{NORMALIZER_VERSION} [name-rule-hash {NAME_RULE_HASH}] [addr-rule-hash {ADDR_RULE_HASH}]"


def _census_tokens():
    surn = set(k.upper() for k in json.load(open("/root/surnames.json")).get("surnames", {}).keys())
    givn = set(n["name"].upper() for n in json.load(open("/root/given.json")).get("names", [])
               if n.get("collision") is None and (n.get("freq_pct") or 0) >= 0.001)
    return surn | givn


@app.function(image=img, secrets=[R2], timeout=5400, cpu=16.0, memory=65536)
def run(sample_rate: float = 0.10, seed: int = 1, dry_datasets: str = "",
        out_prefix: str = "staging/resolution_quarantine"):
    # QUARANTINE WRITE (2026-08-26): the default prefix is a QUARANTINE, NOT the adoption path.
    # The build must write token_df to compute the gate on it, but the write itself puts names into a
    # persistent artifact before the gate is classified — so if the rule leaks on an untested state, the
    # remedy is DELETION of this prefix, not mere non-promotion (owner-name-linkage-scope: no persistent name
    # store). Pre-committed policy, in the run scripts: gate FAIL -> delete quarantine; gate PASS (review
    # signs the output gate) -> promote to the adoption prefix. Decide the remedy before looking at a result.
    import duckdb, datetime, time, boto3
    t0 = time.time()
    snapshot = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    thr = int(sample_rate * 1_000_000)
    person_tokens = _census_tokens()
    meta = {"snapshot": snapshot, "seed": seed, "entity_sample_rate": sample_rate,
            "record_sample_rate": sample_rate, "classifier_version": CLASSIFIER_VERSION,
            "normalizer_version": NORMALIZER_VERSION, "records_glob": REC_ALL,
            "census_tokens_excluded": len(person_tokens),
            "business_filter": "biz-vocab + census-hybrid exclusion + person-vehicle patterns"}

    c = duckdb.connect()
    c.execute("INSTALL httpfs; LOAD httpfs;")
    c.execute(f"SET s3_endpoint='{os.environ['R2_ENDPOINT'].replace('https://','')}';")
    c.execute(f"SET s3_access_key_id='{os.environ['R2_ACCESS_KEY_ID']}';")
    c.execute(f"SET s3_secret_access_key='{os.environ['R2_SECRET_ACCESS_KEY']}';")
    c.execute("SET s3_url_style='path'; SET s3_use_ssl=true;")
    c.execute(MACROS)
    c.execute(f"CREATE MACRO samp(k, thr) AS (hash(concat({seed}, '|', k)) % 1000000) < thr;")
    def qrows(sql):
        cur = c.execute(sql); cols = [d[0] for d in cur.description]
        return [dict(zip(cols, r)) for r in cur.fetchall()]
    # census person-name tokens -> table for the hybrid anti-join (NO lake person stats by construction)
    c.execute("CREATE TEMP TABLE census_names(token VARCHAR)")
    c.executemany("INSERT INTO census_names VALUES (?)", [(t,) for t in person_tokens])

    # dataset-aligned scoping: dry-run reads a fixed set of datasets FULLY (records + canonical_map),
    # so the strong-id join aligns; full run reads all.
    dsets = [d.strip() for d in dry_datasets.split(",") if d.strip()]
    # sidmap ALWAYS reads the full canonical_map glob (it joins by record_id, and a scoped dataset may have NO
    # canonical_map partition -> a scoped cmap path errors "no files match"; the full glob is small and correct).
    cmap_src = f"read_parquet('{CMAP_ALL}', hive_partitioning=1, union_by_name=1)"
    if dsets:
        enc = lambda d: d.replace(":", "%3A")
        rec_src = "read_parquet([" + ",".join(
            f"'s3://{BUCKET}/pubquery/served_p/records/dataset={enc(d)}/*.parquet'" for d in dsets) + "], union_by_name=1)"
    else:
        rec_src = f"read_parquet('{REC_ALL}', union_by_name=1)"
        cmap_src = f"read_parquet('{CMAP_ALL}', hive_partitioning=1, union_by_name=1)"
    meta["dry_datasets"] = dsets or "ALL"

    # strong-id spine from canonical_map (NOT attributes)
    c.execute(f"""CREATE TEMP TABLE sidmap AS
      SELECT record_id, canonical_entity_id AS sid FROM {cmap_src}
      WHERE regexp_matches(canonical_entity_id, '^(UEI|EIN|CIK|LEI|DUNS):')""")
    c.execute(f"""CREATE TEMP TABLE recs AS
      SELECT r.record_id, r.dataset, r.entity_name, nname(r.entity_name) AS nn,
             base(r.address) AS ab, s.sid AS sid, r.address
      FROM {rec_src} r LEFT JOIN sidmap s USING (record_id)
      WHERE r.entity_name IS NOT NULL AND r.entity_name <> ''""")
    meta["records_scanned"] = c.execute("SELECT count(*) FROM recs").fetchone()[0]
    meta["strong_id_records"] = c.execute("SELECT count(*) FROM recs WHERE sid IS NOT NULL").fetchone()[0]
    # NFD-CLASS SIZE (2026-08-27): count records whose entity_name is not already NFC, i.e. the
    # population the nfc_normalize() fix acts on. Makes the decomposed-Unicode class a MEASUREMENT: 0 => the
    # class was theoretical and we say so with data; >0 => the fix closed a live evasion path just in time.
    meta["nfd_records"] = c.execute(
        "SELECT count(*) FROM recs WHERE entity_name <> nfc_normalize(entity_name)").fetchone()[0]
    print(f"NFD-CLASS: {meta['nfd_records']} of {meta['records_scanned']} scanned records are non-NFC "
          f"(the decomposed-Unicode population the NFC fix normalizes)")

    # (d) DISJOINTNESS — uniform record sample
    c.execute(f"""CREATE TEMP TABLE dj AS
      SELECT dataset, count(*) AS n_records,
             avg((sid IS NOT NULL)::INT) AS pct_with_strong_id,
             avg((ab IS NOT NULL AND ab<>'')::INT) AS pct_with_address,
             avg((sid IS NOT NULL AND ab IS NOT NULL AND ab<>'')::INT) AS pct_with_both
      FROM recs WHERE samp(record_id, {thr}) GROUP BY dataset ORDER BY n_records DESC""")

    # entity sample + (b) recall + (c) collisions
    c.execute(f"CREATE TEMP TABLE ent AS SELECT * FROM recs WHERE sid IS NOT NULL AND samp(sid, {thr})")
    c.execute("""CREATE TEMP TABLE recall AS
      WITH multi AS (SELECT sid FROM ent GROUP BY sid HAVING count(DISTINCT dataset) > 1)
      SELECT e.record_id, e.dataset, split_part(e.sid,':',1) AS strong_id_kind,
             split_part(e.sid,':',2) AS strong_id_value, e.entity_name, e.address
      FROM ent e JOIN multi USING (sid)""")
    c.execute("""CREATE TEMP TABLE collide AS
      WITH k AS (SELECT nn, split_part(sid,':',1) kind, sid, any_value(entity_name) nm
                 FROM ent WHERE nn<>'' GROUP BY nn, split_part(sid,':',1), sid)
      SELECT a.nn, a.kind, a.sid AS sid_a, a.nm AS name_a, b.sid AS sid_b, b.nm AS name_b
      FROM k a JOIN k b ON a.nn=b.nn AND a.kind=b.kind AND a.sid < b.sid""")

    # (a) TOKEN DF — biz-filter, EXCLUDE person-vehicle names, tokenize, EXCLUDE census-name tokens (hybrid).
    # KEEP entity_name + dataset so the OUTPUT GATE below (review condition #1) can map a token back to
    # the source names it came from, over the SAME full-lake population that was written to token_df.
    _bizrecs_sql = f"""CREATE TEMP TABLE bizrecs AS
      SELECT record_id, dataset, entity_name, nn FROM recs
      WHERE regexp_matches(upper(entity_name), '{BIZ_RE}')
        AND NOT is_person_vehicle(upper(entity_name))
        AND (sid IS NOT NULL AND samp(sid, {thr}) OR samp(record_id, {thr}))"""
    _token_df_sql = """CREATE TEMP TABLE token_df AS
      WITH toks AS (SELECT DISTINCT record_id, t FROM
                      (SELECT record_id, unnest(string_split(nn,' ')) AS t FROM bizrecs) WHERE length(t) > 2)
      -- ACCENT-FOLD the token before the census anti-join (2026-08-26). census_names is ASCII, so
      -- JOSÉ/GARCÍA/MUÑOZ (person names) were EVADING the exclusion while JOSE/GARCIA/MUNOZ were caught —
      -- protection that varied by whether a name carried a diacritic (the _GIVEN_CLEAN fairness failure, a
      -- third mechanism). strip_accents(token) folds the accented spelling so it is excluded too. nname
      -- already removed punctuation, so the fold is the only added step here.
      SELECT t.t AS token, count(DISTINCT t.record_id) AS df,
             (SELECT count(DISTINCT record_id) FROM bizrecs) AS total_docs
      FROM toks t LEFT JOIN census_names c ON c.token = censusfold(t.t)
      WHERE c.token IS NULL
      GROUP BY t.t ORDER BY df DESC"""
    # MECHANICAL frozen-macro exclusion (2026-08-28): token_df's fingerprint is NAME_RULE_HASH, which
    # does NOT cover is_person_vehicle_wl/_prev. That scoping is only valid if the token_df build never CALLS a
    # frozen macro. Enforce it on the actual build SQL so wiring one in later STOPS the build instead of silently
    # producing a table whose hash misses its own inputs. A comment-only convention is the unenforced-load-bearing
    # defect this whole fingerprint exists to prevent.
    for _s in (_bizrecs_sql, _token_df_sql):
        assert "is_person_vehicle_wl" not in _s and "is_person_vehicle_prev" not in _s, \
            "token_df build references a FROZEN measurement macro -> NAME_RULE_HASH would not cover its inputs"
    c.execute(_bizrecs_sql)
    c.execute(_token_df_sql)
    meta["token_df_total_docs"] = c.execute("SELECT any_value(total_docs) FROM token_df").fetchone()[0]
    # WHITELIST RECALL COST (2026-08-27): what deleting the institutional whitelist actually costs.
    # Not record counts — the metric that settled BANK: tokens that VANISH from token_df (df -> 0), produced
    # ONLY by names the whitelist would have rescued. Build the WOULD-BE token_df under the frozen v6 rule
    # is_person_vehicle_wl, census-excluded identically, and diff. Vanished tokens fall in TWO classes for
    # review to separate: real institutional tokens LOST (the recall cost) vs person surnames that were
    # LEAKING and correctly vanish now (KLISKA/SCAVONE-class). Tokens that merely lose df are noise, not counted.
    c.execute(f"""CREATE TEMP TABLE bizrecs_wl AS
      SELECT record_id, nn FROM recs
      WHERE regexp_matches(upper(entity_name), '{BIZ_RE}')
        AND NOT is_person_vehicle_wl(upper(entity_name))
        AND (sid IS NOT NULL AND samp(sid, {thr}) OR samp(record_id, {thr}))""")
    c.execute("""CREATE TEMP TABLE tokwl AS
      WITH toks AS (SELECT DISTINCT record_id, t FROM
                      (SELECT record_id, unnest(string_split(nn,' ')) AS t FROM bizrecs_wl) WHERE length(t) > 2)
      SELECT t.t AS token, count(DISTINCT t.record_id) AS df
      FROM toks t LEFT JOIN census_names c ON c.token = censusfold(t.t)
      WHERE c.token IS NULL GROUP BY t.t""")
    vanished = c.execute("""SELECT w.token, w.df FROM tokwl w
      LEFT JOIN token_df d ON d.token = w.token WHERE d.token IS NULL ORDER BY w.df DESC""").fetchall()
    meta["wl_vanished_tokens"] = len(vanished)
    meta["wl_would_be_tokens"] = c.execute("SELECT count(*) FROM tokwl").fetchone()[0]
    meta["token_df_tokens"] = c.execute("SELECT count(*) FROM token_df").fetchone()[0]
    meta["wl_vanished_sample"] = [{"token": r[0], "df_under_whitelist": r[1]} for r in vanished[:80]]
    print(f"WHITELIST-RECALL-COST: {len(vanished)} tokens VANISH from token_df by deleting the whitelist "
          f"(whitelist would have produced {meta['wl_would_be_tokens']}; fail-closed token_df has "
          f"{meta['token_df_tokens']}). Vanished = institutional tokens LOST + leaked surnames correctly DROPPED.")
    print("WHITELIST-VANISHED-SAMPLE-TOP-DF:", json.dumps(
        [{"token": r[0], "df_under_whitelist": r[1]} for r in vanished[:80]], default=str))
    # (b) DF DELTA on SURVIVING tokens + row-count v7-vs-v6 (2026-08-27): if IDF moves materially
    # across the table it is a resolution-quality change and must be a KNOWN number before adoption, not a
    # surprise found later debugging a bad match. token_df (fail-closed) has fewer rows than tokwl (whitelist).
    dlt = c.execute("""SELECT count(*), coalesce(sum(w.df-d.df),0), coalesce(max(w.df-d.df),0)
      FROM tokwl w JOIN token_df d ON d.token=w.token WHERE w.df > d.df""").fetchone()
    meta["wl_surviving_tokens_losing_df"], meta["wl_total_df_lost"] = dlt[0], dlt[1]
    print(f"WHITELIST-DF-DELTA: token_df rows v7(fail-closed)={meta['token_df_tokens']} vs "
          f"v6-would-be(whitelist)={meta['wl_would_be_tokens']}; {dlt[0]} surviving tokens lose df "
          f"(total df lost {dlt[1]}, max single-token drop {dlt[2]})")
    print("WHITELIST-DF-DELTA-TOP:", json.dumps([{"token": r[0], "df_v6": r[1], "df_v7": r[2]} for r in c.execute(
        "SELECT w.token, w.df, d.df FROM tokwl w JOIN token_df d ON d.token=w.token "
        "WHERE w.df > d.df ORDER BY (w.df-d.df) DESC LIMIT 40").fetchall()], default=str))
    # NEWLY-EXCLUDED by TRIGGER (2026-08-27): the recall-cost records (person-vehicle now, whitelist
    # would have kept), broken down by which fail-closed trigger fired. \bTR\b watched on its OWN line: it is a
    # two-letter abbreviation now with no rescue path, so if TR-ONLY (no full TRUST/TRUSTEE word) drives a large
    # share we are gutting token_df on an abbreviation collision — accepted direction, but not unmeasured.
    c.execute(f"""CREATE TEMP TABLE nx AS SELECT DISTINCT entity_name, upper(entity_name) u FROM recs
      WHERE regexp_matches(upper(entity_name), '{BIZ_RE}')
        AND is_person_vehicle(upper(entity_name)) AND NOT is_person_vehicle_wl(upper(entity_name))""")
    nx_total = c.execute("SELECT count(*) FROM nx").fetchone()[0]
    tb = {k: c.execute(f"SELECT count(*) FROM nx WHERE regexp_matches(u,'{v}')").fetchone()[0] for k, v in
          {"TRUST_word": r"\bTRUSTS?\b", "TRUSTEE": r"\bTRUSTEES?\b",
           "ESTATE_markers": r"\bESTATE OF\b|\bLIFE ESTATE\b|\bET AL\b|\bET UX\b"}.items()}
    tr_only_pred = r"regexp_matches(u,'\b(TRS|TRUS|TRU|TR|PTRN)\b') AND NOT regexp_matches(u,'\bTRUSTS?\b') AND NOT regexp_matches(u,'\bTRUSTEES?\b')"
    tb["TR_abbrev_ONLY"] = c.execute(f"SELECT count(*) FROM nx WHERE {tr_only_pred}").fetchone()[0]
    meta["newly_excluded_vs_v6"] = nx_total
    meta["newly_excluded_by_trigger"] = tb
    meta["newly_excluded_sample"] = [r[0] for r in c.execute(
        f"SELECT entity_name FROM nx ORDER BY hash(concat(entity_name,'|',{seed})) LIMIT 40").fetchall()]
    print(f"NEWLY-EXCLUDED-BY-TRIGGER: total_recall_cost_records={nx_total}", json.dumps(tb))
    print("NEWLY-EXCLUDED-TR-ONLY-SAMPLE:", json.dumps([r[0] for r in c.execute(
        f"SELECT entity_name FROM nx WHERE {tr_only_pred} "
        f"ORDER BY hash(concat(entity_name,'|',{seed})) LIMIT 30").fetchall()], default=str))
    print("NEWLY-EXCLUDED-SAMPLE-ALL:", json.dumps([r[0] for r in c.execute(
        f"SELECT entity_name FROM nx ORDER BY hash(concat(entity_name,'|',{seed})) LIMIT 40").fetchall()], default=str))
    # TWO POSITIVE CONTROLS from THIS run (2026-08-27), both required. A clean provenance under a rule
    # this aggressive is ambiguous — a rule that excluded nearly EVERYTHING also yields spotless provenance — so
    # a positive control in BOTH directions is required (the nulled-not-vanished standard, applied to exclusion).
    # UNDER-EXCLUSION: known person vehicles from the real probes MUST exclude (all values true, else the rule
    # regressed). OVER-EXCLUSION: known non-trust businesses MUST survive the filter AND have tokens present in
    # token_df (else the table was gutted and clean == empty, not clean == safe).
    # BRANCH COVERAGE (2026-08-27): is_person_vehicle is three disjuncts — (1) TRUSTS?/TRUSTEES?,
    # (2) TRS|TRUS|TRU|TR|PTRN abbreviations, (3) ESTATE OF|LIFE ESTATE|ET AL|ET UX. The first five names all
    # carry a full TRUST/TRUSTEE so they only exercise (1); a broken \bET UX\b or an abbreviation word-boundary
    # bug (branch 3/2) would pass the whole battery. So the last three isolate (2) and (3): a bare /TR from the
    # real CRAMM probe, an ESTATE OF, and an ET UX — taking branch coverage from 1/3 to 3/3. NOTE (review):
    # under fail-closed this macro check is a near-tautology for branch (1) — any string with TRUST returns TRUE
    # trivially, so the FIVE TRUST cases are a smoke test, NOT five independent confirmations; the nx sample
    # carries the real load. Branches (2) and (3) stay informative because they test boundaries the deleted
    # whitelist never governed.
    uctl = {n: bool(c.execute("SELECT is_person_vehicle(upper(?))", [n]).fetchone()[0]) for n in [
        "GEZIM DZABIRI/MUNICIPAL TRUST & SAVINGS BANK",
        "JO ANNE CHURCH, TRUSTEE OF THE JO ANNE CHURCH TRUST DATED DECEMBER 13, 2023",
        "SCHOOL STREET REALTY TRUST",
        "MUNICIPAL TRUST AND SAVINGS BANK TRUST 2899",
        "DOUGLAS M. KLISKA, AS CO-TRUSTEE OF THE DOUGLAS M. KLISKA TRUST OF THE CITY OF HIGHLAND PARK",
        "CRAMM, EDWARD RONALD/TR",               # branch (2): bare /TR abbreviation, no full TRUST word (real probe)
        "ESTATE OF HAROLD J MEYER",              # branch (3): ESTATE OF
        "MEYER HAROLD ET UX DOROTHY"]}           # branch (3): ET UX
    print("CONTROL-UNDER-EXCLUSION (ALL must be true; last 3 cover branches 2/3):", json.dumps(uctl))
    octl = {}
    for n, toks in [("KRUEL LONDON INC", ["KRUEL"]), ("DEUTSCHE BANK AG", ["DEUTSCHE", "BANK"]),
                    ("FAMILY DOLLAR STORES INC", ["FAMILY", "DOLLAR"]), ("GREYSTAR MANAGEMENT LLC", ["GREYSTAR"])]:
        octl[n] = {"survives_filter": not bool(c.execute("SELECT is_person_vehicle(upper(?))", [n]).fetchone()[0]),
                   "tokens_in_token_df": {t: c.execute("SELECT count(*) FROM token_df WHERE token = ?", [t]).fetchone()[0] > 0 for t in toks}}
    print("CONTROL-OVER-EXCLUSION (survives true + tokens present):", json.dumps(octl))
    meta["control_under_exclusion"] = uctl
    meta["control_over_exclusion"] = octl
    meta["recall_records"] = c.execute("SELECT count(*) FROM recall").fetchone()[0]
    meta["collision_pairs"] = c.execute("SELECT count(*) FROM collide").fetchone()[0]
    meta["elapsed_s"] = round(time.time() - t0, 1)

    # AUDIT INVARIANT (2026-08-26): THE AUDIT MUST NORMALISE AT LEAST AS AGGRESSIVELY AS THE BUILD,
    # PLUS ONE MORE STEP. If the audit shares the build's exact comparison it becomes a tautology wearing a
    # count (the instance-#11 defect: an audit that re-runs the build's own comparison cannot fail). The 10%
    # run's 100 leaks were caught ONLY because the audit folded/stripped MORE than the build did. So:
    #   build  = nname (punctuation already gone) -> strip_accents -> exact match
    #   audit  = strip_accents -> ALSO strip a character class -> match   (strictly stronger than build)
    # strip_accents ALWAYS runs BEFORE the class strip (order matters: [^A-Z0-9]-first would drop É from RICHÉ
    # and false-match census RICH; strip_accents-first gives RICHE, no false match). strip_accents / NFKD, NOT
    # ascii-ignore, which amputates non-decomposable letters (ß/Ø/Ł/Æ/Đ) and would fail by naming tradition.
    # leak_punct_only ([^A-Z0-9], keeps digits) = the demonstrated punct+accent class, must be 0. leak_incl_
    # digits ([^A-Z], the +1 step) additionally strips digits = upper bound (over-catches MACY5-style noise).
    meta["census_leak_punct_only"] = c.execute(
        "SELECT count(*) FROM token_df t JOIN census_names c "
        "ON c.token = regexp_replace(censusfold(t.token), '[^A-Z0-9]', '', 'g')").fetchone()[0]
    meta["census_leak_incl_digits"] = c.execute(
        "SELECT count(*) FROM token_df t JOIN census_names c "
        "ON c.token = regexp_replace(censusfold(t.token), '[^A-Z]', '', 'g')").fetchone()[0]
    meta["census_leak_in_token_df"] = meta["census_leak_punct_only"]  # the adoption metric

    # ===== OUTPUT GATE (review condition #1, 2026-08-26) =====================================
    # review signed the RULE on a 3-dataset dry run; that signature explicitly does NOT cover the 10%
    # OUTPUT over the whole lake ("a rule validated on three datasets is a hypothesis about the other two
    # hundred"). So the FULL run self-gates: Gate C provenance + strata A/B + census sample + the SAM
    # sole-proprietor count (condition #2), over the SAME population written to token_df, emitted to stdout
    # (review's machine has no R2 read) AND to _output_gate.json. Nothing consumes token_df until review
    # classifies THIS, with the same pre-registered bars: 0 PERSON_VEHICLE / 0 BARE_PERSON_NAME sources.
    # DATASETS SCANNED = the POSITIVE CONTROL for the coverage maps below (2026-08-26). The
    # coverage maps only list datasets that produced ROWS, so an absent dataset is ambiguous: "scanned, zero
    # rescued" vs "never read at all" read identically — and REC_ALL is a GLOB, so a dataset whose partition
    # layout does not match it contributes nothing and says nothing (the empty-200 rule, aimed at the map).
    # This is the denominator + the proof the scan ran: distinct datasets in recs with record counts, from the
    # scan itself. review checks the count against the ~200 datasets we believe exist.
    scanned = c.execute("SELECT dataset, count(*) n FROM recs GROUP BY dataset ORDER BY n DESC").fetchall()
    scanned_map = {r[0]: r[1] for r in scanned}
    meta["datasets_scanned_count"] = len(scanned_map)
    print(f"OUTPUT-GATE-DATASETS-SCANNED: n_datasets={len(scanned_map)}")
    print("OUTPUT-GATE-DATASETS-SCANNED-JSON:", json.dumps(scanned_map, default=str))
    c.execute("""CREATE TEMP TABLE tkn AS
      SELECT DISTINCT record_id, dataset, entity_name, t FROM
        (SELECT record_id, dataset, entity_name, unnest(string_split(nn,' ')) t FROM bizrecs) WHERE length(t) > 2""")
    # STRATIFY BY DATASET (2026-08-26): a lake-wide random 400 averages ~2 tokens/dataset and is
    # WEAKEST exactly where a leak clusters. The leak we fixed was ONE state's assessor vocabulary (MA); every
    # state has its own (IL/CA/FL land & living trusts, TX homestead), and the rule was validated on MA alone.
    # So sample PER DATASET with guaranteed coverage of every dataset — thin coverage of every state beats
    # thick coverage of whichever is largest — and report per-dataset counts so coverage is SEEN not inferred.
    PROV_CAP, A_CAP, B_CAP = 4, 12, 6
    # Gate C: rare (df 1..3) name-shaped tokens FROM THE WRITTEN token_df, sourced per dataset, PROV_CAP each.
    c.execute("CREATE TEMP TABLE raretok AS SELECT token FROM token_df WHERE df BETWEEN 1 AND 3 "
              "AND regexp_matches(token,'^[A-Z]+$') AND length(token) >= 4")
    gate_prov_rows = c.execute(f"""
      WITH src AS (SELECT DISTINCT k.t token, k.dataset, k.entity_name
                   FROM tkn k JOIN raretok rt ON rt.token = k.t),
           r AS (SELECT token, dataset, entity_name,
                        row_number() OVER (PARTITION BY dataset ORDER BY hash(concat({seed},'|',token,'|',entity_name))) rn
                 FROM src)
      SELECT token, dataset, entity_name FROM r WHERE rn <= {PROV_CAP} ORDER BY dataset, token""").fetchall()
    gate_prov = {}
    for tok, ds, nm in gate_prov_rows:
        gate_prov.setdefault(tok, []).append({"name": nm, "dataset": ds})
    prov_cov = {r[0]: r[1] for r in c.execute(
        "SELECT k.dataset, count(DISTINCT k.t) FROM tkn k JOIN raretok rt ON rt.token=k.t GROUP BY k.dataset ORDER BY 2 DESC").fetchall()}
    print("OUTPUT-GATE-PROVENANCE-JSON:", json.dumps(gate_prov, default=str))
    print("OUTPUT-GATE-PROVENANCE-COVERAGE:", json.dumps(prov_cov, default=str), "(rare tokens sourced per dataset)")
    # census leak sample (dual class) over the written token_df — strip_accents FIRST, then the class strip
    # (same fold-before-strip order and invariant as the counts above).
    for label, cls in [("PUNCT-ONLY", "[^A-Z0-9]"), ("INCL-DIGITS", "[^A-Z]")]:
        rows = c.execute(
            f"SELECT t.token, regexp_replace(censusfold(t.token),'{cls}','','g') s, "
            f"(SELECT any_value(k.entity_name) FROM tkn k WHERE k.t=t.token) ex "
            f"FROM token_df t JOIN census_names c ON c.token=regexp_replace(censusfold(t.token),'{cls}','','g') LIMIT 25").fetchall()
        print(f"OUTPUT-GATE-CENSUS-SAMPLE-{label}:", json.dumps(
            [{"token": r[0], "stripped": r[1], "example": r[2]} for r in rows], default=str))
    # NON-LATIN RESIDUAL CLASS (2026-08-26). NAMED, not fixed. The census list is ASCII, and both
    # leak audits strip to an ASCII class before matching, so a token whose letters fall OUTSIDE the Latin
    # script blocks (Cyrillic/Greek/CJK, incl. a homoglyph spelling that looks Latin) matches nothing at any
    # layer — it is a class neither the build nor the audit can see. Magnitude is expected ~0 in US assessor/SAM
    # data (person records are already dropped by the person-vehicle + biz filters upstream of the census layer,
    # and no ASCII-list fold could match a Cyrillic name anyway), so this MEASURES the gap rather than closing
    # it. Residue = the token with every Latin letter, digit and space removed; length>0 => a non-Latin letter
    # survived. If this is near 0 we write it down as measured; if not, we found the next class before it found us.
    meta["non_latin_token_count"] = c.execute(
        r"SELECT count(*) FROM token_df WHERE length(regexp_replace(token,'[\p{Latin}\p{N} ]','','g')) > 0").fetchone()[0]
    non_latin_sample = c.execute(
        r"SELECT t.token, regexp_replace(t.token,'[\p{Latin}\p{N} ]','','g') residue, "
        r"(SELECT any_value(k.entity_name) FROM tkn k WHERE k.t=t.token) ex "
        r"FROM token_df t WHERE length(regexp_replace(t.token,'[\p{Latin}\p{N} ]','','g')) > 0 LIMIT 25").fetchall()
    print(f"OUTPUT-GATE-NON-LATIN-COUNT: distinct token_df tokens with a non-Latin letter = "
          f"{meta['non_latin_token_count']} (MEASURED residual class; expected ~0; NOT covered by census/leak audits)")
    print("OUTPUT-GATE-NON-LATIN-SAMPLE:", json.dumps(
        [{"token": r[0], "residue": r[1], "example": r[2]} for r in non_latin_sample], default=str))
    # Stratum A (rescued: trust word AND biz AND is_person_vehicle=FALSE) — PER DATASET, A_CAP each. This is
    # the high-yield instrument: a state whose trust vocabulary the rule did not anticipate shows up here first.
    c.execute(f"""CREATE TEMP TABLE sa AS
      SELECT DISTINCT entity_name, dataset, regexp_extract(upper(entity_name),'\\b({WL_RE})\\b',1) rescued_by
      FROM {rec_src}
      WHERE entity_name IS NOT NULL
        AND (regexp_matches(upper(entity_name),'\\bTRUSTS?\\b') OR regexp_matches(upper(entity_name),'\\bTRUSTEES?\\b'))
        AND regexp_matches(upper(entity_name),'{BIZ_RE}')
        AND NOT is_person_vehicle(upper(entity_name))""")
    a_rows = c.execute(f"""
      WITH r AS (SELECT entity_name, dataset, rescued_by,
                        row_number() OVER (PARTITION BY dataset ORDER BY hash(concat({seed},'|',entity_name))) rn FROM sa)
      SELECT entity_name, dataset, rescued_by FROM r WHERE rn <= {A_CAP} ORDER BY dataset, entity_name""").fetchall()
    a_cov = {r[0]: r[1] for r in c.execute("SELECT dataset, count(*) FROM sa GROUP BY dataset ORDER BY 2 DESC").fetchall()}
    print("OUTPUT-GATE-STRATUM-A-JSON:", json.dumps(
        [{"name": r[0], "dataset": r[1], "rescued_by": r[2]} for r in a_rows], default=str))
    print("OUTPUT-GATE-STRATUM-A-COVERAGE:", json.dumps(a_cov, default=str), "(rescued rows per dataset)")
    c.execute(f"""CREATE TEMP TABLE sb AS
      SELECT DISTINCT entity_name, dataset, is_person_vehicle(upper(entity_name)) excluded
      FROM {rec_src}
      WHERE entity_name IS NOT NULL
        AND regexp_matches(upper(entity_name),'\\b(TRS|TRUS|TRU|TR|PTRN)\\b')
        AND regexp_matches(upper(entity_name),'{BIZ_RE}')""")
    b_rows = c.execute(f"""
      WITH r AS (SELECT entity_name, dataset, excluded,
                        row_number() OVER (PARTITION BY dataset ORDER BY hash(concat({seed},'|',entity_name))) rn FROM sb)
      SELECT entity_name, dataset, excluded FROM r WHERE rn <= {B_CAP} ORDER BY dataset, entity_name""").fetchall()
    print("OUTPUT-GATE-STRATUM-B-JSON:", json.dumps(
        [{"name": r[0], "dataset": r[1], "excluded": bool(r[2])} for r in b_rows], default=str))
    # SAM SOLE-PROPRIETOR population (review condition #2). PROXY (UPPER BOUND): sam_entity names that get
    # tokenized (pass biz filter, not person-vehicle) but carry NO corporate-suffix token — the PRZEMYSLAW
    # class, a natural-person legal name + trading name. It OVER-counts: real companies without a suffix token
    # (SENTER CONSULTING SERVICES, DIVERSED MILITARY AND CIVILIAN SERVICES) fall in it too, so it is a CEILING
    # on the sole-prop class, not a count (review — same status as leak_incl_digits). Deliberately NOT a
    # given-name list, which would reintroduce the Anglo _GIVEN_CLEAN gap that misses PRZEMYSLAW/JOUKO exactly.
    corp = r"\b(LLC|L L C|INC|INCORPORATED|CORP|CORPORATION|COMPANY|CO|LP|LLP|LTD|LIMITED|PLLC|PLC|PC|GMBH|" \
           r"PTY|PTE|PVT|BV|NV|AG|SA|SL|OY|AB|SRL|SPA|KG|GBR|CV|LLLP|SC)\b"
    sam_where = ("dataset = 'federal:sam_entity' AND entity_name IS NOT NULL "
                 f"AND regexp_matches(upper(entity_name),'{BIZ_RE}') "
                 "AND NOT is_person_vehicle(upper(entity_name)) "
                 f"AND NOT regexp_matches(upper(entity_name),'{corp}')")
    sam_n = c.execute(f"SELECT count(DISTINCT entity_name) FROM recs WHERE {sam_where}").fetchone()[0]
    sam_total = c.execute("SELECT count(DISTINCT entity_name) FROM recs WHERE dataset='federal:sam_entity'").fetchone()[0]
    meta["sam_soleprop_proxy_UPPER_BOUND"] = sam_n
    meta["sam_entity_distinct_names"] = sam_total
    sam_sample = [r[0] for r in c.execute(
        f"SELECT DISTINCT entity_name FROM recs WHERE {sam_where} "
        f"ORDER BY hash(concat(entity_name,'|',{seed})) LIMIT 40").fetchall()]
    print(f"OUTPUT-GATE-SAM-SOLEPROP-UPPER-BOUND: <= {sam_n} of {sam_total} distinct sam_entity names "
          f"(no-corporate-suffix CEILING for sole-prop/DBA; OVER-counts suffix-less companies; PRZEMYSLAW class)")
    print("OUTPUT-GATE-SAM-SOLEPROP-SAMPLE:", json.dumps(sam_sample, default=str))
    output_gate = {"datasets_scanned": scanned_map, "provenance": gate_prov, "provenance_coverage": prov_cov,
                   "stratum_a": [{"name": r[0], "dataset": r[1], "rescued_by": r[2]} for r in a_rows],
                   "stratum_a_coverage": a_cov,
                   "stratum_b": [{"name": r[0], "dataset": r[1], "excluded": bool(r[2])} for r in b_rows],
                   "census_leak_punct_only": meta["census_leak_punct_only"],
                   "census_leak_incl_digits": meta["census_leak_incl_digits"],
                   "non_latin_token_count": meta["non_latin_token_count"],
                   "non_latin_sample": [{"token": r[0], "residue": r[1], "example": r[2]} for r in non_latin_sample],
                   "sam_soleprop_proxy_UPPER_BOUND": sam_n, "sam_entity_distinct_names": sam_total,
                   "sam_soleprop_sample": sam_sample}
    # ===== END OUTPUT GATE ======================================================================

    canary = qrows("SELECT token, df, total_docs FROM token_df LIMIT 3000")
    dj = qrows("SELECT * FROM dj")
    acc_rare = qrows("SELECT token, df FROM token_df WHERE df BETWEEN 1 AND 3 ORDER BY token")
    # GATE C input: 1000 tokens drawn UNIFORMLY AT RANDOM from the df 1..3 population (review) — a
    # random 1000 detects even 1% contamination unmistakably and fits stdout, so no R2 read needed.
    # hash(seed|token) order = deterministic uniform sample; NOT first-1000 / lowest-df (would inherit order).
    # SOURCE-CARRYING (review Gate C, 2026-08-27): rare_tail_sample and the provenance blob were drawn
    # INDEPENDENTLY (0.2% token overlap), so a reviewer flagging a tail token (PIESKE, SUTOWSKI, ...) could NOT
    # trace it to a source name — the instrument problem that recurred every round. FIX: carry ONE deterministic
    # source (entity_name + dataset, from the SAME row) on every sampled tail token, so the sample the reviewer
    # reads IS the sample they can classify from source names. Window restricted to the df 1..3 population (rt)
    # so it does not scan all of tkn. classify-from-source-names now needs no second, disjoint join.
    rare_sample = qrows(f"""
        WITH rt AS (SELECT token FROM token_df WHERE df BETWEEN 1 AND 3),
             ex AS (SELECT t, entity_name, dataset FROM (
                      SELECT k.t, k.entity_name, k.dataset,
                             row_number() OVER (PARTITION BY k.t ORDER BY hash(concat({seed}, '|', k.t, '|', k.entity_name))) rn
                      FROM tkn k JOIN rt ON rt.token = k.t) WHERE rn = 1)
        SELECT td.token, td.df, ex.entity_name AS example, ex.dataset
        FROM token_df td LEFT JOIN ex ON ex.t = td.token
        WHERE td.df BETWEEN 1 AND 3
        ORDER BY hash(concat({seed}, '|', td.token)) LIMIT 1000""")
    acc_head = qrows("SELECT token, df FROM token_df ORDER BY df DESC, token LIMIT 1000")
    hist = qrows("SELECT df, count(*) AS n FROM token_df GROUP BY df ORDER BY df LIMIT 100")
    n_tokens = c.execute("SELECT count(*) FROM token_df").fetchone()[0]
    accept_input = {"meta": meta, "rare_tail": acc_rare, "rare_tail_sample": rare_sample,
                    "rare_tail_sample_seed": seed, "head": acc_head,
                    "totals": {"n_tokens": n_tokens, "n_rare_tail": len(acc_rare),
                               "total_docs": meta["token_df_total_docs"], "df_histogram": hist}}

    s3 = boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"],
                      aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
                      aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])
    def put_parquet(tbl, key):
        c.execute(f"COPY {tbl} TO '/tmp/{tbl}.parquet' (FORMAT PARQUET)")
        s3.upload_file(f"/tmp/{tbl}.parquet", BUCKET, f"{out_prefix}/{key}")
    put_parquet("token_df", "token_df.parquet")
    put_parquet("recall", "recall_fixture.parquet")
    put_parquet("collide", "collision_negatives.parquet")
    for key, obj in [("disjointness.json", {"meta": meta, "per_dataset": dj}),
                     ("_metadata.json", meta),
                     ("_canary.json", {"meta": meta, "token_df_head": canary}),
                     ("_accept_input.json", accept_input),
                     ("_output_gate.json", {"meta": meta, **output_gate})]:
        s3.put_object(Bucket=BUCKET, Key=f"{out_prefix}/{key}", Body=json.dumps(obj, default=str).encode())

    print("METADATA:", json.dumps(meta, default=str))
    print("GATE-B-HEAD-FULL:", json.dumps(acc_head, default=str))   # full top-1000 for review's real Gate B
    print("DISJOINTNESS (uniform record sample):")
    for r in dj:
        print(f"  {r['dataset']}: n={r['n_records']} sid={r['pct_with_strong_id']:.3f} "
              f"addr={r['pct_with_address']:.3f} BOTH={r['pct_with_both']:.3f}")
    # stdout carries the bounded slice review's gates run on (rare_tail_sample 1000 + head + totals);
    # the FULL rare_tail (all df 1..3) lives only in _accept_input.json on R2. This fits the terminal.
    stdout_ai = {"meta": meta, "rare_tail_sample": rare_sample, "rare_tail_sample_seed": seed,
                 "head": acc_head, "totals": accept_input["totals"]}
    print("ACCEPT-INPUT-JSON:", json.dumps(stdout_ai, default=str))
    # LABELLING (2026-08-26): nname is now a whitelist, so tokens carry only letters/digits/space by
    # construction. leak_punct_only's catch class is therefore EMPTY unless nname REGRESSED — a 0 here means
    # "nname did not regress", NOT "we searched for evasion and found none". It is a REGRESSION TRIPWIRE on the
    # nname invariant, not a discovery instrument. leak_incl_digits stays the LIVE discovery instrument. Say so
    # in the line so a future reader does not mistake the 0 for coverage (the self-certifying-green trap).
    print(f"CENSUS-LEAK-AUDIT: leak_punct_only={meta['census_leak_punct_only']} "
          f"(REGRESSION TRIPWIRE on nname invariant, must be 0; a 0 means nname did not regress, NOT that evasion was searched) "
          f"leak_incl_digits={meta['census_leak_incl_digits']} (LIVE discovery instrument / upper bound; diff = digit-reduction noise)")
    print(f"artifacts -> s3://{BUCKET}/{out_prefix}/")
    # COST BASIS (this container is cpu=16.0 / memory=65536MB). The full-lake R2 SCAN dominates and is
    # nearly independent of sample_rate — so this run's elapsed is the cost basis for the 10% too. Multiply
    # elapsed_s x Modal's per-second rate for a 16-CPU/64GB container to get the dollar figure.
    print(f"COST-SUMMARY: elapsed_s={meta['elapsed_s']} sample_rate={sample_rate} "
          f"datasets={meta['dry_datasets']} records_scanned={meta['records_scanned']} "
          f"container=cpu16/mem64GB  (scan-dominated: 10% ~= this elapsed)")
    return meta


@app.function(image=img, secrets=[R2], timeout=600)
def quarantine_delete(prefix: str):
    """Gate-FAIL remedy (review): DELETE every object under a quarantine prefix, so a leaked artifact is
    removed, not merely left un-promoted (owner-name-linkage-scope: no persistent name store)."""
    import boto3
    s3 = boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"],
                      aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
                      aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])
    pfx = prefix.rstrip("/") + "/"
    n = 0
    tok = None
    while True:
        kw = {"Bucket": BUCKET, "Prefix": pfx}
        if tok:
            kw["ContinuationToken"] = tok
        resp = s3.list_objects_v2(**kw)
        keys = [{"Key": o["Key"]} for o in resp.get("Contents", [])]
        if keys:
            s3.delete_objects(Bucket=BUCKET, Delete={"Objects": keys})
            n += len(keys)
        if not resp.get("IsTruncated"):
            break
        tok = resp.get("NextContinuationToken")
    print(f"QUARANTINE-DELETED: {n} objects under s3://{BUCKET}/{pfx}")
    return n


@app.function(image=img, secrets=[R2], timeout=600, cpu=4.0, memory=16384)
def probe_tokens(prefix: str, tokens: str):
    """FORENSIC read (2026-08-27): before overwriting a quarantine artifact, answer whether a
    specific surname reached the WRITTEN token_df — the governing 'live leak vs stratum-A curiosity' criterion.
    HUNTINGTON/NANCY are census-caught; KRUEL is exactly the rare-surname class the census cannot see, so if
    KRUEL is present (esp. in the df 1..3 tail) then the BANK-rescue was a LIVE leak in the artifact, on the
    record either way. Reads {prefix}/token_df.parquet; reports present/df/rare-tail per requested token."""
    import duckdb, json as _json
    toks = [t.strip().upper() for t in tokens.split(",") if t.strip()]
    c = duckdb.connect()
    c.execute("INSTALL httpfs; LOAD httpfs;")
    c.execute(f"SET s3_endpoint='{os.environ['R2_ENDPOINT'].replace('https://','')}';")
    c.execute(f"SET s3_access_key_id='{os.environ['R2_ACCESS_KEY_ID']}';")
    c.execute(f"SET s3_secret_access_key='{os.environ['R2_SECRET_ACCESS_KEY']}';")
    c.execute("SET s3_url_style='path'; SET s3_use_ssl=true;")
    key = f"s3://{BUCKET}/{prefix.rstrip('/')}/token_df.parquet"
    c.execute(f"CREATE TEMP TABLE tdf AS SELECT * FROM read_parquet('{key}')")
    total = c.execute("SELECT count(*) FROM tdf").fetchone()[0]
    out = {}
    for t in toks:
        row = c.execute("SELECT df FROM tdf WHERE token = ?", [t]).fetchone()
        out[t] = {"present": row is not None, "df": (row[0] if row else None),
                  "in_rare_tail_df_1_3": (row is not None and 1 <= row[0] <= 3)}
    print(f"PROBE-TOKENS artifact={key} n_tokens={total}")
    print("PROBE-TOKENS-JSON:", _json.dumps(out, default=str))
    for t, r in out.items():
        verdict = ("LIVE LEAK (rare tail)" if r["in_rare_tail_df_1_3"]
                   else "PRESENT" if r["present"] else "absent (excluded or never tokenized)")
        print(f"  {t}: {verdict}  df={r['df']}")
    return out


@app.function(image=img, secrets=[R2], timeout=1800, cpu=16.0, memory=65536)
def token_source_probe(tokens: str, cap: int = 120):
    """Re-derive the SOURCE entity_names behind specific token_df tokens (2026-08-27). df proves a
    token is PRESENT but not WHAT produced it: the possessive marker excluded 'KRUEL'S TRUST' yet KRUEL stayed
    at df=2 from an unknown source, so 'closed in this build' was an unverified claim about the fix, not the
    artifact. This scans the FULL lake (100%, not the 10% sample — we want every name shape, not just the
    sampled 2) filtered to names containing each token as a substring (rare surnames are highly selective),
    tokenizes with nname, and reports every candidate source name with its biz + person-vehicle classification
    and whether it CONTRIBUTES to token_df (biz AND NOT person-vehicle). A CONTRIBUTOR that is actually a person
    vehicle the rule missed is a live leak; a genuine business (HARPOLE CONSTRUCTION INC) is the benign
    explanation. Person-vehicle-EXCLUDED matches are shown too so the KRUEL'S TRUST exclusions are visible.
    Note: contributes is computed with the CURRENT on-disk rule (v6, BANK removed), so this doubles as the
    v6 check for these three tokens."""
    import duckdb, json as _json
    toks = [t.strip().upper() for t in tokens.split(",") if t.strip()]
    c = duckdb.connect()
    c.execute("INSTALL httpfs; LOAD httpfs;")
    c.execute(f"SET s3_endpoint='{os.environ['R2_ENDPOINT'].replace('https://','')}';")
    c.execute(f"SET s3_access_key_id='{os.environ['R2_ACCESS_KEY_ID']}';")
    c.execute(f"SET s3_secret_access_key='{os.environ['R2_SECRET_ACCESS_KEY']}';")
    c.execute("SET s3_url_style='path'; SET s3_use_ssl=true;")
    c.execute(MACROS)
    like = " OR ".join(f"upper(entity_name) LIKE '%{t}%'" for t in toks)
    c.execute(f"""CREATE TEMP TABLE cand AS
      SELECT dataset, entity_name, nname(entity_name) nn,
             regexp_matches(upper(entity_name),'{BIZ_RE}') biz,
             is_person_vehicle(upper(entity_name)) pv
      FROM (SELECT DISTINCT dataset, entity_name FROM read_parquet('{REC_ALL}', union_by_name=1)
            WHERE entity_name IS NOT NULL AND ({like}))""")
    for t in toks:
        rows = c.execute(f"""SELECT dataset, entity_name, biz, pv, (biz AND NOT pv) contributes
          FROM cand WHERE list_contains(string_split(nn,' '), ?)
          ORDER BY (biz AND NOT pv) DESC, pv, dataset LIMIT {cap}""", [t]).fetchall()
        contrib = [r for r in rows if r[4]]
        print(f"TOKEN-SOURCE {t}: {len(rows)} candidate names ({len(contrib)} CONTRIBUTE to token_df under v6 rule)")
        print(f"TOKEN-SOURCE-JSON[{t}]:", _json.dumps(
            [{"name": r[1], "dataset": r[0], "biz": bool(r[2]), "person_vehicle": bool(r[3]),
              "contributes": bool(r[4])} for r in rows], default=str))
    return True


@app.function(image=img, secrets=[R2], timeout=1200, cpu=8.0, memory=32768)
def dataset_probe(datasets: str, cap: int = 300):
    """TARGETED person-vehicle probe on SPECIFIC datasets (2026-08-27). Gate C samples 4 rare tokens
    per dataset, which has almost no power against a leak CONCENTRATED in a couple of datasets — the BANK class
    lives 83% in recorder:il_ptax + recorder:cook_sales (Illinois land trusts). This reads ONLY the named
    dataset partitions (hive-pruned, cheap) and reports, at high cap, the RESCUED population — distinct trust
    names that pass the biz filter AND survive is_person_vehicle (excluded=FALSE), i.e. names that WOULD be
    tokenized. After removing BANK this must be ~empty or genuine institutions; a surviving person trust is a
    live leak the lake-wide sample cannot see. Also reports the EXCLUDED population as a positive control that
    the rule fires. Run this per-dataset, NOT lake-wide."""
    import duckdb, json as _json
    dsets = [d.strip() for d in datasets.split(",") if d.strip()]
    c = duckdb.connect()
    c.execute("INSTALL httpfs; LOAD httpfs;")
    c.execute(f"SET s3_endpoint='{os.environ['R2_ENDPOINT'].replace('https://','')}';")
    c.execute(f"SET s3_access_key_id='{os.environ['R2_ACCESS_KEY_ID']}';")
    c.execute(f"SET s3_secret_access_key='{os.environ['R2_SECRET_ACCESS_KEY']}';")
    c.execute("SET s3_url_style='path'; SET s3_use_ssl=true;")
    c.execute(MACROS)
    enc = lambda d: d.replace(":", "%3A")
    rec_src = "read_parquet([" + ",".join(
        f"'s3://{BUCKET}/pubquery/served_p/records/dataset={enc(d)}/*.parquet'" for d in dsets) + "], union_by_name=1)"
    c.execute(f"""CREATE TEMP TABLE dr AS
      SELECT DISTINCT dataset, entity_name, upper(entity_name) u FROM {rec_src}
      WHERE entity_name IS NOT NULL AND entity_name <> ''""")
    scanned = c.execute("SELECT count(*) FROM dr").fetchone()[0]
    print(f"DATASET-PROBE datasets={dsets} distinct_names={scanned} cap={cap}")
    for d in dsets:
        # trust-word + biz + is_person_vehicle=FALSE = SURVIVES tokenization = the leak-candidate population.
        resc = c.execute(f"""
          SELECT entity_name, regexp_extract(u,'\\b({WL_RE})\\b',1) rescued_by
          FROM dr WHERE dataset = ?
            AND (regexp_matches(u,'\\bTRUSTS?\\b') OR regexp_matches(u,'\\bTRUSTEES?\\b') OR regexp_matches(u,'\\b(TRS|TRUS|TRU|TR|PTRN)\\b'))
            AND regexp_matches(u,'{BIZ_RE}') AND NOT is_person_vehicle(u)
          ORDER BY hash(concat(entity_name,'|',1)) LIMIT {cap}""", [d]).fetchall()
        resc_n = c.execute(f"""SELECT count(*) FROM dr WHERE dataset = ?
            AND (regexp_matches(u,'\\bTRUSTS?\\b') OR regexp_matches(u,'\\bTRUSTEES?\\b') OR regexp_matches(u,'\\b(TRS|TRUS|TRU|TR|PTRN)\\b'))
            AND regexp_matches(u,'{BIZ_RE}') AND NOT is_person_vehicle(u)""", [d]).fetchone()[0]
        excl_n = c.execute(f"""SELECT count(*) FROM dr WHERE dataset = ?
            AND (regexp_matches(u,'\\bTRUSTS?\\b') OR regexp_matches(u,'\\bTRUSTEES?\\b') OR regexp_matches(u,'\\b(TRS|TRUS|TRU|TR|PTRN)\\b'))
            AND regexp_matches(u,'{BIZ_RE}') AND is_person_vehicle(u)""", [d]).fetchone()[0]
        print(f"DATASET-PROBE-RESULT dataset={d} rescued_survivors={resc_n} excluded_control={excl_n}")
        print(f"DATASET-PROBE-RESCUED-JSON[{d}]:", _json.dumps(
            [{"name": r[0], "rescued_by": r[1]} for r in resc], default=str))
    return True


@app.function(image=img, secrets=[R2], timeout=600)
def read_artifact_json(prefix: str, keys: str):
    """Return the text of named JSON objects under a prefix (2026-08-27). The gate JSONs
    (_output_gate.json full provenance+strata, _accept_input.json full rare_tail) are written to R2 but the
    terminal TRUNCATES them on paste, so review cannot complete Gate C from stdout. This returns them so
    the local entrypoint can drop them to a shared-disk path review reads directly. Read-only."""
    import boto3
    s3 = boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"],
                      aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
                      aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])
    out = {}
    for k in [x.strip() for x in keys.split(",") if x.strip()]:
        try:
            out[k] = s3.get_object(Bucket=BUCKET, Key=f"{prefix.rstrip('/')}/{k}")["Body"].read().decode()
        except Exception as e:
            out[k] = None
    return out


@app.local_entrypoint()
def fetch(prefix: str, out_dir: str,
          keys: str = "_output_gate.json,_accept_input.json,_metadata.json"):
    """Drop the gate JSONs from an R2 prefix to a local dir so review (same machine, no R2) can Read the
    FULL untruncated provenance/strata for Gate C. Usage: modal run ...::fetch --prefix <p> --out-dir <dir>"""
    import os as _os
    data = read_artifact_json.remote(prefix, keys)
    tag = prefix.rstrip("/").replace("/", "_")
    for k, text in data.items():
        if text is None:
            print("MISSING", k); continue
        p = _os.path.join(out_dir, f"{tag}__{k}")
        with open(p, "w") as f:
            f.write(text)
        print(f"WROTE {p} ({len(text)} bytes)")


@app.function(image=img, secrets=[R2], timeout=600)
def read_object(prefix: str, key: str) -> bytes:
    """Return the raw bytes of one R2 object, so the local side can save PARQUET artifacts (token_df + the
    recall/collision fixtures) that the JSON-only fetch entrypoint can't. The read happens IN the image (working
    R2 creds + CA bundle) and the bytes come back through Modal's authenticated data plane — no presigned URL,
    no local->R2 auth. Read-only. Used by the fetch_parquet local entrypoint."""
    import boto3
    s3 = boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"],
                      aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
                      aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])
    return s3.get_object(Bucket=BUCKET, Key=f"{prefix.rstrip('/')}/{key}")["Body"].read()


@app.local_entrypoint()
def fetch_parquet(prefix: str, out_dir: str,
                  keys: str = "token_df.parquet,recall_fixture.parquet,collision_negatives.parquet"):
    """Save the PARQUET artifacts from an R2 prefix to a local dir (Phase-1 measurement: token_df for the global
    IDF + the recall/collision fixtures). Usage: modal run ingest/modal_resolution_lake.py::fetch_parquet --prefix staging/resolution --out-dir <dir>"""
    import os as _os
    tag = prefix.rstrip("/").replace("/", "_")
    for k in [x.strip() for x in keys.split(",") if x.strip()]:
        p = _os.path.join(out_dir, f"{tag}__{k}")
        try:
            data = read_object.remote(prefix, k)
            with open(p, "wb") as f:
                f.write(data)
            print(f"WROTE {p} ({_os.path.getsize(p)} bytes)")
        except Exception as e:
            print(f"FAILED {k}: {repr(e)[:150]}")


@app.function(image=img, secrets=[R2], timeout=600)
def promote(src_prefix: str, dst_prefix: str):
    """Gate-PASS action (review): after review signs the OUTPUT gate, copy the quarantine artifacts to
    the adoption prefix. Server-side copy; the quarantine is left for a separate delete if desired."""
    import boto3
    s3 = boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"],
                      aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
                      aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])
    sp = src_prefix.rstrip("/") + "/"
    dp = dst_prefix.rstrip("/") + "/"
    n = 0
    tok = None
    while True:
        kw = {"Bucket": BUCKET, "Prefix": sp}
        if tok:
            kw["ContinuationToken"] = tok
        resp = s3.list_objects_v2(**kw)
        for o in resp.get("Contents", []):
            dst = dp + o["Key"][len(sp):]
            s3.copy_object(Bucket=BUCKET, CopySource={"Bucket": BUCKET, "Key": o["Key"]}, Key=dst)
            n += 1
        if not resp.get("IsTruncated"):
            break
        tok = resp.get("NextContinuationToken")
    print(f"PROMOTED: {n} objects s3://{BUCKET}/{sp} -> s3://{BUCKET}/{dp}")
    return n


@app.function(image=img, secrets=[R2], timeout=3600, cpu=16.0, memory=65536)
def mix(sample_per_dataset: int = 400, seed: int = 1,
        token_df_key: str = "staging/resolution/token_df.parquet"):
    """Anchor-ADJACENCY mix scan (the maintainer-authorized 2026-08-28; incorporates review's two pre-build flags).
    QUESTION: of the un-anchored BUSINESS records (a SUBSET of the 96.69%: person vehicles are excluded, attach
    never fires on them; the correct denominator is n_unanchored_business, NOT 96.69%), what fraction WOULD
    name_bridge attach to some anchor (attach-reach) vs is anchor-ISOLATED (needs T1 address / unreachable). The
    answer gates whether the address floor is essential. REPORTING (review): openaddresses:us is 37.4% of the
    lake and puts ADDRESS STRINGS in entity_name, so its adjacency is near-zero as a data-quality artifact, not a
    resolvability fact -- report it as its OWN line and give the mix BOTH with and without it (mix_by_dataset carries
    the per-dataset counts, so this is a reporting choice, not a re-run). n_sample_ge1/ge2 are PRE-CONF and NOT the
    mix.

    review flag #1 (meaning): adjacency is NOT token-union overlap (that is ~100% by construction and tells us
    nothing). It is name_bridge's REAL gate: >=2 shared distinctive tokens OR one lone_ok token, then
    conf=shared_mass/cand_mass >= 0.35. This job returns the raw material; review computes would_attach LOCALLY
    with the actual resolver + token_df, so the conf ratio and lone_ok run through the shipped code, no SQL twin.

    review flag #2 (person-safety): the anchor-token set is INTERSECTED with token_df, the census-excluded
    business-token universe, so no census surname / SAM sole-proprietor name can enter it; person-vehicle anchors
    are excluded too. No anchor NAMES leave the image. The un-anchored sample is business-only (person-vehicle
    excluded) and returns THROUGH Modal's data plane as parquet bytes -- NO R2 name write (no-persistent-name-store).

    Returns dict of parquet bytes: anchor_tokens(token,n_anchors) person-safe; mix_sample(record_id,dataset,
    entity_name,address) hash-stratified per dataset (hash order, not file order -> no within-dataset bias);
    mix_by_dataset(dataset,n_records,n_anchored,n_business,n_unanchored_business,n_sample,n_sample_ge1,n_sample_ge2)
    where the ge1/ge2 are a ROUGH pre-conf shared-anchor-token look, NOT the mix (review applies conf locally)."""
    import duckdb, datetime, time
    t0 = time.time()
    snapshot = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    c = duckdb.connect()
    c.execute("INSTALL httpfs; LOAD httpfs;")
    c.execute(f"SET s3_endpoint='{os.environ['R2_ENDPOINT'].replace('https://','')}';")
    c.execute(f"SET s3_access_key_id='{os.environ['R2_ACCESS_KEY_ID']}';")
    c.execute(f"SET s3_secret_access_key='{os.environ['R2_SECRET_ACCESS_KEY']}';")
    c.execute("SET s3_url_style='path'; SET s3_use_ssl=true;")
    c.execute(MACROS)

    # person-safe business-token universe (census-excluded by construction; carries df)
    c.execute(f"CREATE TEMP TABLE tdf AS SELECT token, df FROM read_parquet('s3://{BUCKET}/{token_df_key}')")
    # strong-id spine
    c.execute(f"""CREATE TEMP TABLE sidmap AS
      SELECT record_id, canonical_entity_id AS sid FROM read_parquet('{CMAP_ALL}', hive_partitioning=1, union_by_name=1)
      WHERE regexp_matches(canonical_entity_id, '^(UEI|EIN|CIK|LEI|DUNS):')""")
    c.execute(f"""CREATE TEMP TABLE recs AS
      SELECT r.record_id, r.dataset, r.entity_name, r.address, nname(r.entity_name) AS nn,
             s.sid AS sid, is_person_vehicle(upper(r.entity_name)) AS is_person
      FROM read_parquet('{REC_ALL}', union_by_name=1) r LEFT JOIN sidmap s USING (record_id)
      WHERE r.entity_name IS NOT NULL AND r.entity_name <> ''""")

    # ANCHOR-TOKEN SET, person-safe: tokens in anchor (strong-id, non-person) names INTERSECTED with token_df
    c.execute("""CREATE TEMP TABLE anchor_tokens AS
      SELECT at.token, count(DISTINCT at.sid) AS n_anchors
      FROM (SELECT sid, unnest(string_split(nn,' ')) AS token FROM recs WHERE sid IS NOT NULL AND NOT is_person AND nn<>'') at
      JOIN tdf USING (token)
      WHERE length(at.token) > 2
      GROUP BY at.token""")

    # per-dataset true counts (for reweighting the stratified sample to lake shares)
    c.execute("""CREATE TEMP TABLE by_dataset AS
      SELECT dataset, count(*) AS n_records,
             count(*) FILTER (WHERE sid IS NOT NULL) AS n_anchored,
             count(*) FILTER (WHERE NOT is_person) AS n_business,
             count(*) FILTER (WHERE sid IS NULL AND NOT is_person) AS n_unanchored_business
      FROM recs GROUP BY dataset""")

    # per-dataset hash-stratified sample of UN-anchored BUSINESS records (hash order removes file-order bias)
    c.execute(f"""CREATE TEMP TABLE sample AS
      SELECT record_id, dataset, entity_name, address, nn FROM (
        SELECT *, row_number() OVER (PARTITION BY dataset ORDER BY hash(concat({seed},'|',record_id))) AS rn
        FROM recs WHERE sid IS NULL AND NOT is_person AND nn <> ''
      ) WHERE rn <= {sample_per_dataset}""")

    # ROUGH pre-conf look (NOT the mix): how many sample records share >=1 / >=2 anchor tokens
    c.execute("""CREATE TEMP TABLE sample_shared AS
      SELECT s.record_id, any_value(s.dataset) AS dataset,
             count(DISTINCT a.token) AS n_shared
      FROM (SELECT record_id, dataset, unnest(string_split(nn,' ')) AS token FROM sample) s
      JOIN anchor_tokens a USING (token)
      GROUP BY s.record_id""")
    c.execute("""CREATE TEMP TABLE mix_by_dataset AS
      SELECT d.dataset, d.n_records, d.n_anchored, d.n_business, d.n_unanchored_business,
             count(DISTINCT sm.record_id) AS n_sample,
             count(DISTINCT sm.record_id) FILTER (WHERE ss.n_shared >= 1) AS n_sample_ge1,
             count(DISTINCT sm.record_id) FILTER (WHERE ss.n_shared >= 2) AS n_sample_ge2
      FROM by_dataset d
      LEFT JOIN sample sm USING (dataset)
      LEFT JOIN sample_shared ss ON ss.record_id = sm.record_id
      GROUP BY 1,2,3,4,5""")

    meta = {"snapshot": snapshot, "seed": seed, "sample_per_dataset": sample_per_dataset,
            "records_scanned": c.execute("SELECT count(*) FROM recs").fetchone()[0],
            "anchored_records": c.execute("SELECT count(*) FROM recs WHERE sid IS NOT NULL").fetchone()[0],
            "anchor_token_universe": c.execute("SELECT count(*) FROM anchor_tokens").fetchone()[0],
            "sample_rows": c.execute("SELECT count(*) FROM sample").fetchone()[0],
            "normalizer_version": NORMALIZER_VERSION, "classifier_version": CLASSIFIER_VERSION,
            "note": "adjacency = name_bridge gate (>=2 shared OR lone_ok, conf>=0.35), computed locally; "
                    "ge1/ge2 here are pre-conf and NOT the mix. anchor tokens person-safe via token_df intersection."}

    out = {}
    for name, sql in [("anchor_tokens", "SELECT token, n_anchors FROM anchor_tokens"),
                      ("mix_sample", "SELECT record_id, dataset, entity_name, address FROM sample"),
                      ("mix_by_dataset", "SELECT * FROM mix_by_dataset")]:
        p = f"/tmp/{name}.parquet"
        c.execute(f"COPY ({sql}) TO '{p}' (FORMAT parquet)")
        with open(p, "rb") as f:
            out[name] = f.read()
    meta["elapsed_s"] = round(time.time() - t0, 1)
    meta["bytes"] = {k: len(v) for k, v in out.items()}
    print("MIX META:", json.dumps(meta, indent=2))
    return {"meta": meta, "artifacts": out}


@app.local_entrypoint()
def run_mix(out_dir: str, sample_per_dataset: int = 400, seed: int = 1):
    """Run the anchor-adjacency mix scan and drop its parquet artifacts locally (transient; no R2 name write).
    Usage: modal run ingest/modal_resolution_lake.py::run_mix --out-dir <scratchpad>"""
    import os as _os, json as _json
    res = mix.remote(sample_per_dataset=sample_per_dataset, seed=seed)
    print("META:", _json.dumps(res["meta"], indent=2))
    for name, data in res["artifacts"].items():
        p = _os.path.join(out_dir, f"mix__{name}.parquet")
        with open(p, "wb") as f:
            f.write(data)
        print(f"WROTE {p} ({_os.path.getsize(p)} bytes)")


@app.function(image=img, secrets=[R2], timeout=600)
def verify_promote(src_prefix: str, dst_prefix: str):
    """GATE between promote and quarantine_delete (2026-08-27). promote() copies in a paginated loop
    that can fail partway (throttle, pagination error, mid-loop exception), and _metadata.json is small enough
    to be among the FIRST keys copied — so a one-file check passes a PARTIAL copy, and the next step deletes the
    source. Sampling cannot tell you about the population, and here the population is the thing about to be
    deleted. So verify the whole KEY SET: list BOTH prefixes, assert every source key has a destination
    counterpart of matching SIZE, counts equal, no extras. match=True ONLY if the copy COMPLETED. On match=False
    do NOT delete the quarantine — re-run promote. Read-only (two list_objects_v2 loops), no mutation."""
    import boto3
    s3 = boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"],
                      aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
                      aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])
    def listing(prefix):
        pfx = prefix.rstrip("/") + "/"
        out, tok = {}, None
        while True:
            kw = {"Bucket": BUCKET, "Prefix": pfx}
            if tok:
                kw["ContinuationToken"] = tok
            resp = s3.list_objects_v2(**kw)
            for o in resp.get("Contents", []):
                out[o["Key"][len(pfx):]] = o["Size"]
            if not resp.get("IsTruncated"):
                break
            tok = resp.get("NextContinuationToken")
        return out
    src, dst = listing(src_prefix), listing(dst_prefix)
    missing = sorted(k for k in src if k not in dst)
    size_mismatch = sorted(k for k in src if k in dst and src[k] != dst[k])
    extra = sorted(k for k in dst if k not in src)
    match = bool(src) and not missing and not size_mismatch and not extra and len(src) == len(dst)
    out = {"n_src": len(src), "n_dst": len(dst), "missing_at_dst": missing,
           "size_mismatch": size_mismatch, "extra_at_dst": extra, "match": match}
    print("PROMOTE-PARITY:", json.dumps(out))
    print("VERDICT:", "OK — full key-set parity, copy COMPLETE, safe to delete quarantine" if match
          else "MISMATCH — copy incomplete or prefixes differ; DO NOT delete quarantine, re-run promote")
    return out


@app.function(image=img, secrets=[R2], timeout=3600, cpu=16.0, memory=65536)
def provenance(dry_datasets: str, n_tokens: int = 40, seed: int = 1):
    """GATE C provenance: for a MECHANICALLY-sampled set of rare (df 1..3) token_df tokens, emit the
    SOURCE entity_names they were tokenized from — so review can decide whether the residual surnames
    arrived via trade identities ('CALCAGNI REALTY LLC' -> PASS) or slipped person vehicles ('CALCAGNI
    FAMILY TRUST' -> REJECT). Selection is mechanical (hash(seed|token) random sample), not eye-picked."""
    import duckdb, os as _os, boto3, json as _json
    c = duckdb.connect()
    c.execute("INSTALL httpfs; LOAD httpfs;")
    c.execute(f"SET s3_endpoint='{_os.environ['R2_ENDPOINT'].replace('https://','')}';")
    c.execute(f"SET s3_access_key_id='{_os.environ['R2_ACCESS_KEY_ID']}';")
    c.execute(f"SET s3_secret_access_key='{_os.environ['R2_SECRET_ACCESS_KEY']}';")
    c.execute("SET s3_url_style='path'; SET s3_use_ssl=true;")
    c.execute(MACROS)
    c.execute("CREATE TEMP TABLE census_names(token VARCHAR)")
    c.executemany("INSERT INTO census_names VALUES (?)", [(t,) for t in _census_tokens()])
    dsets = [d.strip() for d in dry_datasets.split(",") if d.strip()]
    enc = lambda d: d.replace(":", "%3A")
    rec_src = "read_parquet([" + ",".join(
        f"'s3://{BUCKET}/pubquery/served_p/records/dataset={enc(d)}/*.parquet'" for d in dsets) + "], union_by_name=1)"
    # same biz-filter + person-vehicle exclusion as token_df, but KEEP entity_name
    c.execute(f"""CREATE TEMP TABLE bn AS
      SELECT record_id, dataset, entity_name, nname(entity_name) nn FROM {rec_src}
      WHERE entity_name IS NOT NULL AND regexp_matches(upper(entity_name), '{BIZ_RE}')
        AND NOT is_person_vehicle(upper(entity_name))""")
    c.execute("""CREATE TEMP TABLE tk AS
      SELECT DISTINCT record_id, dataset, entity_name, t FROM
        (SELECT record_id, dataset, entity_name, unnest(string_split(nn,' ')) t FROM bn) WHERE length(t) > 2""")
    # ACCENT-FOLD: census is ASCII; fold token so JOSÉ/MUÑOZ excluded like JOSE/MUNOZ (review).
    c.execute("""CREATE TEMP TABLE tdf AS
      SELECT t.t token, count(DISTINCT t.record_id) df FROM tk t LEFT JOIN census_names c ON c.token=censusfold(t.t)
      WHERE c.token IS NULL GROUP BY t.t""")
    # MECHANICAL + UNBIASED selection (review): name-shaped rare tokens, HASH-RANDOM first N with
    # recorded seed — reproducible AND unbiased across the alphabet. (Alphabetical-first samples the
    # letter A, not the rare tail: mechanical != unbiased; hash-with-seed gives both.)
    picks = [r[0] for r in c.execute(
        f"SELECT token FROM tdf WHERE df BETWEEN 1 AND 3 AND regexp_matches(token, '^[A-Z]+$') "
        f"AND length(token) >= 4 ORDER BY hash(concat(token, '|', {seed})) LIMIT {int(n_tokens)}").fetchall()]
    # CENSUS-LEAK-AUDIT: asserts the anti-join executed (0 census tokens survived into tdf). This is ALL
    # that survives of Gate A: review established Gate A's person-rate threshold is tautological here,
    # because the hybrid anti-join removes exactly the census tokens the rate measures (0/0 ratio, 0 abs).
    # This line is the narrow-but-real remnant: it proves the anti-join fired rather than silently no-op'd.
    # STRIP-THEN-COMPARE (review instance #11): the anti-join that BUILDS tdf uses c.token=t.t exact
    # equality, so a census surname carrying residual punctuation ('SMITH;') is NOT equal to 'SMITH' and
    # evades it — and an audit that reused the SAME equality would inherit the SAME blind spot and also
    # read clean. So the audit compares the PUNCTUATION-STRIPPED token, independent of the build's equality.
    # (With the nname punct-class fix above, tokens are already clean and this should read 0; it stays as a
    # backstop that would catch a future nname regression instead of silently passing.)
    # AUDIT INVARIANT (2026-08-26): audit normalises >= build + one step, and strip_accents runs
    # BEFORE the class strip. build = nname -> strip_accents -> exact; audit = strip_accents -> class-strip.
    # leak_punct_only ([^A-Z0-9], keeps digits) = demonstrated punct+accent class, must be 0. leak_incl_digits
    # ([^A-Z], the +1 step, also strips digits) = upper bound. strip_accents (NFKD), never ascii-ignore.
    leak_punct_only = c.execute("SELECT count(*) FROM tdf t JOIN census_names c "
                                "ON c.token = regexp_replace(censusfold(t.token), '[^A-Z0-9]', '', 'g')").fetchone()[0]
    leak_incl_digits = c.execute("SELECT count(*) FROM tdf t JOIN census_names c "
                                 "ON c.token = regexp_replace(censusfold(t.token), '[^A-Z]', '', 'g')").fetchone()[0]
    print(f"CENSUS-LEAK-AUDIT: leak_punct_only([^A-Z0-9])={leak_punct_only} (DEMONSTRATED class, must be 0) "
          f"leak_incl_digits([^A-Z])={leak_incl_digits} (upper bound; diff = digit-reduction noise)")
    for label, cls in [("PUNCT-ONLY", "[^A-Z0-9]"), ("INCL-DIGITS", "[^A-Z]")]:
        rows = c.execute(
            f"SELECT t.token, regexp_replace(censusfold(t.token), '{cls}', '', 'g') stripped, "
            f"(SELECT any_value(tk.entity_name) FROM tk WHERE tk.t = t.token) example "
            f"FROM tdf t JOIN census_names c ON c.token = regexp_replace(censusfold(t.token), '{cls}', '', 'g') LIMIT 25").fetchall()
        print(f"CENSUS-LEAK-SAMPLE-{label}:", _json.dumps(
            [{"token": r[0], "stripped": r[1], "census_match": r[1], "example": r[2]} for r in rows], default=str))
    # COVERAGE COST (review): distinct biz-filtered names the NEW rule excludes but the frozen OLD rule
    # did not — the whole patch's recall cost. Per-abbreviation isolates each new trigger so TR (also a brand
    # token, and the battery shows it fires on non-trust 'TR SYSTEMS LLC') is a NUMBER, revisited with data.
    c.execute(f"""CREATE TEMP TABLE cov AS
      SELECT DISTINCT entity_name, upper(entity_name) u FROM {rec_src}
      WHERE entity_name IS NOT NULL AND regexp_matches(upper(entity_name), '{BIZ_RE}')
        AND NOT is_person_vehicle_prev(upper(entity_name)) AND is_person_vehicle(upper(entity_name))""")
    newly = c.execute("SELECT count(*) FROM cov").fetchone()[0]
    print(f"COVERAGE-NEWLY-EXCLUDED: {newly} distinct biz-filtered names newly excluded by the patch")
    per_abbr = {ab: c.execute(f"SELECT count(*) FROM cov WHERE regexp_matches(u, '\\b{ab}\\b')").fetchone()[0]
                for ab in ["TRS", "TRUS", "TRU", "TR", "PTRN"]}
    print("COVERAGE-PER-ABBREV:", _json.dumps(per_abbr))
    cov_sample = [r[0] for r in c.execute(
        f"SELECT entity_name FROM cov ORDER BY hash(concat(entity_name, '|', {seed})) LIMIT 25").fetchall()]
    print("COVERAGE-SAMPLE:", _json.dumps(cov_sample, default=str))
    # TR DECOMPOSITION (review): split TR's newly-excluded into those that ALSO carry a full trust word
    # (\bTRUSTS?\b/\bTRUSTEES?\b — clearly trust context, TR is not load-bearing) vs TR-ONLY (the sole trust
    # signal — the population where TR could be a non-trust business like 'TR SYSTEMS LLC'). Sample the TR-only
    # class so its business-vs-truncated-trust share is a human read, not a guess.
    tr_full = c.execute("SELECT count(*) FROM cov WHERE regexp_matches(u,'\\bTR\\b') "
                        "AND (regexp_matches(u,'\\bTRUSTS?\\b') OR regexp_matches(u,'\\bTRUSTEES?\\b'))").fetchone()[0]
    tr_only = c.execute("SELECT count(*) FROM cov WHERE regexp_matches(u,'\\bTR\\b') "
                        "AND NOT regexp_matches(u,'\\bTRUSTS?\\b') AND NOT regexp_matches(u,'\\bTRUSTEES?\\b')").fetchone()[0]
    print(f"COVERAGE-TR-DECOMP: tr_with_full_trust_word={tr_full} tr_only_signal={tr_only} (TR-only = business-vs-truncated ambiguous)")
    tr_sample = [r[0] for r in c.execute(
        f"SELECT entity_name FROM cov WHERE regexp_matches(u,'\\bTR\\b') "
        f"AND NOT regexp_matches(u,'\\bTRUSTS?\\b') AND NOT regexp_matches(u,'\\bTRUSTEES?\\b') "
        f"ORDER BY hash(concat(entity_name, '|', {seed})) LIMIT 30").fetchall()]
    print("COVERAGE-TR-ONLY-SAMPLE:", _json.dumps(tr_sample, default=str))
    # full top-1000 head for review's real Gate B (the dry-run that ran predated the GATE-B line)
    head = [{"token": r[0], "df": r[1]} for r in c.execute(
        "SELECT token, df FROM tdf ORDER BY df DESC, token LIMIT 1000").fetchall()]
    print("GATE-B-HEAD-FULL:", _json.dumps(head, default=str))
    # GATE C provenance: ONE grouped query, not one-scan-per-token (review flagged 400 scans at n=400).
    # picks -> temp table -> single join to tk -> keep first 3 distinct source names per token.
    c.execute("CREATE TEMP TABLE picks(token VARCHAR)")
    if picks:
        c.executemany("INSERT INTO picks VALUES (?)", [(p,) for p in picks])
    prov_rows = c.execute("""
      WITH j AS (SELECT DISTINCT p.token, tk.entity_name, tk.dataset FROM picks p JOIN tk ON tk.t = p.token),
           r AS (SELECT token, entity_name, dataset,
                        row_number() OVER (PARTITION BY token ORDER BY entity_name, dataset) rn FROM j)
      SELECT token, entity_name, dataset FROM r WHERE rn <= 3 ORDER BY token, rn""").fetchall()
    out = {}
    for tok, name, dset in prov_rows:
        out.setdefault(tok, []).append({"name": name, "dataset": dset})
    print("PROVENANCE (hash-random name-shaped rare tokens df 1..3 -> source entity_names + dataset):")
    print("PROVENANCE-JSON:", _json.dumps(out, default=str))
    for tok, srcs in out.items():
        print(f"  {tok}: {[(s['name'], s['dataset']) for s in srcs]}")
    # TRUST-POPULATION PROBE (review): a UNIFORM sample over all TRUST names is dominated by names the
    # rule already excludes correctly, and dilutes the one stratum that can fail. So sample the failing
    # stratum DIRECTLY, in two parts, each hash-random with the seed recorded.
    # STRATUM A — RESCUED: a TRUST/TRUSTEE name that (i) passes the biz filter so it WOULD be tokenized AND
    # (ii) is_person_vehicle let THROUGH (excluded=FALSE). BOTH conditions are required or the denominator is
    # not the leak population: a whitelist word not in BIZ_RE (CHURCH/HOSPITAL/TITLE) rescues names that were
    # never tokenized, which would dilute the rate DOWN (review #1). With the biz filter, every row here is
    # a real leak candidate. rescued_by uses WL_RE — the SAME constant the macro's whitelist is built from.
    a_rows = c.execute(f"""
      SELECT entity_name, dataset,
             regexp_extract(upper(entity_name), '\\b({WL_RE})\\b', 1) rescued_by
      FROM (SELECT DISTINCT entity_name, dataset FROM {rec_src}
            WHERE entity_name IS NOT NULL
              AND (regexp_matches(upper(entity_name), '\\bTRUSTS?\\b')
                   OR regexp_matches(upper(entity_name), '\\bTRUSTEES?\\b'))
              AND regexp_matches(upper(entity_name), '{BIZ_RE}')
              AND NOT is_person_vehicle(upper(entity_name)))
      ORDER BY hash(concat(entity_name, '|', {seed})) LIMIT 100""").fetchall()
    a_out = [{"name": r[0], "dataset": r[1], "rescued_by": r[2]} for r in a_rows]
    print("TRUST-PROBE-A-RESCUED-JSON:", _json.dumps(a_out, default=str))
    # STRATUM B — ABBREVIATION: TRS/TRUS/TRU/PTRN passes the biz filter but \bTRUSTS?\b never matches it,
    # so is_person_vehicle cannot fire on the trust word at all. Tag is_pv (will be FALSE unless a person
    # marker like FAMILY/ESTATE is independently present) — a person abbreviation-trust with excluded=FALSE
    # is a leak the current rule is structurally blind to.
    b_rows = c.execute(f"""
      SELECT entity_name, dataset, is_person_vehicle(upper(entity_name)) excluded
      FROM (SELECT DISTINCT entity_name, dataset FROM {rec_src}
            WHERE entity_name IS NOT NULL
              AND regexp_matches(upper(entity_name), '\\b(TRS|TRUS|TRU|PTRN)\\b')
              AND regexp_matches(upper(entity_name), '{BIZ_RE}'))
      ORDER BY hash(concat(entity_name, '|', {seed})) LIMIT 60""").fetchall()
    b_out = [{"name": r[0], "dataset": r[1], "excluded": bool(r[2])} for r in b_rows]
    print("TRUST-PROBE-B-ABBREV-JSON:", _json.dumps(b_out, default=str))
    return out


# ---- SERVE-ADDRESS DRIFT (backfill scoping; review, 2026-08-28). NOT the resolution base() -----------------
# store.py's serve base() (extract-to-suffix), renamed serve_* so it does NOT collide with the resolution base()
# in MACROS. MUST stay byte-identical to server/store.py::base or the drift scan counts against the wrong reference.
# qa/test_serve_base_consistency checks the serve_-prefixed chain explicitly (regardless of _EXCLUDE) over a
# suffix-complete derived probe -- run it before trusting this scan (it FAILS on any serve_stdsuf/serve_base drift).
_SERVE_ADDR_MACROS = r"""
CREATE OR REPLACE MACRO serve_collapse(x) AS regexp_replace(upper(trim(x)),'\s+',' ','g');
CREATE OR REPLACE MACRO serve_stdsuf(x) AS regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(x,'\bAVENUE\b','AVE'),'\bSTREET\b','ST'),'\bBOULEVARD\b','BLVD'),'\bDRIVE\b','DR'),'\bROAD\b','RD'),'\bPLACE\b','PL'),'\bCOURT\b','CT'),'\bPARKWAY\b','PKWY'),'\bTERRACE\b','TER');
CREATE OR REPLACE MACRO serve_base(x) AS coalesce(nullif(regexp_extract(serve_stdsuf(serve_collapse(x)),'^(.*\s(?:ST|AVE|AV|BLVD|DR|RD|PL|CT|LN|PKWY|TER|WAY|HWY|SQ|PLZ|CIR|XING|ROW|PATH|PT|TRL|WALK))(?:\s|$)',1),''),serve_stdsuf(serve_collapse(x)));
"""


@app.function(image=img, secrets=[R2], timeout=3600, cpu=16.0, memory=65536)
def serve_addr_drift():
    """Scope the /address serve-drift BACKFILL: per dataset, count served rows whose STORED address_base != store's
    base() recomputed from the raw address -- the rows silently unreachable via /address (the empty-result class).
    Better than ingest provenance (review): it counts the WRONG ROWS directly, not which adapter wrote them.
    POSITIVE CONTROL (review): also count rows where address_base == serve_base(address); a GLOBAL zero there
    means the predicate/shard is broken, NOT that there is no drift -- an empty result is never evidence of absence
    without it. Read-only, returns tiny per-dataset aggregates."""
    import duckdb, datetime, time
    t0 = time.time()
    c = duckdb.connect()
    c.execute("INSTALL httpfs; LOAD httpfs;")
    c.execute(f"SET s3_endpoint='{os.environ['R2_ENDPOINT'].replace('https://','')}';")
    c.execute(f"SET s3_access_key_id='{os.environ['R2_ACCESS_KEY_ID']}';")
    c.execute(f"SET s3_secret_access_key='{os.environ['R2_SECRET_ACCESS_KEY']}';")
    c.execute("SET s3_url_style='path'; SET s3_use_ssl=true;")
    c.execute(_SERVE_ADDR_MACROS)
    c.execute(f"""CREATE TEMP TABLE r AS
      SELECT dataset, address, address_base FROM read_parquet('{REC_ALL}', union_by_name=1)
      WHERE address_base IS NOT NULL AND address_base <> ''""")
    c.execute("""CREATE TEMP TABLE drift AS
      SELECT dataset, count(*) AS n_with_base,
             count(*) FILTER (WHERE address_base <> serve_base(address)) AS n_drift,
             count(*) FILTER (WHERE address_base = serve_base(address)) AS n_match
      FROM r GROUP BY dataset ORDER BY n_drift DESC""")
    rows = [dict(zip([d[0] for d in c.description], row))
            for row in c.execute("SELECT * FROM drift").fetchall()]
    # STRUCTURAL invariant (2026-08-28): every non-null address_base row lands in EXACTLY one bucket,
    # so n_drift + n_match must equal n_with_base per dataset. If it doesn't, a NULL-address population is being
    # compared under SQL three-valued logic (address_base <> serve_base(NULL) is NULL, counted in neither bucket)
    # and silently dropped, so the drift numbers UNDER-count. Assert it so that can't be absorbed unnoticed -- it
    # held perfectly this run, which is exactly why it should be enforced not hand-checked.
    _leak = [d["dataset"] for d in rows if d["n_drift"] + d["n_match"] != d["n_with_base"]]
    assert not _leak, (f"THREE-VALUED-LOGIC LEAK: n_drift+n_match != n_with_base for {_leak[:20]} -- a NULL-address "
                       "population is compared under three-valued logic and dropped from both buckets; drift "
                       "under-counts. Handle NULL address in the predicate before trusting the numbers.")
    tot = c.execute("SELECT sum(n_with_base), sum(n_drift), sum(n_match) FROM drift").fetchone()
    # PER-DATASET positive control (review): a dataset with rows but ZERO address_base==serve_base matches is
    # SUSPICIOUS -- either genuinely 100% drift, or its shard did not attach and its "drift" is an artifact. Flag
    # each; a GLOBAL non-zero control would let one healthy dataset mask a single detached shard.
    control_zero = [d["dataset"] for d in rows if d["n_with_base"] and not d["n_match"]]
    from collections import Counter as _C
    def _band(d):
        r = d["n_drift"] / d["n_with_base"] if d["n_with_base"] else 0
        return "gt40pct" if r > 0.40 else ("lt5pct" if r < 0.05 else "mid_5_40pct")
    bands = dict(_C(_band(d) for d in rows if d["n_with_base"]))
    meta = {"rows_with_address_base": tot[0], "rows_drifted": tot[1], "global_control_matches": tot[2],
            "drift_pct": round((tot[1] or 0) / (tot[0] or 1) * 100, 2), "elapsed_s": round(time.time() - t0, 1),
            "datasets_total": len(rows), "datasets_with_drift": sum(1 for d in rows if d["n_drift"]),
            "n_datasets_control_zero_SUSPICIOUS": len(control_zero), "datasets_control_zero": control_zero[:40],
            "drift_rate_bands": bands,
            # divergence is CONTINUOUS not bimodal (review: driven by per-row address format, not by adapter),
            # so the output is a DISTRIBUTION and the re-ingest THRESHOLD (any drift vs a rate cutoff) is the maintainer's
            # cost-vs-completeness call -- raise it WITH these numbers, since "any drift" likely re-ingests nearly all.
            "THRESHOLD_IS_DREW": "pick a re-ingest cutoff from drift_rate_bands; 'any non-zero' means almost everything"}
    assert (tot[2] or 0) > 0, ("GLOBAL POSITIVE CONTROL FAILED: zero rows anywhere where address_base==serve_base "
                               "-- predicate or shard attach is broken, drift numbers meaningless. See "
                               "datasets_control_zero for per-shard detachment.")
    print("SERVE-ADDR-DRIFT META:", json.dumps(meta, indent=2))
    print("TOP DRIFTING DATASETS:", json.dumps(rows[:25], indent=2, default=str))
    return {"meta": meta, "by_dataset": rows}


@app.local_entrypoint()
def run_serve_drift():
    """modal run ingest/modal_resolution_lake.py::run_serve_drift -- scope the /address backfill (paid scan)."""
    import json as _json
    res = serve_addr_drift.remote()
    print("META:", _json.dumps(res["meta"], indent=2))
    for d in res["by_dataset"][:30]:
        if d["n_drift"]:
            print(f"  {d['dataset']:44} drift={d['n_drift']:>12,} / {d['n_with_base']:>12,}  ({d['n_drift']/d['n_with_base']*100:5.1f}%)")


# ===== P2 ATTACH — shared SQL builders (used by BOTH resolve_dryrun's post-filter measurement AND attach_emit) =====
# The the maintainer-approved "B" config lives in ingest/entity_resolve.ATTACH_CONFIG / LONE_OK; mirrored here as the SINGLE
# place the lake job reads it, so the dry-run MEASURES the exact join the emit RUNS (no second, drifting copy).
# ATTACH_STOP is byte-identical to entity_resolve._STOP (the accepted resolver + review's batteries key on it);
# a divergent stop list would score a different denominator than the R&D fixtures signed off on.
ATTACH_STOP = ("AND THE OF FOR INC LLC LP CO CORP COMPANY GROUP SERVICES SERVICE MANAGEMENT DEVELOPMENT PROPERTIES "
    "PROPERTY HOLDINGS FUND PARTNERS CAPITAL INVESTMENTS REALTY CONSTRUCTION SYSTEMS SOLUTIONS ENTERPRISES "
    "ASSOCIATES NATIONAL AMERICAN GLOBAL STRATEGIC INTERNATIONAL GENERAL STANDARD UNITED FIRST PREMIER ADVANCED "
    "INTEGRATED UNIVERSAL CONSOLIDATED FEDERAL CENTRAL PACIFIC ATLANTIC EQUITY GROWTH INCOME STUDENT HOUSING "
    "RESIDENTIAL COMMERCIAL INDUSTRIAL FEEDER REIT TRUST INVESTORS ADVISORY CREDIT OPPORTUNITIES VENTURES").split()
# Blocking floor T=8.34 is a CHOSEN recall cost (90% of findable pairs retained; the dry-run's band_pairs quantifies
# the other bands). MIN_CONF/CAP/LONE_* are the accepted "B" gate. The prefix filter below is LOSSLESS-for-the-gate
# ON TOP OF the 8.34 floor: it prunes only mid-IDF postings a candidate's rarer token already makes unnecessary.
BLOCK_IDF, MIN_CONF, SINGLE_TOKEN_CAP, LONE_DF_MIN, LONE_IDF_MIN = 8.34, 0.35, 8.0, 3, 12.0
# LONE_OK OFF (2026-08-30): single-shared-token attaches labelled 0.225 precision, Wilson [0.12,0.38], and
# NO df/idf threshold separates true from false (TRUE idf 13.2-15.2 overlaps FALSE 12.1-14.6). So a single distinctive
# token is not enough evidence -- require n_shared>=2. At this scale this is the SAME lever as a shared_mass floor at 10
# (lone tokens are all mass=cap=8; two-token starts at 11.44), so this is implemented once, here, not doubled as a floor.
LONE_OK = False
# MIN_COV_FLOOR: symmetric coverage floor (review's real precision lever). conf is ONE-SIDED (covers only the
# candidate), so a short name buried in a long unrelated anchor scores high; min(cov_cand, cov_anchor) zeroes that
# false population. EMITTED now (min_cov column) but NOT hard-cut: review abstained on the exact cut (0.7 vs 0.8
# turns on rows inside the sample's resolution) pending a joint 150-200 label pass with inter-rater agreement. 0.0 = off.
MIN_COV_FLOOR = 0.0


def _census_freq_rows():
    """{TOKEN: freq_pct} from the SAME public census lists the token_df anti-join uses (server/census_*.json),
    baked into the emit so an ABSENT-but-census token (SMITH) routes to its PUBLIC frequency, NOT the rare-token
    floor -- the person-safety maths (make_token_idf case 2): without it a common surname would score maximally
    distinctive and re-open SMITH PLUMBING<->SMITH ROOFING. Same filter as _census_tokens (given: collision None
    AND freq_pct>=0.001); keep MAX freq (=> MIN idf, the safe direction) when a token is both surname and given."""
    surn = json.load(open("/root/surnames.json")).get("surnames", {})
    givn = json.load(open("/root/given.json")).get("names", [])
    freq = {}
    for k, v in surn.items():
        t = k.upper(); freq[t] = max(freq.get(t, 0.0), float(v))
    for nrec in givn:
        if nrec.get("collision") is None and (nrec.get("freq_pct") or 0) >= 0.001:
            t = nrec["name"].upper(); freq[t] = max(freq.get(t, 0.0), float(nrec["freq_pct"]))
    return list(freq.items())


def _attach_postings_sql(N: int) -> str:
    """SQL that builds the attach's blocking postings, IDENTICAL for dry-run and emit. ASSUMES these already exist:
      recs0(record_id, dataset, nn, ab, sid, is_person),  tdf(token, df, idf),  disc(ab)  [discriminating addrs],
      census_freq(token, freq)  [inserted from _census_freq_rows].
    Produces temp tables:  tokidf, anchored_keys, recs_anon, anchor, anchor_diff, cand, ntok, ndiff, nmass,
    nprefix, cand_post, anchor_post.  cand_post/anchor_post are the token postings whose join = the realized
    candidate pairs (DISTINCT nn,sid). The prefix filter is applied to the CANDIDATE (probe) side only; the anchor
    (indexed) side keeps ALL its high-IDF tokens, so a shared candidate-prefix token always finds its anchor."""
    stop = ",".join(f"'{t}'" for t in ATTACH_STOP)
    FLOOR = f"ln(1 + {N}/1.0)"                       # unseen business token -> flat rare-tail floor (make_token_idf #4)
    cap = SINGLE_TOKEN_CAP
    return f"""
    -- token -> idf, disjoint by construction (census anti-joined OUT of tdf); unseen tokens get NO row -> {FLOOR}.
    CREATE TEMP TABLE tokidf AS
      SELECT token, idf, TRUE AS in_tdf, df FROM tdf
      UNION ALL
      SELECT token, ln(1 + 100.0/freq) AS idf, FALSE AS in_tdf, NULL::BIGINT AS df
        FROM census_freq WHERE token NOT IN (SELECT token FROM tdf);
    -- (nn,ab) discriminating keys that carry a strong id -> the T1 keys that ANCHOR (business, non-person).
    CREATE TEMP TABLE anchored_keys AS
      SELECT DISTINCT r.nn, r.ab FROM recs0 r JOIN disc d ON d.ab = r.ab
      WHERE r.sid IS NOT NULL AND r.nn <> '' AND NOT r.is_person;
    -- anchor = strong id; rep name = the MODE nname over its business records (T1 additions carry a name already
    -- present, so mode-over-sid-records already accounts for them).
    CREATE TEMP TABLE anchor AS
      WITH an AS (SELECT sid, nn, count(*) c FROM recs0
                  WHERE sid IS NOT NULL AND NOT is_person AND nn <> '' GROUP BY sid, nn)
      SELECT sid, arg_max(nn, c) AS rep_nn FROM an GROUP BY sid;
    -- adiff = UNION of the discarded short/_STOP tokens over ALL of the sid's names (the difference signal; union
    -- so a multi-registration anchor that has seen both PL and SE does not refuse a third member carrying PL).
    CREATE TEMP TABLE anchor_diff AS
      SELECT sid, array_agg(DISTINCT tok) AS adiff FROM
        (SELECT a.sid, unnest(string_split(a.nn,' ')) AS tok
         FROM (SELECT DISTINCT sid, nn FROM recs0 WHERE sid IS NOT NULL AND NOT is_person AND nn <> '') a) y
      WHERE length(tok) <= 2 OR tok IN ({stop}) GROUP BY sid;
    -- candidate = a DISTINCT un-anchored business name (its records map back at emit time). Same attach decision
    -- for every un-anchored cluster sharing the name, computed once per name. NO recs_anon 425M second copy of
    -- recs0 (that OOM'd the spill disk at ~half a TB) -- un-anchored = anti-join: no sid AND (nn,ab) not an
    -- anchored key. A record has exactly ONE t1key, so an un-anchored key never shares a sid or key with an anchor.
    CREATE TEMP TABLE cand AS
      SELECT DISTINCT r.nn FROM recs0 r LEFT JOIN anchored_keys ak ON ak.nn = r.nn AND ak.ab = r.ab
      WHERE NOT r.is_person_cand AND NOT r.is_addr_name AND r.nn <> '' AND r.sid IS NULL AND ak.nn IS NULL;
    -- distinct names to tokenize once (anchor reps + candidates)
    CREATE TEMP TABLE names AS
      SELECT DISTINCT rep_nn AS nm FROM anchor WHERE rep_nn <> ''
      UNION SELECT nn AS nm FROM cand;
    -- DISTINCTIVE tokens per name (len>2, not stop) with 4-case idf; ndiff = the complement (short/_STOP) per name.
    -- MUST be UNIQUE on (nm, tok): the score joins ntok TWICE (candidate ct + anchor atk), so a duplicate (nm,tok)
    -- fans shared_tok out k*j and MULTIPLIES shared_mass -> conf>1, a defect review caught (2026-08-30). Duplicates
    -- arise two ways, both closed by the GROUP BY: a token repeated in the NAME (unnest yields it twice), and a
    -- non-unique tokidf (the LEFT JOIN fans out). any_value(idf) is safe -- idf is a function of the token alone.
    CREATE TEMP TABLE ntok AS
      SELECT nm, tok, any_value(idf) AS idf, any_value(in_tdf) AS in_tdf, any_value(df) AS df FROM (
        SELECT x.nm, x.tok, COALESCE(ti.idf, {FLOOR}) AS idf, COALESCE(ti.in_tdf, FALSE) AS in_tdf, ti.df AS df
        FROM (SELECT nm, unnest(string_split(nm,' ')) AS tok FROM names) x
        LEFT JOIN tokidf ti ON ti.token = x.tok
        WHERE length(x.tok) > 2 AND x.tok NOT IN ({stop})
          -- drop PURE-DIGIT and MONTH tokens from the distinctive set (review): 440+440, 305+305, DEC+DEC bridged
          -- garbage in the scoped sample; neither is identity-bearing, and they contaminate the evidence for judging
          -- the rest. length>2 alone kept them ("305", "DEC").
          AND NOT regexp_matches(x.tok, '^[0-9]+$')
          AND x.tok NOT IN ('JAN','FEB','MAR','APR','MAY','JUN','JUL','AUG','SEP','SEPT','OCT','NOV','DEC')
      ) GROUP BY nm, tok;
    CREATE TEMP TABLE ndiff AS
      SELECT nm, array_agg(DISTINCT tok) AS diff FROM
        (SELECT nm, unnest(string_split(nm,' ')) AS tok FROM names) x
      WHERE length(tok) <= 2 OR tok IN ({stop}) GROUP BY nm;
    CREATE TEMP TABLE nmass AS
      SELECT nm, sum(idf) AS cand_mass, count(*) AS ntok FROM ntok GROUP BY nm;
    -- PREFIX FILTER (lossless for conf>=MIN_CONF): keep the highest-capped-IDF tokens until the remaining
    -- (lower) tokens' capped mass alone can no longer reach MIN_CONF*cand_mass -> any qualifying match MUST share
    -- a kept token. belowincl(r) = capped mass of this token and every LOWER one (DESC order, CURRENT..UNBOUNDED).
    CREATE TEMP TABLE nprefix AS
      WITH ranked AS (
        SELECT t.nm, t.tok, t.idf, t.in_tdf, t.df, m.cand_mass,
               sum(least(t.idf, {cap})) OVER (PARTITION BY t.nm
                   ORDER BY least(t.idf, {cap}) DESC, t.df ASC NULLS LAST, t.tok
                   ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS belowincl
        FROM ntok t JOIN nmass m USING (nm))
      SELECT nm, tok, idf, in_tdf, df FROM ranked WHERE belowincl >= {MIN_CONF} * cand_mass;
    -- blocking postings: candidate side = PREFIX tokens that are corpus-present (in_tdf) and above the floor;
    -- anchor side = ALL of the rep's corpus-present above-floor tokens (no prefix prune on the indexed side).
    CREATE TEMP TABLE cand_post AS
      SELECT c.nn AS nn, p.tok AS token FROM cand c JOIN nprefix p ON p.nm = c.nn
      WHERE p.in_tdf AND p.idf >= {BLOCK_IDF};
    CREATE TEMP TABLE anchor_post AS
      SELECT a.sid AS sid, t.tok AS token FROM anchor a JOIN ntok t ON t.nm = a.rep_nn
      WHERE t.in_tdf AND t.idf >= {BLOCK_IDF};
    """


def _attach_t1_groups_sql() -> str:
    """T1 groups: discriminating (nn,ab) cliques of size>=2 as (record_id, t1key) EDGES (clusters derived later).
    Built ONCE (independent of the attach), not per shard.

    GATED WITH is_person_cand, NOT is_person_vehicle (2026-08-28, applying the maintainer's standing rules). T1
    over person-shaped assessor OWNERS is a persisted INDIVIDUAL-NAME->ADDRESS table with parcels clustered under it
    -- which is: the persistent name store owner-name-linkage-scope forbids; a people-search primitive the
    -- business-and-property-only guardrail forbids; a canonical id minted from a withheld name (the re-identification
    -- oracle rebuilt); and people made first-class entities, a different product. Any one is disqualifying. So
    -- person-shaped records do NOT FORM t1 groups. They STILL COUNT toward adf as occupants (a 200-individual-owner
    -- building IS a hub and must size as one) -- that is a separate path, deliberately not filtered here."""
    return """
    CREATE TEMP TABLE t1_groups AS
      WITH g AS (SELECT r.nn, r.ab FROM recs0 r JOIN disc d ON d.ab = r.ab
                 WHERE r.nn <> '' AND NOT r.is_person_cand GROUP BY r.nn, r.ab HAVING count(*) >= 2)
      SELECT r.record_id, r.dataset, r.nn || '@' || r.ab AS t1key, r.nn, r.ab, (r.sid IS NOT NULL) AS anchored,
             r.is_person_cand
      FROM recs0 r JOIN g ON g.nn = r.nn AND g.ab = r.ab
      WHERE NOT r.is_person_cand AND r.nn <> '';
    """


def _attach_t2_schema_sql() -> str:
    """Empty t2_attach the shard loop appends into (created once)."""
    return """
    CREATE TEMP TABLE t2_attach(from_anchor VARCHAR, to_record VARCHAR, dataset VARCHAR, conf DOUBLE,
      cand_name VARCHAR, anchor_name VARCHAR, shared_tokens VARCHAR[], peak_token_idf DOUBLE, shared_mass DOUBLE,
      to_is_person_cand BOOLEAN, cov_anchor DOUBLE, min_cov DOUBLE);
    """


def _attach_score_shard_sql(K: int, k: int, diff_refuse: bool = False) -> str:
    """SCORE + emit for candidate-name shard k of K. SHARDED because the realized (nn,sid) pair set is billions
    lake-wide, so materializing shared_tok for ALL pairs at once OOMs the spill disk (335GB seen). hash(nn)%K puts
    every occurrence of a candidate name in ONE shard, and best-anchor is per-nn, so each shard is self-contained
    and the union over shards is byte-identical to the unsharded result -- no cross-shard aggregation. Each shard
    materializes ~1/K of shared_tok. ASSUMES _attach_postings_sql's tables + an empty t2_attach exist. diff_refuse
    DEFAULTS OFF to match committed ATTACH_CONFIG ("B"): the short/_STOP mutual-exclusivity refusal is NOT shipped
    (it would drop the canonical GREYSTAR MANAGEMENT<->GREYSTAR RESIDENTIAL true positive); exposed as a flag."""
    cap = SINGLE_TOKEN_CAP
    refuse_clause = ("""
        AND NOT (
          len(list_filter(coalesce(cd.diff, []::VARCHAR[]), x -> NOT list_contains(coalesce(ad.adiff, []::VARCHAR[]), x))) > 0
          AND len(list_filter(coalesce(ad.adiff, []::VARCHAR[]), x -> NOT list_contains(coalesce(cd.diff, []::VARCHAR[]), x))) > 0)"""
        if diff_refuse else "")
    # LONE_OK off (review) -> require n_shared>=2. MIN_COV_FLOOR emitted-not-cut (0.0 default -> the >=0.0 is inert).
    lone_gate = "ps.n_shared >= 2 OR (ps.n_shared = 1 AND ps.any_lone_ok)" if LONE_OK else "ps.n_shared >= 2"
    return f"""
    -- anchor mass = the anchor rep's total distinctive-token idf (analogue of cand_mass), for SYMMETRIC coverage.
    CREATE OR REPLACE TEMP TABLE amass AS
      SELECT a.sid, sum(t.idf) AS anchor_mass FROM anchor a JOIN ntok t ON t.nm = a.rep_nn GROUP BY a.sid;
    CREATE TEMP TABLE pairs AS SELECT DISTINCT c.nn, a.sid FROM cand_post c JOIN anchor_post a USING (token)
      WHERE (hash(c.nn) % {K}) = {k};
    CREATE TEMP TABLE shared_tok AS
      SELECT p.nn, p.sid, ct.tok, ct.idf, ct.in_tdf, ct.df
      FROM pairs p
      JOIN ntok ct ON ct.nm = p.nn
      JOIN anchor a ON a.sid = p.sid
      JOIN ntok atk ON atk.nm = a.rep_nn AND atk.tok = ct.tok;
    CREATE TEMP TABLE pair_score AS
      SELECT nn, sid, count(*) AS n_shared, sum(least(idf, {cap})) AS shared_mass,
             bool_or(in_tdf AND df >= {LONE_DF_MIN} AND idf >= {LONE_IDF_MIN}) AS any_lone_ok,
             array_agg(tok ORDER BY idf DESC) AS shared_tokens, max(idf) AS peak_idf
      FROM shared_tok GROUP BY nn, sid;
    -- conf = coverage of the CANDIDATE (one-sided). cov_anchor = coverage of the ANCHOR. min_cov = symmetric coverage,
    -- review's precision lever: a short name buried in a long unrelated anchor has high conf but low cov_anchor.
    CREATE TEMP TABLE kept AS
      SELECT ps.nn, ps.sid, round(ps.shared_mass / m.cand_mass, 3) AS conf,
             round(ps.shared_mass / am.anchor_mass, 3) AS cov_anchor,
             least(round(ps.shared_mass / m.cand_mass, 3), round(ps.shared_mass / am.anchor_mass, 3)) AS min_cov,
             ps.n_shared, ps.shared_tokens, ps.peak_idf, ps.shared_mass
      FROM pair_score ps JOIN nmass m ON m.nm = ps.nn JOIN amass am ON am.sid = ps.sid
      LEFT JOIN ndiff cd ON cd.nm = ps.nn LEFT JOIN anchor_diff ad ON ad.sid = ps.sid
      WHERE ({lone_gate})
        AND round(ps.shared_mass / m.cand_mass, 3) >= {MIN_CONF}
        AND least(round(ps.shared_mass / m.cand_mass, 3), round(ps.shared_mass / am.anchor_mass, 3)) >= {MIN_COV_FLOOR}{refuse_clause};
    -- best anchor per candidate name = row with max (conf, sid). Done with a WINDOW pick, NOT arg_max(list, struct):
    -- arg_max returning a LIST value (shared_tokens VARCHAR[]) keyed by a STRUCT segfaults DuckDB 1.1.3 in-process --
    -- the crash that killed the monolith AND a 1/96 sub-shard (size-independent -> operation, not volume, the maintainer
    -- 2026-08-30). row_number()/QUALIFY selects the winning row's own list column, so no complex-type arg_max exists.
    -- SELECT the best anchor per candidate by min_cov DESC (review + contention measurement 2026-08-30): conf DESC
    -- == shared_mass DESC within a partition (cand_mass is constant), so conf carries NO anchor-side signal and ties
    -- break arbitrarily on sid -- measured 46% of contested candidates pick a DIFFERENT anchor under the two keys.
    -- min_cov breaks toward the anchor the match covers symmetrically (the tighter one), conf/sid as sub-tiebreaks.
    CREATE TEMP TABLE best AS
      SELECT nn, sid, conf, cov_anchor, min_cov, shared_tokens, peak_idf, shared_mass
      FROM kept QUALIFY row_number() OVER (PARTITION BY nn ORDER BY min_cov DESC, conf DESC, sid DESC) = 1;
    INSERT INTO t2_attach
      SELECT b.sid AS from_anchor, r.record_id AS to_record, r.dataset, b.conf,
             r.nn AS cand_name, an.rep_nn AS anchor_name, b.shared_tokens, round(b.peak_idf, 2) AS peak_token_idf,
             round(b.shared_mass, 3) AS shared_mass, r.is_person_cand AS to_is_person_cand, b.cov_anchor, b.min_cov
      FROM best b
      JOIN recs0 r ON r.nn = b.nn
      LEFT JOIN anchored_keys ak ON ak.nn = r.nn AND ak.ab = r.ab
      JOIN anchor an ON an.sid = b.sid
      WHERE r.sid IS NULL AND ak.nn IS NULL AND NOT r.is_person_cand AND NOT r.is_addr_name;
    DROP TABLE pairs; DROP TABLE shared_tok; DROP TABLE pair_score; DROP TABLE best;
    """
    # NOTE: `kept` is intentionally NOT dropped inside the SQL -- score_shard asserts its (nn,sid) uniqueness (the
    # invariant the QUALIFY row-pick relies on, review) BEFORE the R2 write, then drops it.


@app.function(image=img, secrets=[R2], timeout=5400, cpu=16.0, memory=131072)
def resolve_dryrun(sample_rate: float = 0.005, seed: int = 1,
                   token_df_key: str = "staging/resolution/token_df.parquet",
                   idf_bands: str = "7.13,8.34,12.0", variant_rate_max: float = 0.05):
    """P2 DRY RUN (review design + review, 2026-08-28). SAMPLE ONLY THE EXPENSIVE PART. The address hub floor
    and the attach blocking cost are single GROUP BYs over the FULL lake (like the 310s drift scan): that makes the
    floor REAL (so lift is interpretable), the pair counts EXACT (so the cap is tuned on the real number, not a
    40,000x extrapolation of a sample_rate^2 product), and the in-region ratio come from the full distribution so
    THIS RUN FREEZES the cutoff instead of deferring it. Only T0+T1 connected-components runs on the 0.5% entity-
    sample. STRONG_ID_CONFLICTS is CONSERVATIVE by construction: a disabled/loose floor only INCREASES the chance
    two conflicting strong ids co-merge, so 0 here is STRONGER evidence plain-CC is safe at 425M than a faithful
    run. Blocking cap is an IDF threshold (df is N-relative); idf>=12==df<=77 leaves the whole lone_ok single-token
    path untouched. Postings counted by DISTINCT NAME (reps, not records). Metrics only, no gold write."""
    import duckdb, json, time
    from collections import defaultdict
    t0 = time.time(); thr = int(sample_rate * 1_000_000); bands = [float(x) for x in idf_bands.split(",")]
    STOP = ("AND THE OF FOR INC LLC LP CO CORP COMPANY GROUP SERVICES SERVICE MANAGEMENT HOLDINGS PARTNERS FUND "
            "TRUST REALTY PROPERTIES PROPERTY CAPITAL INVESTMENTS INVESTORS DEVELOPMENT EQUITY VENTURES ENTERPRISES "
            "SOLUTIONS SYSTEMS ASSOCIATES NATIONAL AMERICAN INTERNATIONAL GLOBAL FIRST GENERAL UNITED FEDERAL CREDIT "
            "RESIDENTIAL HOUSING STUDENT INCOME GROWTH OPPORTUNITIES STRATEGIC PREMIER STANDARD UNIVERSAL INTEGRATED "
            "ADVANCED ADVISORY CONSOLIDATED CONSTRUCTION COMMERCIAL INDUSTRIAL PACIFIC ATLANTIC CENTRAL FEEDER REIT").split()
    stop_sql = ",".join(f"'{t}'" for t in STOP)
    c = duckdb.connect()
    c.execute("INSTALL httpfs; LOAD httpfs;")
    c.execute(f"SET s3_endpoint=\'{os.environ['R2_ENDPOINT'].replace('https://','')}\';")
    c.execute(f"SET s3_access_key_id=\'{os.environ['R2_ACCESS_KEY_ID']}\';")
    c.execute(f"SET s3_secret_access_key=\'{os.environ['R2_SECRET_ACCESS_KEY']}\';")
    c.execute("SET s3_url_style=\'path\'; SET s3_use_ssl=true;")
    # SPILL TO DISK, don't OOM (2026-08-28): DuckDB reads HOST /proc/meminfo, not the cgroup limit, so its default
    # memory_limit (80% of host RAM) far exceeds the 128GB container and it never spills -> OOM-kill. Pin the limit
    # below the container and point temp_directory at ephemeral disk so the big token-explosion windows spill.
    c.execute("SET memory_limit='105GB'; SET temp_directory='/tmp/duckdb_spill'; SET max_temp_directory_size='400GB';")
    c.execute(MACROS)
    c.execute(f"CREATE MACRO samp(k, t) AS (hash(concat({seed},\'|\',k)) % 1000000) < t;")
    N = 12_509_009
    c.execute(f"CREATE TEMP TABLE tdf AS SELECT token, df, ln(1 + {N}/df) AS idf FROM read_parquet(\'s3://{BUCKET}/{token_df_key}\')")
    c.execute(f"""CREATE TEMP TABLE sidmap AS
      SELECT record_id, canonical_entity_id AS sid FROM read_parquet(\'{CMAP_ALL}\', hive_partitioning=1, union_by_name=1)
      WHERE regexp_matches(canonical_entity_id, \'^(UEI|EIN|CIK|LEI|DUNS):\')""")
    c.execute(f"""CREATE TEMP TABLE recs0 AS
      SELECT r.record_id, r.dataset, nname(r.entity_name) AS nn, base(r.address) AS ab, s.sid AS sid,
             is_person_vehicle(upper(r.entity_name)) AS is_person
      FROM read_parquet(\'{REC_ALL}\', union_by_name=1) r LEFT JOIN sidmap s USING (record_id)
      WHERE r.entity_name IS NOT NULL AND r.entity_name <> \'\'""")
    n_lake = c.execute("SELECT count(*) FROM recs0").fetchone()[0]

    # (a) FULL-LAKE hub floor input: distinct NAMES and distinct STRONG-IDS per address (business only)
    c.execute("""CREATE TEMP TABLE adf AS SELECT ab, count(DISTINCT nn) AS n_names, count(DISTINCT sid) AS n_sids
      FROM recs0 WHERE ab <> \'\' AND NOT is_person GROUP BY ab""")
    # MERGE-GROUP PURITY by FULL-LAKE n_names (review correction, 2026-08-28). The T1 unit is a mergeable
    # (nn, ab) group; its only risk is spanning >1 entity, which requires two entities to share a NORMALIZED NAME
    # (the variant/multi-entity metrics measured things T1 never does and INVERT at lake scale). Purity is
    # measurable only on strong-id records, but the BUCKET is the address's FULL-LAKE distinct-name count via the
    # adf JOIN -- NOT recomputed from the strong-id subset, or a 100-name hub shows ~3 under 3.31% anchored and the
    # curve flattens by construction. Extended deep into the tail: the floor earns its keep in the hub tail no
    # formal fixture contains. Impure = >1 distinct sid of the SAME kind (count distinct sid > count distinct kind).
    c.execute("""CREATE TEMP TABLE mg AS
      SELECT nn, ab, (count(DISTINCT sid) > count(DISTINCT split_part(sid,':',1))) AS impure
      FROM recs0 WHERE sid IS NOT NULL AND NOT is_person AND nn <> '' AND ab <> ''
      GROUP BY nn, ab HAVING count(*) >= 2""")
    purity = c.execute("""
      SELECT CASE WHEN a.n_names<=8 THEN lpad(CAST(a.n_names AS VARCHAR),4,'0')
                  WHEN a.n_names<=20 THEN '0009-20' WHEN a.n_names<=50 THEN '0021-50'
                  WHEN a.n_names<=200 THEN '0051-200' WHEN a.n_names<=1000 THEN '0201-1000' ELSE '1000+' END AS band,
             min(a.n_names) lo, max(a.n_names) hi, count(*) g,
             count(*) FILTER (WHERE m.impure) f
      FROM mg m JOIN adf a ON a.ab = m.ab GROUP BY 1 ORDER BY 1""").fetchall()
    addr_dist = [{"band": b, "n_names_lo": lo, "n_names_hi": hi, "groups": g, "false": f,
                  "false_rate": round(f/max(1,g), 5)} for b, lo, hi, g, f in purity]
    # per-n_names to find the KNEE (review: where impurity STARTS genuinely rising). FREEZE = smallest n_names
    # with >=200 groups AND false_rate > 1%; if the curve stays flat into the tail, cutoff stays None and the
    # floor's justification is JOIN-COST/hub-blowup (the 1.67B band-pairs finding), not precision -- stated, not assumed.
    fine = c.execute("""SELECT a.n_names, count(*) g, count(*) FILTER (WHERE m.impure) f
      FROM mg m JOIN adf a ON a.ab = m.ab GROUP BY a.n_names ORDER BY a.n_names""").fetchall()
    cutoff = None
    for nn_, g, f in fine:
        if g >= 200 and f / g > 0.01:
            cutoff = nn_; break
    cutoff_basis = f"impurity knee (>=200 groups, false_rate>1%) at n_names={cutoff}" if cutoff else \
        "FLAT to the tail -> floor justified by join-cost/hub-blowup, not precision (see band-pairs)"
    if cutoff is None:
        cutoff = 20  # provisional join-cost cutoff pending the band-pairs-vs-n_names tradeoff; NOT a precision pick

    # (b) FULL-LAKE blocking cost: distinct-NAME anchored/un-anchored postings per token (reps, not records),
    #     token present in token_df, length>2, NOT a stop word (uncapped totals would be stop-inflated otherwise).
    c.execute(f"""CREATE TEMP TABLE tok_side AS
      SELECT t.tok, i.idf, count(DISTINCT t.nn) FILTER (WHERE t.anchored) AS n_anch,
             count(DISTINCT t.nn) FILTER (WHERE NOT t.anchored) AS n_unanch
      FROM (SELECT nn, sid IS NOT NULL AS anchored, unnest(string_split(nn,\' \')) AS tok
            FROM recs0 WHERE nn <> \'\' AND NOT is_person) t
      JOIN tdf i ON i.token = t.tok
      WHERE length(t.tok) > 2 AND t.tok NOT IN ({stop_sql}) GROUP BY t.tok, i.idf""")
    band_pairs = {}
    for b in bands:
        p = c.execute("SELECT coalesce(sum(n_anch * n_unanch),0), count(*) FROM tok_side WHERE idf >= ?", [b]).fetchone()
        band_pairs[f"idf>={b}"] = {"candidate_pairs_EXACT": int(p[0]), "tokens": p[1]}

    # NOTE: the post-filter realized join size is measured by the SEPARATE lightweight `join_probe` function (it
    # only builds postings, so it does not compound this run's already-heavy purity+tok_side+sample memory into an
    # OOM). Run join_probe(cutoff) after this freezes the cutoff, before the emit.

    # 0.5% ENTITY-SAMPLE: only the resolution is sampled. T1 uses the FULL-LAKE frozen floor -> floor is REAL.
    c.execute(f"""CREATE TEMP TABLE recs AS SELECT * FROM recs0 WHERE NOT is_person AND (
        (sid IS NOT NULL AND samp(sid, {thr})) OR (sid IS NULL AND samp(record_id, {thr})))""")
    rows = c.execute(f"""WITH disc AS (SELECT ab FROM adf WHERE n_names < {cutoff})
      SELECT r.record_id, r.sid, CASE WHEN r.nn<>\'\' AND d.ab IS NOT NULL THEN r.nn || \'@\' || r.ab END AS t1key
      FROM recs r LEFT JOIN disc d ON d.ab = r.ab""").fetchall()
    n_recs = len(rows); n_anchored = sum(1 for _, s, _ in rows if s)
    parent = {}
    def find(x):
        parent.setdefault(x, x)
        while parent[x] != x:
            parent[x] = parent[parent[x]]; x = parent[x]
        return x
    def union(a, b):
        ra, rb = find(a), find(b)
        if ra != rb: parent[ra] = rb
    for rid, sid, t1key in rows:
        parent.setdefault(("r", rid), ("r", rid))
        if sid: union(("r", rid), ("s", sid))
        if t1key: union(("r", rid), ("k", t1key))
    comp_sids = defaultdict(set); comp_recs = defaultdict(int)
    for rid, sid, t1key in rows:
        root = find(("r", rid)); comp_recs[root] += 1
        if sid: comp_sids[root].add(sid)
    kd = lambda s: s.split(":", 1)[0]
    conflicts = [r for r, sids in comp_sids.items()
                 if any(len({x for x in sids if kd(x) == k}) > 1 for k in {kd(x) for x in sids})]
    n_components = len(set(find(("r", rid)) for rid, *_ in rows))
    n_multi = sum(1 for n in comp_recs.values() if n > 1)
    lift = round(sum(n for n in comp_recs.values() if n > 1) / max(1, n_recs), 4)

    meta = {"lake_records": n_lake, "sample_rate": sample_rate, "records_sampled": n_recs,
            "anchored_sampled": n_anchored, "elapsed_s": round(time.time() - t0, 1),
            "FROZEN_addr_cutoff": cutoff, "cutoff_basis": cutoff_basis,
            "merge_group_purity_by_n_names": addr_dist,
            "candidate_pairs_by_idf_band_FULL_LAKE_EXACT": band_pairs,
            "sample_components": n_components, "sample_multi_record_components": n_multi,
            "sample_resolution_lift_REAL_FLOOR": lift,
            "STRONG_ID_CONFLICTS_conservative": len(conflicts),
            "conflict_examples": [sorted(comp_sids[r])[:4] for r in conflicts[:5]]}
    # PERSIST to R2 so the result survives a local-client disconnect (the print alone is lost if `modal run` is
    # killed mid-flight; this run is scan-heavy and long, so a stdout-only result is fragile). Quarantine key.
    try:
        import boto3
        boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"],
                     aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
                     aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"]).put_object(
            Bucket=BUCKET, Key="staging/resolution_quarantine/dryrun/_dryrun_meta.json",
            Body=json.dumps(meta, default=str).encode())
    except Exception as e:
        print("WARN: dry-run meta R2 persist failed:", e)
    print("P2-DRYRUN-META:", json.dumps(meta, indent=2, default=str))
    return meta


@app.local_entrypoint()
def run_dryrun(sample_rate: float = 0.005, seed: int = 1):
    """modal run ingest/modal_resolution_lake.py::run_dryrun -- P2 dry run (0.5% entity-sample, paid)."""
    import json as _json
    print("META:", _json.dumps(resolve_dryrun.remote(sample_rate=sample_rate, seed=seed), indent=2, default=str))


@app.function(image=img, secrets=[R2], timeout=5400, cpu=16.0, memory=131072)
def floor_calibration():
    """ADDRESS-FLOOR CALIBRATION on CLUSTER SIZE, not precision (2026-08-28). The merge-group purity
    curve retired the PRECISION rationale for the hub floor (impurity is flat-to-decreasing in n_names, and the
    conflict guard rejects what impurity flags). The floor's real job is bounding MAX CLUSTER SIZE: one (nn,ab)
    group at a registered-agent mega-hub absorbing tens of thousands of records into a single false 'entity'.
    A per-GROUP rate cannot see that (harm is per-RECORD); and purity only sees strong-id records (3.31%), blind to
    the assessor/OpenAddresses mass that makes hubs dangerous. So this measures, over the FULL lake:
      (1) the (nn,ab) GROUP-SIZE distribution by full-lake n_names band over ALL business non-person records (max,
          p99, p999) -- where max group size goes superlinear is the defensible cluster-size cutoff;
      (2) fraction of RECORDS in an impure group by band (strong-id subset -- the measurable half, stated as such).
    Metrics only. Persists to R2 so a client disconnect can't lose it."""
    import duckdb, time, boto3, json as _json
    t0 = time.time()
    c = duckdb.connect()
    c.execute("INSTALL httpfs; LOAD httpfs;")
    c.execute(f"SET s3_endpoint='{os.environ['R2_ENDPOINT'].replace('https://','')}';")
    c.execute(f"SET s3_access_key_id='{os.environ['R2_ACCESS_KEY_ID']}';")
    c.execute(f"SET s3_secret_access_key='{os.environ['R2_SECRET_ACCESS_KEY']}';")
    c.execute("SET s3_url_style='path'; SET s3_use_ssl=true;")
    c.execute("SET memory_limit='105GB'; SET temp_directory='/tmp/duckdb_spill'; SET max_temp_directory_size='400GB';")
    c.execute(MACROS)
    c.execute(f"""CREATE TEMP TABLE sidmap AS
      SELECT record_id, canonical_entity_id AS sid FROM read_parquet('{CMAP_ALL}', hive_partitioning=1, union_by_name=1)
      WHERE regexp_matches(canonical_entity_id, '^(UEI|EIN|CIK|LEI|DUNS):')""")
    # narrow recs0 (no record_id -- unused here, ~40% narrower to cut memory after the recs0 interrupt).
    c.execute(f"""CREATE TEMP TABLE recs0 AS
      SELECT nname(r.entity_name) AS nn, base(r.address) AS ab, s.sid AS sid,
             is_person_vehicle(upper(r.entity_name)) AS is_person
      FROM read_parquet('{REC_ALL}', union_by_name=1) r LEFT JOIN sidmap s USING (record_id)
      WHERE r.entity_name IS NOT NULL AND r.entity_name <> '' AND coalesce(r.dataset_type,'') <> 'address_point'""")
    c.execute("""CREATE TEMP TABLE adf AS SELECT ab, count(DISTINCT nn) AS n_names
      FROM recs0 WHERE ab <> '' AND NOT is_person GROUP BY ab""")
    # nname LAKE-WIDE record frequency -- to test review's shape-(c): a big (nn,ab) group needs a COMMON NAME,
    # which is a property of the NAME not the address. If the biggest groups are common names at ordinary
    # addresses, address occupancy is the wrong predictor and the guard belongs on group composition.
    c.execute("""CREATE TEMP TABLE nnfreq AS SELECT nn, count(*) AS nn_records
      FROM recs0 WHERE nn <> '' AND NOT is_person GROUP BY nn""")
    # (1) (nn,ab) groups over ALL business non-person records (what T1 merges), WITH the strong-id ENTITY COUNT per
    # group (review: record count cannot separate benign LILLY-at-scale (many records, ONE entity) from harm
    # (one name, MANY entities); n_sid is the measurable half of entity count, stated as a lower bound).
    c.execute("""CREATE TEMP TABLE gsize AS SELECT nn, ab, count(*) AS sz,
      count(DISTINCT sid) AS n_sid, count(DISTINCT split_part(sid,':',1)) AS n_kind
      FROM recs0 WHERE nn <> '' AND ab <> '' AND NOT is_person GROUP BY nn, ab""")
    band_case = ("""CASE WHEN a.n_names<=8 THEN lpad(CAST(a.n_names AS VARCHAR),4,'0')
        WHEN a.n_names<=20 THEN '0009-20' WHEN a.n_names<=50 THEN '0021-50' WHEN a.n_names<=200 THEN '0051-200'
        WHEN a.n_names<=1000 THEN '0201-1000' WHEN a.n_names<=10000 THEN '1001-10k' ELSE '10k+' END""")
    size_by_band = [dict(band=r[0], n_names_lo=r[1], n_names_hi=r[2], n_groups=r[3], max_group=r[4],
                         p99_group=round(r[5], 1), p999_group=round(r[6], 1), records=r[7],
                         max_entities_n_sid=r[8], groups_multi_entity=r[9]) for r in c.execute(f"""
      SELECT {band_case} band, min(a.n_names) lo, max(a.n_names) hi, count(*) g, max(gz.sz) mx,
             quantile_cont(gz.sz,0.99) p99, quantile_cont(gz.sz,0.999) p999, sum(gz.sz) recs,
             max(gz.n_sid) mxsid, count(*) FILTER (WHERE gz.n_sid>1) gmulti
      FROM gsize gz JOIN adf a ON a.ab=gz.ab GROUP BY 1 ORDER BY 1""").fetchall()]
    # fine per-n_names MAX group size + MAX entity count, low tail, to see where each goes superlinear (shape a/b/c)
    fine_max = [dict(n_names=r[0], n_groups=r[1], max_group=r[2], p999_group=round(r[3], 1), max_entities=r[4])
                for r in c.execute("""
      SELECT a.n_names, count(*) g, max(gz.sz) mx, quantile_cont(gz.sz,0.999) p999, max(gz.n_sid) mxsid
      FROM gsize gz JOIN adf a ON a.ab=gz.ab WHERE a.n_names<=60 GROUP BY a.n_names ORDER BY a.n_names""").fetchall()]
    # top-40 by RECORD size, WITH entity count + nname freq + addr occupancy (review expects these dominated by
    # benign one-entity groups -- LILLY at scale -- so n_sid should be ~1 here).
    top_by_records = [dict(nn=r[0], ab=r[1], group_size=r[2], n_sid=r[3], n_kind=r[4], addr_n_names=r[5],
                           nn_lakewide_records=r[6]) for r in c.execute("""
      SELECT g.nn, g.ab, g.sz, g.n_sid, g.n_kind, a.n_names, f.nn_records
      FROM gsize g JOIN adf a ON a.ab=g.ab JOIN nnfreq f ON f.nn=g.nn ORDER BY g.sz DESC LIMIT 40""").fetchall()]
    # top-40 by ENTITY count (n_sid) -- the ACTUAL harm objects: one name+address spanning many distinct strong ids.
    top_by_entities = [dict(nn=r[0], ab=r[1], group_size=r[2], n_sid=r[3], n_kind=r[4], addr_n_names=r[5],
                            nn_lakewide_records=r[6]) for r in c.execute("""
      SELECT g.nn, g.ab, g.sz, g.n_sid, g.n_kind, a.n_names, f.nn_records
      FROM gsize g JOIN adf a ON a.ab=g.ab JOIN nnfreq f ON f.nn=g.nn
      WHERE g.n_sid>1 ORDER BY g.n_sid DESC, g.sz DESC LIMIT 40""").fetchall()]
    # (2) RECORD-level impurity by band on the strong-id subset (the measurable half)
    c.execute("""CREATE TEMP TABLE mg2 AS
      SELECT nn, ab, count(*) AS sz_sid, (count(DISTINCT sid) > count(DISTINCT split_part(sid,':',1))) AS impure
      FROM recs0 WHERE sid IS NOT NULL AND NOT is_person AND nn<>'' AND ab<>'' GROUP BY nn, ab HAVING count(*)>=2""")
    rec_impurity = [dict(band=r[0], sid_records_in_ge2=r[1], sid_records_in_impure=r[2],
                         record_impurity_frac=round(r[2]/max(1, r[1]), 5)) for r in c.execute(f"""
      SELECT {band_case} band, sum(m.sz_sid) tot, sum(m.sz_sid) FILTER (WHERE m.impure) imp
      FROM mg2 m JOIN adf a ON a.ab=m.ab GROUP BY 1 ORDER BY 1""").fetchall()]

    out = {"lake_records": c.execute("SELECT count(*) FROM recs0").fetchone()[0],
           "basis": "cluster-size bound (NOT precision) -- floor caps max (nn,ab) group size at hub collision",
           "group_size_by_n_names_band": size_by_band, "fine_max_group_by_n_names_le60": fine_max,
           "top40_by_records": top_by_records, "top40_by_entity_count_n_sid": top_by_entities,
           "record_impurity_by_band_STRONGID_SUBSET": rec_impurity,
           "note_entity_count": "n_sid = distinct strong ids in the group = entity count LOWER BOUND (strong-id "
                                "records are 3.31%; a no-sid group's true entity count is unmeasurable here)",
           "elapsed_s": round(time.time() - t0, 1)}
    try:
        boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"], aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
                     aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"]).put_object(
            Bucket=BUCKET, Key="staging/resolution_quarantine/dryrun/_floor_calibration.json",
            Body=_json.dumps(out, default=str).encode())
    except Exception as e:
        print("WARN: floor_calibration R2 persist failed:", e)
    print("P2-FLOOR-CALIBRATION:", _json.dumps(out, indent=2, default=str))
    return out


@app.local_entrypoint()
def run_floor_calibration():
    """modal run ingest/modal_resolution_lake.py::run_floor_calibration -- cluster-size floor calibration (paid)."""
    import json as _json
    print("META:", _json.dumps(floor_calibration.remote(), indent=2, default=str))


@app.function(image=img, secrets=[R2], timeout=1800, cpu=8.0, memory=32768)
def person_probe(datasets: str, cap: int = 30000):
    """CHEAP person-population probe (2026-08-28): for each dataset, sample entity_names and apply the
    SINGLE-SOURCE v2 classifier (store._MACROS, imported not copied) to report what share is person-shaped and by
    which predicate. Answers 'is cthru LAST,FIRST (looks_personal catches it) or bare two-word (nothing does)',
    which decides how much SOURCE-level exclusion vs the general v2 gate is needed -- and validates the store
    integration mechanically before wiring it into the emit. Reads partition paths directly (cheap); per-dataset
    try/except so a wrong id doesn't kill the probe."""
    import duckdb, sys, json as _json
    sys.path.insert(0, "/root")
    import store
    c = duckdb.connect()
    c.execute("INSTALL httpfs; LOAD httpfs;")
    c.execute(f"SET s3_endpoint='{os.environ['R2_ENDPOINT'].replace('https://','')}';")
    c.execute(f"SET s3_access_key_id='{os.environ['R2_ACCESS_KEY_ID']}';")
    c.execute(f"SET s3_secret_access_key='{os.environ['R2_SECRET_ACCESS_KEY']}';")
    c.execute("SET s3_url_style='path'; SET s3_use_ssl=true;")
    c.execute(store._MACROS)   # v2 person/biz classifier, single-sourced from serve
    out = {}
    for d in [x.strip() for x in datasets.split(",") if x.strip()]:
        enc = d.replace(":", "%3A")
        P = f"s3://{BUCKET}/pubquery/served_p/records/dataset={enc}/*.parquet"
        try:
            c.execute(f"CREATE OR REPLACE TEMP TABLE s AS SELECT entity_name en FROM read_parquet('{P}', union_by_name=1) "
                      f"WHERE entity_name IS NOT NULL AND entity_name <> '' USING SAMPLE {cap} ROWS (reservoir, 42)")
        except Exception as e:
            out[d] = {"error": str(e)[:120]}; continue
        n = c.execute("SELECT count(*) FROM s").fetchone()[0]
        if not n:
            out[d] = {"sampled": 0}; continue
        row = c.execute("""SELECT
            avg(looks_personal(en)::INT), avg(person_shape(en)::INT), avg(has_person_marker(en)::INT),
            avg(junk_noise(en)::INT), avg(last_comma_first(en)::INT), avg(is_biz_safe(en)::INT),
            avg((looks_personal(en) OR person_shape(en) OR has_person_marker(en) OR junk_noise(en))::INT)
          FROM s""").fetchone()
        ex = [{"name": r[0], "personal": bool(r[1]), "shape": bool(r[2]), "lastfirst": bool(r[3])}
              for r in c.execute("""SELECT en, looks_personal(en), person_shape(en), last_comma_first(en)
                FROM s ORDER BY hash(en) LIMIT 18""").fetchall()]
        out[d] = {"sampled": n, "looks_personal": round(row[0], 4), "person_shape": round(row[1], 4),
                  "has_person_marker": round(row[2], 4), "junk_noise": round(row[3], 4),
                  "last_comma_first": round(row[4], 4), "is_biz_safe": round(row[5], 4),
                  "v2_person_ANY": round(row[6], 4), "examples": ex}
    print("P2-PERSON-PROBE:", _json.dumps(out, indent=2, default=str))
    return out


@app.local_entrypoint()
def run_person_probe(datasets: str):
    """modal run ...::run_person_probe --datasets 'cthru...,controllerdata...' -- cheap v2 person-population probe."""
    import json as _json
    print("META:", _json.dumps(person_probe.remote(datasets=datasets), indent=2, default=str))


@app.function(image=img, secrets=[R2], timeout=600)
def review_gold(gold_prefix: str = "staging/resolution_quarantine/gold"):
    """OUTPUT-GATE review harness (see qa/resolution/OUTPUT_GATE_PREREG.md). Pulls _resolution_meta.json +
    _attach_sample.json from R2 and renders the pre-registered gate report: the person-safety controls, the lift, and
    -- the mechanized part -- classifies every sampled attach by the three pre-identified failure classes so section-3
    hand-labeling starts from a tagged list, not raw pairs. Read-only; safe to run the instant the gold lands."""
    import boto3, json as _json, re
    s3 = boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"],
                      aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
                      aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])
    def _get(key):
        return _json.loads(s3.get_object(Bucket=BUCKET, Key=f"{gold_prefix}/{key}")["Body"].read())
    meta = _get("_resolution_meta.json")
    samp = _get("_attach_sample.json")

    def _classify(cand, anchor, shared):
        # the three pre-identified irreducible classes (counted separately, not held against the mechanism)
        toks = shared if isinstance(shared, list) else []
        blob = f"{cand} || {anchor}"
        if re.search(r"\bA SERIES OF\b|\bSERIES\b", blob):
            return "series_llc"
        if re.match(r"^[A-Z]+ [A-Z]+$", cand or "") and re.match(r"^[A-Z]+ [A-Z]+$", anchor or ""):
            return "bare_two_word"
        # place-token heuristic: a shared token that is a common US place/geography word (coarse -- a starting list)
        PLACES = {"NORTH","SOUTH","EAST","WEST","CITY","COUNTY","LAKE","RIVER","PARK","VALLEY","SPRINGS","BEACH",
                  "HILL","HILLS","MOUNTAIN","PORT","BAY","ISLAND","CREEK","RIDGE","GROVE","HEIGHTS","STATE","AMERICA",
                  "NATIONAL","CENTRAL","PACIFIC","ATLANTIC","TEXAS","FLORIDA","CAROLINA","DAKOTA","VIRGINIA"}
        if any(t in PLACES for t in toks):
            return "place_token"
        return "review"

    def _tag(pairs):
        out, counts = [], {}
        for p in pairs:
            cls = _classify(p.get("cand"), p.get("anchor"), p.get("shared"))
            counts[cls] = counts.get(cls, 0) + 1
            out.append({**p, "class": cls})
        return counts, out

    rand_counts, rand_tagged = _tag(samp.get("sample", []))
    lone_counts, lone_tagged = _tag(samp.get("lone_token_sample", []))
    lift = meta.get("resolution_lift_vs_baseline", {})
    report = {
        "GATE_1_person_safety": {
            "t1_carried_person": meta.get("t1_carried_person_ASSERTED_ZERO", meta.get("t1_person_leak_v2_ASSERTED_ZERO")),
            "t2_carried_person": meta.get("t2_carried_person_ASSERTED_ZERO", meta.get("t2_person_leak_v2_ASSERTED_ZERO")),
            "candidate_names_excluded_by_person_gate": meta.get("candidate_names_excluded_by_person_gate"),
            "coowner_diagnostic_EXPECTED_nonzero": meta.get("t2_shared_id_person_coowner_DIAGNOSTIC"),
            "residual_bare_two_word_UPPER_BOUND": meta.get("residual_bare_two_word_leak_UPPER_BOUND")},
        "GATE_2_lift": {"lake_records_scanned": meta.get("lake_records_scanned"),
            "t1_records": meta.get("t1_records"), "t1_groups": meta.get("t1_groups"),
            "t1_groups_multi": meta.get("t1_groups_multi"), "t2_attachments": meta.get("t2_attachments"),
            "t2_distinct_candidates": meta.get("t2_distinct_candidates"),
            "t2_distinct_anchors": meta.get("t2_distinct_anchors"),
            "t2_lone_token_attachments": meta.get("t2_lone_token_attachments"), "lift_vs_baseline": lift},
        "GATE_3_precision_random60_class_counts": rand_counts,
        "GATE_3_precision_lone40_class_counts": lone_counts,
        "GATE_4_shared_mass_histogram": meta.get("shared_mass_histogram"),
        "GATE_4_low_mass_sample_n": len(meta.get("low_shared_mass_sample_for_floor", [])),
        "GATE_5_admission_flagged": meta.get("admission_flagged_and_auto_excluded"),
        "GATE_6_t1_hub": {"max_group_size": meta.get("t1_max_group_size"),
            "groups_over_1000": meta.get("t1_groups_over_1000"), "size_hist": meta.get("t1_group_size_hist")},
        "conf_histogram": meta.get("conf_histogram"),
        "SAMPLE_random_tagged": rand_tagged, "SAMPLE_lone_tagged": lone_tagged,
    }
    print("REVIEW-GOLD:", _json.dumps(report, indent=2, default=str))
    return report


@app.local_entrypoint()
def run_review_gold(gold_prefix: str = "staging/resolution_quarantine/gold"):
    """modal run ingest/modal_resolution_lake.py::run_review_gold -- pull the gold + render the pre-registered gate
    report (qa/resolution/OUTPUT_GATE_PREREG.md) with the sample pre-classified by failure class. Run when gold lands."""
    import json as _json
    print("REPORT:", _json.dumps(review_gold.remote(), indent=2, default=str))


@app.function(image=img, secrets=[R2], timeout=3600, cpu=16.0, memory=131072)
def review_gold_deep(gold_prefix: str = "staging/resolution_quarantine/gold",
                     postings_prefix: str = "staging/resolution_quarantine/postings",
                     seed: int = 1, t1_sample_n: int = 120):
    """DEEP output-gate review (qa/resolution/OUTPUT_GATE_PREREG.md, reconciled with review). Computes the
    POST-HOC controls that live in the raw grain, and PUBLISHES the frozen T1 label sample BEFORE anyone labels
    (protocol: freeze -> blind -> inter-rater agreement -> reconcile). Read-only over persisted artifacts; needs no
    re-run. Emits everything to `{gold_prefix}/_review_deep.json` + the frozen sample to `_t1_label_sample.json`."""
    import boto3, json as _json, hashlib
    s3 = boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"],
                      aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
                      aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])
    c = _duck_r2(classifier=True, mem="105GB")
    import store as _store
    # D3: person_rule_hash = sha1 of the executed classifier macro surface. The hash is a function of the IMPORTING
    # PROCESS'S ENVIRONMENT (store.py:621 appends _V2_SQL only if PQ_CLASSIFIER_V2==1), not of the code alone, so
    # "producer computes, reviewer matches" can agree on a WRONG answer if both run under V1 (review). Instead we
    # pre-registered BOTH reference values (independently recomputed by review AND review, both checkouts agree):
    #   V1 (PQ_CLASSIFIER_V2 unset): len 16,755, sha1 efdf552899e2
    #   V2 (PQ_CLASSIFIER_V2=1):     len 136,590, sha1 83aa6d1e18e1
    # The artifact's hash SELECTS between them. len is emitted as a robust 2nd signal (8x apart): a hash matching
    # NEITHER but len near 136,590 is a store.py VERSION diff with V2 on -- a different finding from V1-vs-V2, which a
    # bare hash could never distinguish (a hash says two things differ, never why).
    _CLS_REF = {"efdf552899e2": ("V1", 16755), "83aa6d1e18e1": ("V2", 136590)}
    person_rule_hash = hashlib.sha1(_store._MACROS.encode("utf-8")).hexdigest()[:12]
    person_macros_len = len(_store._MACROS)
    if person_rule_hash in _CLS_REF:
        classifier_selected = _CLS_REF[person_rule_hash][0]
    elif abs(person_macros_len - 136590) < abs(person_macros_len - 16755):
        classifier_selected = "V2-BUT-STORE-VERSION-CHANGED (hash matches neither ref, len near V2)"
    else:
        classifier_selected = "UNKNOWN (hash + len match no reference -- investigate before signing person section)"
    p = f"s3://{BUCKET}/{postings_prefix}"
    g = f"s3://{BUCKET}/{gold_prefix}"
    # large single-file gold parquets via boto3 download (httpfs 403s on big R2 objects); recs0 partitioned = httpfs glob.
    for tbl, key in (("t1_groups", f"{gold_prefix}/t1_groups.parquet"), ("t2_attach", f"{gold_prefix}/t2_attach.parquet")):
        s3.download_file(BUCKET, key, f"/tmp/{tbl}.parquet")
        c.execute(f"CREATE TEMP TABLE {tbl} AS SELECT * FROM read_parquet('/tmp/{tbl}.parquet')")
    c.execute(f"""CREATE TEMP TABLE recs0 AS SELECT record_id, dataset, nn, ab, sid, is_person, is_person_cand,
                  biz_safe, is_addr_name FROM read_parquet('{p}/recs0/*/*.parquet')""")
    meta = _json.loads(s3.get_object(Bucket=BUCKET, Key=f"{gold_prefix}/_resolution_meta.json")["Body"].read())
    n_lake = meta.get("lake_records_scanned")

    # D4: carried-vs-rejoin DISAGREEMENT count -- claim: equals the multi-owner co-owner population (~2,034,589).
    d4_disagree = c.execute("""SELECT count(*) FROM t1_groups g JOIN recs0 r
        ON r.record_id=g.record_id AND r.dataset=g.dataset WHERE r.is_person_cand""").fetchone()[0]
    d4_worked_person_excluded = [dict(dataset=r[0], record_id=r[1], business_in_t1=r[2], person_coowner=r[3]) for r in c.execute("""
        SELECT g.dataset, g.record_id, any_value(g.nn), any_value(r.nn)
        FROM t1_groups g JOIN recs0 r ON r.record_id=g.record_id AND r.dataset=g.dataset
        WHERE r.is_person_cand AND r.nn <> g.nn GROUP BY g.dataset, g.record_id LIMIT 5""").fetchall()]

    # SUB-SHARD INVARIANT (review verified 0/200k, confirmed here in the ARTIFACT): each candidate name lands in ONE
    # sub-shard (split is on hash(nn)%k_total, on nn itself), so it gets ONE best anchor. If a name leaked into two
    # sub-shards it would carry >1 distinct from_anchor -- a silent duplicate no gate catches (rows plausible, person
    # leak still 0). Must be 0. A UBIGINT (unsigned) hash + k_total % 24 == 0 are what make it hold.
    multi_anchor_candidates, distinct_cand_names = c.execute("""SELECT
        count(*) FILTER (WHERE n_anchor > 1), count(*)
        FROM (SELECT cand_name, count(DISTINCT from_anchor) n_anchor FROM t2_attach GROUP BY cand_name)""").fetchone()

    # D6/D7: lift per-record AND per-distinct-name; negative control on a low-anchor dataset.
    touched_records = c.execute("""SELECT count(*) FROM (
        SELECT DISTINCT dataset, record_id FROM t1_groups
        UNION SELECT DISTINCT dataset, to_record FROM t2_attach)""").fetchone()[0]
    touched_names = c.execute("""SELECT count(DISTINCT nn) FROM (
        SELECT nn FROM t1_groups UNION ALL SELECT cand_name AS nn FROM t2_attach)""").fetchone()[0]
    lake_names = c.execute("SELECT count(DISTINCT nn) FROM recs0 WHERE nn <> ''").fetchone()[0]
    lift = {"per_record": {"touched": touched_records, "of": n_lake,
                           "share": round(touched_records / n_lake, 4) if n_lake else None},
            "per_distinct_name": {"touched": touched_names, "of": lake_names,
                                  "share": round(touched_names / lake_names, 4) if lake_names else None},
            "t0_baseline_share": 0.0433}
    # negative control: the dataset with the LOWEST anchored share (>=25k recs) should show ~0 attach rate.
    neg = c.execute("""WITH d AS (SELECT dataset, count(*) n, avg((sid IS NOT NULL)::INT) anch FROM recs0 GROUP BY 1 HAVING count(*)>=25000)
        SELECT d.dataset, d.n, round(d.anch,4), coalesce(a.n_att,0),
               round(coalesce(a.n_att,0)::DOUBLE / d.n, 5)
        FROM d LEFT JOIN (SELECT dataset, count(*) n_att FROM t2_attach GROUP BY 1) a ON a.dataset=d.dataset
        ORDER BY d.anch ASC LIMIT 5""").fetchall()
    neg_control = [dict(dataset=r[0], records=r[1], anchored_share=r[2], attachments=r[3], attach_rate=r[4]) for r in neg]

    # D8: T1 size histogram SPLIT by has_strong_id_anchor (un-anchored large group = the dangerous class).
    c.execute("""CREATE TEMP TABLE t1sz AS SELECT t1key, count(*) sz, bool_or(anchored) has_anchor,
                 any_value(nn) nn, any_value(ab) ab FROM t1_groups GROUP BY t1key""")
    size_by_anchor = [dict(has_anchor=bool(r[0]), band=r[1], groups=r[2]) for r in c.execute("""
        SELECT has_anchor, CASE WHEN sz<=2 THEN '2' WHEN sz<=5 THEN '3-5' WHEN sz<=20 THEN '6-20'
          WHEN sz<=100 THEN '21-100' WHEN sz<=1000 THEN '101-1000' ELSE '1000+' END band, count(*)
        FROM t1sz GROUP BY 1,2 ORDER BY 1,2""").fetchall()]

    # PUBLISH the FROZEN T1 label sample (stratified anchored/un-anchored), members attached, BEFORE anyone labels.
    half = max(1, t1_sample_n // 2)
    frozen = []
    for stratum, flag in (("anchored", "has_anchor"), ("un_anchored", "NOT has_anchor")):
        rows = c.execute(f"""SELECT t1key, sz, nn, ab FROM t1sz WHERE {flag} AND sz >= 2
            ORDER BY hash(concat({seed},'|',t1key)) LIMIT {half}""").fetchall()
        for t1key, sz, nn, ab in rows:
            members = [m[0] for m in c.execute(
                "SELECT DISTINCT dataset || ':' || record_id FROM t1_groups WHERE t1key = ? LIMIT 25", [t1key]).fetchall()]
            frozen.append({"t1key": t1key, "stratum": stratum, "size": sz, "nn": nn, "ab": ab, "members": members})
    frozen_manifest = {"seed": seed, "n": len(frozen), "label_classes": ["TRUE", "PLACE", "SERIES", "GENERIC", "UNKNOWABLE"],
                       "protocol": "freeze->blind->inter-rater agreement->reconcile; UNKNOWABLE never counts as pass",
                       "frozen_sha1": hashlib.sha1(_json.dumps([f["t1key"] for f in frozen], sort_keys=True).encode()).hexdigest()[:12],
                       "rows": frozen}

    report = {"sub_shard_invariant_multi_anchor_candidates": multi_anchor_candidates,
              "sub_shard_invariant_distinct_cand_names": distinct_cand_names,   # the denominator: 0/<n>, not a bare 0
              "sub_shard_invariant_note": f"MUST be 0 of {distinct_cand_names} candidates: >0 means a name landed in >1 sub-shard -> duplicate best-anchors, silent t2 inflation no gate catches. review proved the HASH property (same nn -> same sub-shard); this is the full-population OUTPUT check that closes the gap to it.",
              "person_rule_hash": person_rule_hash, "person_macros_len": person_macros_len,
              "classifier_selected_by_artifact": classifier_selected,
              "classifier_references": {"V1": "efdf552899e2/16755", "V2": "83aa6d1e18e1/136590"},
              "person_rule_hash_note": "hash SELECTS between pre-registered V1/V2 refs (both checkouts agree); len is the 2nd signal for a store-version diff. Serve flag (hosted.py:795 default '0') stays open with the maintainer -- NOT resolved here.",
              "D4_carried_vs_rejoin_disagreement": d4_disagree,
              "D4_claim": "should EQUAL the co-owner population (~2,034,589); review checks independently",
              "D4_worked_person_excluded_business_retained": d4_worked_person_excluded,
              "lift": lift, "negative_control_lowest_anchor_datasets": neg_control,
              "t1_size_hist_by_anchor": size_by_anchor,
              "t1_label_sample_frozen_sha1": frozen_manifest["frozen_sha1"], "t1_label_sample_n": len(frozen)}
    s3.put_object(Bucket=BUCKET, Key=f"{gold_prefix}/_review_deep.json", Body=_json.dumps(report, default=str).encode())
    s3.put_object(Bucket=BUCKET, Key=f"{gold_prefix}/_t1_label_sample.json", Body=_json.dumps(frozen_manifest, default=str).encode())
    print("REVIEW-GOLD-DEEP:", _json.dumps(report, indent=2, default=str))
    print(f"frozen T1 label sample ({len(frozen)} groups, sha1 {frozen_manifest['frozen_sha1']}) -> {gold_prefix}/_t1_label_sample.json")
    return report


@app.local_entrypoint()
def run_review_gold_deep(gold_prefix: str = "staging/resolution_quarantine/gold"):
    """modal run ...::run_review_gold_deep -- deep post-hoc controls + publish the FROZEN T1 label sample. Run when gold lands."""
    import json as _json
    print("REPORT:", _json.dumps(review_gold_deep.remote(gold_prefix=gold_prefix), indent=2, default=str))


@app.function(image=img, secrets=[R2], timeout=1800, cpu=8.0, memory=32768)
def defect_probe(gold_prefix: str = "staging/resolution_quarantine/gold"):
    """Reads the emitted t2_attach gold and measures the two remaining defects review said to MEASURE not assume:
    (1) ADDRESS-shaped candidates (leading house number AND a street suffix -- the base() conjunction) BY dataset,
        to find whether it is a concentrated UPSTREAM adapter bug (fix at source like address_point) or spread thin;
    (2) whether low-distinctiveness bridges are already ranked DOWN by conf -- conf + peak_token_idf cross-tab, so a
        place/generic stoplist is only bought against a measured need, not on feel."""
    import duckdb, json as _json
    c = duckdb.connect()
    c.execute("INSTALL httpfs; LOAD httpfs;")
    c.execute(f"SET s3_endpoint='{os.environ['R2_ENDPOINT'].replace('https://','')}';")
    c.execute(f"SET s3_access_key_id='{os.environ['R2_ACCESS_KEY_ID']}';")
    c.execute(f"SET s3_secret_access_key='{os.environ['R2_SECRET_ACCESS_KEY']}';")
    c.execute("SET s3_url_style='path'; SET s3_use_ssl=true;")
    c.execute(f"CREATE TEMP TABLE t2 AS SELECT * FROM read_parquet('s3://{BUCKET}/{gold_prefix}/t2_attach.parquet')")
    ADDR = (r"regexp_matches(cand_name, '^[0-9]') AND regexp_matches(cand_name, "
            r"'\b(ST|STREET|AVE|AVENUE|AV|DR|DRIVE|RD|ROAD|LN|LANE|BLVD|CT|COURT|PL|PLACE|WAY|CIR|TER|HWY|PKWY|SQ|"
            r"TRL|PLZ|CV|XING|PT|LOOP|TRAIL|CIRCLE|COVE)\b')")
    total = c.execute("SELECT count(*) FROM t2").fetchone()[0]
    addr_n = c.execute(f"SELECT count(*) FROM t2 WHERE {ADDR}").fetchone()[0]
    addr_by_ds = [dict(dataset=r[0], addr_shaped_attach=r[1], avg_conf=round(r[2], 3)) for r in c.execute(
        f"SELECT dataset, count(*), avg(conf) FROM t2 WHERE {ADDR} GROUP BY dataset ORDER BY 2 DESC LIMIT 20").fetchall()]
    addr_samples = [r[0] for r in c.execute(
        f"SELECT DISTINCT cand_name FROM t2 WHERE {ADDR} ORDER BY hash(cand_name) LIMIT 20").fetchall()]
    # conf distribution by peak_token_idf band -- low-distinctiveness (place/generic) bridges should be low-conf.
    conf_by_idf = [dict(peak_idf_band=r[0], attach=r[1], p50_conf=round(r[2], 3), p90_conf=round(r[3], 3)) for r in c.execute("""
        SELECT CASE WHEN peak_token_idf<9 THEN '<9 (common)' WHEN peak_token_idf<11 THEN '9-11'
                    WHEN peak_token_idf<13 THEN '11-13' ELSE '13+ (rare)' END band, count(*),
               quantile_cont(conf,0.5), quantile_cont(conf,0.9)
        FROM t2 GROUP BY 1 ORDER BY 1""").fetchall()]
    out = {"t2_total": total, "address_shaped_attach": addr_n,
           "address_shaped_pct": round(100.0 * addr_n / max(1, total), 2),
           "address_shaped_by_dataset": addr_by_ds, "address_shaped_samples": addr_samples,
           "conf_by_peak_idf_band": conf_by_idf}
    print("P2-DEFECT-PROBE:", _json.dumps(out, indent=2, default=str))
    return out


@app.local_entrypoint()
def run_defect_probe(gold_prefix: str = "staging/resolution_quarantine/gold"):
    import json as _json
    print("META:", _json.dumps(defect_probe.remote(gold_prefix=gold_prefix), indent=2, default=str))


@app.function(image=img, secrets=[R2], timeout=5400, cpu=16.0, memory=131072)
def join_probe(addr_cutoff: int, token_df_key: str = "staging/resolution/token_df.parquet"):
    """LIGHTWEIGHT post-filter join-size probe (2026-08-28). Builds ONLY recs0 + adf + the attach postings (NO
    purity/tok_side/sample/gold), so it measures the realized join without the dry-run's compounded memory. Reports
    the multiplicity sum(n_cand_post * n_anchor_post) over shared tokens = the exact work the emit's token join
    streams at T=8.34 AFTER the lossless prefix filter -- the number that says whether the emit fits, vs the 62.8B
    raw band. Takes the FROZEN cutoff from the dry run. Persists to R2 so a client disconnect can't lose it."""
    import duckdb, time, boto3
    t0 = time.time()
    c = duckdb.connect()
    c.execute("INSTALL httpfs; LOAD httpfs;")
    c.execute(f"SET s3_endpoint='{os.environ['R2_ENDPOINT'].replace('https://','')}';")
    c.execute(f"SET s3_access_key_id='{os.environ['R2_ACCESS_KEY_ID']}';")
    c.execute(f"SET s3_secret_access_key='{os.environ['R2_SECRET_ACCESS_KEY']}';")
    c.execute("SET s3_url_style='path'; SET s3_use_ssl=true;")
    c.execute("SET memory_limit='105GB'; SET temp_directory='/tmp/duckdb_spill'; SET max_temp_directory_size='400GB';")
    c.execute(MACROS)
    N = int(c.execute(f"SELECT any_value(total_docs) FROM read_parquet('s3://{BUCKET}/{token_df_key}')").fetchone()[0])
    c.execute(f"CREATE TEMP TABLE tdf AS SELECT token, df, ln(1 + {N}/df) AS idf "
              f"FROM read_parquet('s3://{BUCKET}/{token_df_key}')")
    c.execute(f"""CREATE TEMP TABLE sidmap AS
      SELECT record_id, canonical_entity_id AS sid FROM read_parquet('{CMAP_ALL}', hive_partitioning=1, union_by_name=1)
      WHERE regexp_matches(canonical_entity_id, '^(UEI|EIN|CIK|LEI|DUNS):')""")
    c.execute(f"""CREATE TEMP TABLE recs0 AS
      SELECT r.record_id, r.dataset, nname(r.entity_name) AS nn, base(r.address) AS ab, s.sid AS sid,
             is_person_vehicle(upper(r.entity_name)) AS is_person
      FROM read_parquet('{REC_ALL}', union_by_name=1) r LEFT JOIN sidmap s USING (record_id)
      WHERE r.entity_name IS NOT NULL AND r.entity_name <> '' AND coalesce(r.dataset_type,'') <> 'address_point'""")
    c.execute("""CREATE TEMP TABLE adf AS SELECT ab, count(DISTINCT nn) AS n_names
      FROM recs0 WHERE ab <> '' AND NOT is_person GROUP BY ab""")
    c.execute(f"CREATE TEMP TABLE disc AS SELECT ab FROM adf WHERE n_names < {addr_cutoff}")
    c.execute("CREATE TEMP TABLE census_freq(token VARCHAR, freq DOUBLE)")
    c.executemany("INSERT INTO census_freq VALUES (?, ?)", _census_freq_rows())
    c.execute(_attach_postings_sql(N))
    join_mult, join_tokens = c.execute("""
      SELECT coalesce(sum(cp.n * ap.n), 0), count(*) FROM
        (SELECT token, count(*) n FROM cand_post GROUP BY token) cp
        JOIN (SELECT token, count(*) n FROM anchor_post GROUP BY token) ap USING (token)""").fetchone()
    out = {"FROZEN_addr_cutoff": addr_cutoff, "token_df_total_docs": N,
           "realized_join_multiplicity": int(join_mult), "shared_tokens": int(join_tokens),
           "cand_postings": c.execute("SELECT count(*) FROM cand_post").fetchone()[0],
           "anchor_postings": c.execute("SELECT count(*) FROM anchor_post").fetchone()[0],
           "cand_names": c.execute("SELECT count(*) FROM cand").fetchone()[0],
           "anchor_names": c.execute("SELECT count(*) FROM anchor WHERE rep_nn <> ''").fetchone()[0],
           "distinct_pairs_est_note": "multiplicity >= distinct pairs (a pair sharing k tokens counts k times)",
           "elapsed_s": round(time.time() - t0, 1)}
    try:
        boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"], aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
                     aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"]).put_object(
            Bucket=BUCKET, Key="staging/resolution_quarantine/dryrun/_join_probe.json",
            Body=json.dumps(out, default=str).encode())
    except Exception as e:
        print("WARN: join_probe R2 persist failed:", e)
    print("P2-JOIN-PROBE:", json.dumps(out, indent=2, default=str))
    return out


@app.local_entrypoint()
def run_join_probe(addr_cutoff: int):
    """modal run ingest/modal_resolution_lake.py::run_join_probe --addr-cutoff N -- realized join-size probe (paid)."""
    import json as _json
    print("META:", _json.dumps(join_probe.remote(addr_cutoff=addr_cutoff), indent=2, default=str))


@app.function(image=img, secrets=[R2], timeout=28800, cpu=16.0, memory=204800)
def attach_emit(addr_cutoff: int, seed: int = 1, dry_datasets: str = "",
                token_df_key: str = "staging/resolution/token_df.parquet",
                out_prefix: str = "staging/resolution_quarantine/gold"):
    """P2 EMIT — the resolution GOLD (2026-08-28). Consumes the promoted token_df + the FROZEN address
    cutoff (from the dry run; passed in, NOT recomputed -- pre-registration) and writes the resolved EDGES:
      t1_groups.parquet   (record_id, t1key, nn, ab, anchored)   -- discriminating (nn,ab) cliques, size>=2
      t2_attach.parquet    (from_anchor, to_record, dataset, conf, cand_name, anchor_name, shared_tokens, peak_token_idf)
    Clusters are DERIVED downstream by union-find over these + the T0 canonical_map; a bad rule is fixed by
    re-deriving, never re-ingesting. QUARANTINE WRITE: out_prefix is a quarantine (deletable), NOT the serve path;
    nothing consumes it until the output gate is reviewed. Person/withheld records (is_person_vehicle) are excluded
    from BOTH anchors and candidates at generation -- the attach never publishes a masked-person linkage.
    Serve integration is a SEPARATE, later gate and is NOT performed here."""
    import duckdb, datetime, time, boto3
    t0 = time.time()
    snapshot = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    c = duckdb.connect()
    c.execute("INSTALL httpfs; LOAD httpfs;")
    c.execute(f"SET s3_endpoint='{os.environ['R2_ENDPOINT'].replace('https://','')}';")
    c.execute(f"SET s3_access_key_id='{os.environ['R2_ACCESS_KEY_ID']}';")
    c.execute(f"SET s3_secret_access_key='{os.environ['R2_SECRET_ACCESS_KEY']}';")
    c.execute("SET s3_url_style='path'; SET s3_use_ssl=true;")
    # SPILL TO DISK, don't OOM: DuckDB reads HOST /proc/meminfo not the cgroup limit, so pin memory_limit below the
    # 200GB container and spill to ephemeral disk. RAM raised (128->200GB) + recs_anon eliminated after the emit
    # exhausted the 372GB spill disk building a 2nd 425M-row table; more fits in RAM now so less spills.
    c.execute("SET memory_limit='185GB'; SET temp_directory='/tmp/duckdb_spill'; SET max_temp_directory_size='360GB';")
    # v2 person/biz classifier, SINGLE-SOURCED from serve (store._MACROS), executed BEFORE the resolution MACROS so
    # nname/base/censusfold/is_person_vehicle win for the shared names while store's person predicates (looks_personal,
    # person_shape, has_person_marker, junk_noise) remain. Imported, never copied -- the resolution person gate can't
    # fork from serve's. store's person macros operate on upper(x) directly (no collapse/base dependency), so this
    # ordering can't cross-contaminate the address twins.
    import sys as _sys
    os.environ["PQ_CLASSIFIER_V2"] = "1"   # store._MACROS appends _V2_SQL (v2_person_override + line-606 is_biz_safe)
    _sys.path.insert(0, "/root")           # ONLY when this is set at import; without it we'd silently run v1 base.
    import store as _store
    assert "v2_person_override" in _store._MACROS, "PQ_CLASSIFIER_V2 not honored -- store._MACROS lacks v2 layer"
    c.execute(_store._MACROS)
    c.execute(MACROS)
    # ASSERT the LIVE is_biz_safe is the line-606 composition (is_biz_safe_v1 AND NOT v2_person_override), not the
    # line-266 one that lacks the override -- store._MACROS defines both and the later wins by execution order, but
    # inherit-by-ordering is exactly the macro-order gotcha (review), so assert it. Non-vacuous: a person+biz name
    # like SMITH FAMILY TRUST trips v2_person_override, so if 266 were live this would go RED.
    _bad = c.execute("""SELECT count(*) FROM (SELECT unnest(['SMITH FAMILY TRUST','JOHN A DOE LLC',
        'MARY JONES PROPERTIES LLC','ACME WIDGETS INC','ROBERT A JOHNSON TRUST','WELLS FARGO BANK NA']) x)
      WHERE is_biz_safe(x) <> (is_biz_safe_v1(x) AND NOT v2_person_override(x))""").fetchone()[0]
    assert _bad == 0, "LIVE is_biz_safe is NOT the line-606 (v2_person_override) composition -- macro order wrong"
    # N = token_df's own total_docs (read, not hardcoded) so the IDF matches the table that built it.
    N = int(c.execute(f"SELECT any_value(total_docs) FROM read_parquet('s3://{BUCKET}/{token_df_key}')").fetchone()[0])
    c.execute(f"CREATE TEMP TABLE tdf AS SELECT token, df, ln(1 + {N}/df) AS idf "
              f"FROM read_parquet('s3://{BUCKET}/{token_df_key}')")
    dsets = [d.strip() for d in dry_datasets.split(",") if d.strip()]
    # sidmap + adf ALWAYS read the FULL lake. Scoping is a dataset FILTER on the records (rec_where), NOT a scoped
    # parquet path: a scoped path errors on a dataset with no partition, and (firm) the REFERENCE TABLES
    # the rules read -- adf (address floor) and token_df (IDF) -- MUST stay full-lake or the floor collapses and T1
    # over-merges. So a scoped run reads the full lake for adf/sidmap and filters only the attach INPUT records.
    cmap_src = f"read_parquet('{CMAP_ALL}', hive_partitioning=1, union_by_name=1)"
    rec_src = f"read_parquet('{REC_ALL}', union_by_name=1)"
    rec_where = ""
    if dsets:
        ds_in = ",".join("'" + d.replace("'", "''") + "'" for d in dsets)
        rec_where = f"AND r.dataset IN ({ds_in})"
    c.execute(f"""CREATE TEMP TABLE sidmap AS
      SELECT record_id, canonical_entity_id AS sid FROM {cmap_src}
      WHERE regexp_matches(canonical_entity_id, '^(UEI|EIN|CIK|LEI|DUNS):')""")
    # EXCLUDE address_point datasets from the NAME graph (2026-08-28): OpenAddresses (~152M / 36% of the
    # lake) sets entity_name = the ADDRESS STRING itself ("123 MAIN ST, UNIT 4, SPRINGFIELD, IL"), so those rows
    # pass NOT-is_person AND nn<>'' and would enter the attach as "businesses" whose tokens (MAIN/FRANKLIN/PARK)
    # collide with real company names -- a correctness bug AND the worst 36% of the footprint (every row a distinct
    # long string, inflating the distinct-nname cardinality the postings build explodes on). dataset_type is the
    # canonical field (OA adapter sets DATASET_TYPE='address_point'); coalesce keeps datasets that predate the field.
    # is_person = is_person_vehicle (trust/estate) -> ANCHORS, adf, t1 (unchanged). is_person_cand = the v2 shape
    # gate -> CANDIDATES only (review's asymmetric posture 2026-08-28): hard-exclude person-shaped CANDIDATES
    # (a person-shaped candidate attaching is either the harm or a sole-prop->entity link the standing rule bars
    # regardless, so no legitimate loss), but do NOT layer the shape gate on anchors (a strong id is affirmative
    # registration that outranks name shape, and the candidate gate already closes every person->entity edge, so the
    # GLEIF ~13% person_shape cost is never paid). Bare-two-word individuals still leak on the candidate side = the
    # eponymous-business wall, recorded as accepted cost, not chased.
    # v2 person/biz predicates are PURE FUNCTIONS of the name, so evaluate them ONCE PER DISTINCT entity_name and
    # join the flags back -- NOT per record (2026-08-28). The lake is ~5x more records than distinct
    # names (~425M vs ~85M), so per-record evaluation runs the same regex-heavy verdict five times over on average,
    # a new cost on a path that has already died twice at full scale. namflags is small and built once (before the
    # shard loop), so it also caches naturally across shards the way anchor postings do. Byte-identical result.
    # biz_safe = is_biz_SAFE (NOT the broad is_biz vocab regex, which fires on person-heavy TRUST/REALTY and would
    # defeat the admission gate). Raw entity_name throughout (the v2 macros apply upper themselves).
    c.execute(f"""CREATE TEMP TABLE namflags AS
      SELECT en, is_person_vehicle(upper(en)) AS is_person,
             (is_person_vehicle(upper(en)) OR looks_personal(en) OR person_shape(en)
              OR has_person_marker(en) OR junk_noise(en) OR v2_person_override(en)) AS is_person_cand,
             is_biz_safe(en) AS biz_safe,
             -- is_addr_name (2026-08-29): an ADDRESS written into entity_name ("1071 LEESVILLE AVE"),
             -- 0.93% of attaches spread across 5 datasets (epa/fl/cthru/gleif/la), moderate-HIGH conf so the score
             -- does NOT rank it down. CANDIDATE-only shape rule (never touches an anchor like "14TH STREET
             -- INVESTOR"): the base() conjunction inverted = BARE leading house number ('^[0-9]+ ', so "4TH AVENUE
             -- ASSOCIATES" is SPARED -- 4 then TH, no space) AND a street suffix. Small honest cost (a real
             -- "1600 PENNSYLVANIA AVE LLC" goes, and that name IS address-derived).
             (regexp_matches(en, '^[0-9]+ ') AND regexp_matches(upper(en),
                '\\b(ST|STREET|AVE|AVENUE|AV|DR|DRIVE|RD|ROAD|LN|LANE|BLVD|CT|COURT|PL|PLACE|WAY|CIR|CIRCLE|TER|'
                'TERRACE|HWY|PKWY|SQ|TRL|TRAIL|PLZ|PLAZA|CV|COVE|XING|CROSSING|PT|POINT|LOOP)\\b')) AS is_addr_name
      FROM (SELECT DISTINCT r.entity_name AS en FROM {rec_src} r
            WHERE r.entity_name IS NOT NULL AND r.entity_name <> ''
              AND coalesce(r.dataset_type,'') <> 'address_point' {rec_where})""")
    c.execute(f"""CREATE TEMP TABLE recs0 AS
      SELECT r.record_id, r.dataset, nname(r.entity_name) AS nn, base(r.address) AS ab, s.sid AS sid,
             f.is_person, f.is_person_cand, f.biz_safe, f.is_addr_name
      FROM {rec_src} r LEFT JOIN sidmap s USING (record_id) JOIN namflags f ON f.en = r.entity_name
      WHERE r.entity_name IS NOT NULL AND r.entity_name <> '' AND coalesce(r.dataset_type,'') <> 'address_point' {rec_where}""")
    n_lake = c.execute("SELECT count(*) FROM recs0").fetchone()[0]
    # adf = the address hub floor, FULL-LAKE always. When scoped, recs0 is a subset so adf reads the full lake
    # independently (its own scan) -- scoping adf would collapse distinct-name counts and disable the floor.
    if dsets:
        c.execute(f"""CREATE TEMP TABLE adf AS
          SELECT base(r.address) AS ab, count(DISTINCT nname(r.entity_name)) AS n_names
          FROM {rec_src} r WHERE r.entity_name IS NOT NULL AND r.entity_name <> ''
            AND coalesce(r.dataset_type,'') <> 'address_point' AND NOT is_person_vehicle(upper(r.entity_name))
            AND base(r.address) <> '' GROUP BY 1""")
    else:
        c.execute("""CREATE TEMP TABLE adf AS SELECT ab, count(DISTINCT nn) AS n_names
          FROM recs0 WHERE ab <> '' AND NOT is_person GROUP BY ab""")
    c.execute(f"CREATE TEMP TABLE disc AS SELECT ab FROM adf WHERE n_names < {addr_cutoff}")
    c.execute("CREATE TEMP TABLE census_freq(token VARCHAR, freq DOUBLE)")
    c.executemany("INSERT INTO census_freq VALUES (?, ?)", _census_freq_rows())
    c.execute(_attach_postings_sql(N))
    c.execute(_attach_t1_groups_sql())
    c.execute(_attach_t2_schema_sql())
    # ANCHOR-POSTINGS FLOOR (2026-08-28): the anchor side is REPLICATED into every shard, so its on-disk
    # size is the floor no K can lower -- the single number deciding whether a Cloudflare-fanout (one shard per small
    # container) is viable at all. Measure the anchor-side tables a shard must hold: anchor_post (the join keys),
    # anchor + anchor_diff (rep name + difference set), and the anchor reps' distinctive tokens (for the shared-token
    # recompute). If this is GBs it fits a CF container; if hundreds, no K helps and the architecture is dead.
    c.execute("CREATE TEMP TABLE anchor_ntok AS SELECT t.* FROM ntok t JOIN (SELECT DISTINCT rep_nn FROM anchor) a ON a.rep_nn = t.nm")
    anchor_floor = {}
    for tbl in ("anchor_post", "anchor", "anchor_diff", "anchor_ntok"):
        c.execute(f"COPY {tbl} TO '/tmp/{tbl}_sz.parquet' (FORMAT PARQUET)")
        anchor_floor[tbl] = {"rows": c.execute(f"SELECT count(*) FROM {tbl}").fetchone()[0],
                             "bytes": os.path.getsize(f"/tmp/{tbl}_sz.parquet")}
    anchor_floor["total_bytes"] = sum(v["bytes"] for v in anchor_floor.values())
    anchor_floor["total_mb"] = round(anchor_floor["total_bytes"] / 1e6, 1)
    c.execute("DROP TABLE anchor_ntok")
    print(f"ANCHOR-POSTINGS-FLOOR: {anchor_floor['total_mb']} MB replicated-per-shard "
          f"(anchor_post {anchor_floor['anchor_post']['rows']:,} rows) -- CF-container viability floor")
    # REALIZED JOIN SIZE, recorded now that we've paid to discover it (2026-08-28). This is exactly the
    # number join_probe was meant to measure and never did -- the score stage OOM'd on it at 335GB before sharding.
    # multiplicity = sum(n_cand_post * n_anchor_post) over shared blocking tokens = shared_tok rows the score
    # materializes lake-wide, at the shipped config (idf>=8.34 + prefix filter). Belongs in metadata so nobody
    # re-derives it by hitting the wall, and so it supersedes the 206B independence estimate (wrong by orders).
    realized_join_mult, join_tokens = c.execute("""
      SELECT coalesce(sum(cp.n * ap.n), 0), count(*) FROM
        (SELECT token, count(*) n FROM cand_post GROUP BY token) cp
        JOIN (SELECT token, count(*) n FROM anchor_post GROUP BY token) ap USING (token)""").fetchone()
    print(f"REALIZED-JOIN-MULTIPLICITY: {int(realized_join_mult):,} shared_tok rows over {join_tokens} tokens "
          f"(the number that OOM'd the unsharded score; now sharded {24}x)")
    # SHARD the score by hash(nn): that many pairs can't materialize at once, so shard on the aggregation key (nn),
    # replicating the anchor side into every shard -> each shard self-contained, union byte-identical to unsharded
    # (verified on the fixture at K=24==K=1, empty-shard path included). Each shard materializes ~1/K of shared_tok.
    K_SHARDS = 24
    for k in range(K_SHARDS):
        c.execute(_attach_score_shard_sql(K_SHARDS, k))
        print(f"  attach shard {k+1}/{K_SHARDS} done, t2 rows so far: "
              f"{c.execute('SELECT count(*) FROM t2_attach').fetchone()[0]}")

    # ---- counts + output-gate stats (stdout for review; no R2 read on their side) ----
    n_t1_rows = c.execute("SELECT count(*) FROM t1_groups").fetchone()[0]
    n_t1_groups = c.execute("SELECT count(DISTINCT t1key) FROM t1_groups").fetchone()[0]
    n_t1_multi = c.execute("SELECT count(*) FROM (SELECT t1key FROM t1_groups GROUP BY t1key HAVING count(*)>=2)").fetchone()[0]
    n_t2 = c.execute("SELECT count(*) FROM t2_attach").fetchone()[0]
    n_t2_cands = c.execute("SELECT count(DISTINCT cand_name) FROM t2_attach").fetchone()[0]
    n_t2_anchors = c.execute("SELECT count(DISTINCT from_anchor) FROM t2_attach").fetchone()[0]
    n_t2_lone = c.execute("SELECT count(*) FROM t2_attach WHERE len(shared_tokens)=1").fetchone()[0]
    # PERSON-SAFETY ASSERT, re-expressed to the CANDIDATE predicate (2026-08-28). The old assert checked
    # is_person (is_person_vehicle) and returned 0 while ~2M plain-person-name attaches were present -- a safety
    # assert that reads clean against the exact thing it exists to catch is worse than none. Now it checks
    # is_person_cand (the v2 candidate gate), the predicate that actually fired on the leak. Mutation discipline:
    # this predicate on the PRE-gate population is nonzero (the person_share_by_dataset column below shows it), so a
    # regressed candidate gate goes RED here instead of green. candidates_excluded_by_person_gate makes the gate's
    # effect a measured number, so "0 leak" cannot be confused with "gate did nothing".
    # CARRIED-flag assert (see build_postings): neither record_id nor (dataset,record_id) is unique (multi-owner
    # parcels), so a re-join measures co-owners not leaks. t2's INSERT filters NOT is_person_cand on the attached
    # candidate row, carried as to_is_person_cand -> must be all-false. The co-owner re-join is kept as a diagnostic.
    person_leak = c.execute("SELECT count(*) FROM t2_attach WHERE to_is_person_cand").fetchone()[0]
    assert person_leak == 0, f"PERSON-SAFETY VIOLATION: {person_leak} attachments carry to_is_person_cand (filter broke)"
    t2_shared_id_person_twin = c.execute("""SELECT count(*) FROM t2_attach a JOIN recs0 r
        ON r.record_id=a.to_record AND r.dataset=a.dataset WHERE r.is_person_cand""").fetchone()[0]
    cand_excluded_by_gate = c.execute(
        "SELECT count(DISTINCT nn) FROM recs0 WHERE sid IS NULL AND is_person_cand AND NOT is_person AND nn <> ''").fetchone()[0]
    # T1 PERSON-SAFETY ASSERT (review): t1_groups must contain NO person-shaped keys -- a persisted (nn,ab) table
    # over individuals is the persistent name store owner-name-linkage-scope forbids. Verify the ARTIFACT (join back
    # to recs0.is_person_cand), not the predicate. Goes RED if the T1 gate regressed.
    t1_person_leak = c.execute("""SELECT count(*) FROM t1_groups g JOIN recs0 r ON r.record_id = g.record_id
                                  WHERE r.is_person_cand""").fetchone()[0]
    assert t1_person_leak == 0, f"PERSON-SAFETY VIOLATION: {t1_person_leak} t1_groups records are person-shaped (v2)"
    # PERSON-SHARE per dataset on the V2 CANDIDATE predicate (is_person_cand), ranked by un-anchored count. A genuinely
    # people-heavy feed shows as high v2 person_share; the ADMISSION GATE below hard-blocks on it.
    person_by_dataset = [dict(dataset=r[0], records=r[1], v2_person_share=round(r[2], 4), unanchored=r[3],
                              distinct_nn=r[4], attachments=r[5], biz_safe_share=round(r[6], 4)) for r in c.execute("""
        SELECT r.dataset, count(*), avg(r.is_person_cand::INT), count(*) FILTER (WHERE r.sid IS NULL),
               count(DISTINCT r.nn), coalesce(a.n_att, 0), avg(r.biz_safe::INT)
        FROM recs0 r LEFT JOIN (SELECT dataset, count(*) n_att FROM t2_attach GROUP BY dataset) a ON a.dataset=r.dataset
        GROUP BY r.dataset, a.n_att ORDER BY count(*) FILTER (WHERE r.sid IS NULL) DESC LIMIT 30""").fetchall()]
    # ADMISSION GATE = HARD BLOCK on TWO independent signals (2026-08-28): a dataset must not silently
    # enter the graph if it is people-shaped. Gate on person_share > 0.60 OR is_biz_safe < 0.10, an OR because each
    # signal has a different blind spot: v2 person_share MISSES a bare-"SURNAME FORENAME" payroll feed (the eponymous
    # wall) -- which would score LOW and sail through the gate built for it -- while is_biz_safe detects BUSINESS
    # markers AFFIRMATIVELY (a real payroll feed has ~no corporate suffixes -> near zero), so it is most visible
    # exactly where person_share is blind. A feed has to defeat BOTH. Thresholds are PROVISIONAL off 4 datasets
    # (person 0.60 > fl-assessor 0.423; biz_safe 0.10 < fl-assessor 0.188 -- a workable but not large margin); RE-SET
    # from the full per-dataset distribution once the full run produces it, and record which datasets sit near the
    # line. HARD raise (a log is not a control -- we watched an assert read 0 against 2M live violations today); a
    # block forces one human decision per new dataset. Only datasets >=25k records gated (tiny-feed share is noise).
    ADMISSION_PERSON_SHARE_MAX, ADMISSION_BIZ_SAFE_MIN = 0.60, 0.10
    blocked = [(d["dataset"], f"person={d['v2_person_share']}", f"biz_safe={d['biz_safe_share']}", d["records"])
               for d in person_by_dataset if d["records"] >= 25000
               and (d["v2_person_share"] > ADMISSION_PERSON_SHARE_MAX or d["biz_safe_share"] < ADMISSION_BIZ_SAFE_MIN)]
    # AUTO-EXCLUDE-WITH-LOG for the full run (the maintainer, 2026-08-29, to keep progress): a people-shaped feed's own
    # attachments are DROPPED from the output and the dataset is reported, rather than HALTING the whole run. The
    # per-record v2 person gate (is_person_cand, validated 0 leaks) is the primary defense; this is the coarse
    # dataset-level backstop. review preferred a hard block for the human-in-loop discipline -- flagged datasets
    # are recorded in admission_flagged for that review, but the run completes.
    admission_flagged = blocked
    if blocked:
        dslist = ",".join("'" + b[0].replace("'", "''") + "'" for b in blocked)
        removed = c.execute(f"SELECT count(*) FROM t2_attach WHERE dataset IN ({dslist})").fetchone()[0]
        c.execute(f"DELETE FROM t2_attach WHERE dataset IN ({dslist})")
        print(f"ADMISSION AUTO-EXCLUDE: dropped {removed} attachments from {len(blocked)} people-shaped dataset(s) "
              f"(NOT halting; per-record gate is the primary defense; review these): {blocked}")
    conf_hist = {str(round(k, 1)): v for k, v in c.execute(
        "SELECT floor(conf*10)/10, count(*) FROM t2_attach GROUP BY 1 ORDER BY 1").fetchall()}
    # SHARED_MASS distribution (2026-08-29): conf = shared_mass/cand_mass is SCALE-INVARIANT in idf (the
    # idf cancels), so a match on a common token scores like a match on a rare one -- the TIP-TOP / SOUTH-AFRICA
    # class. The right instrument is an ABSOLUTE floor on shared_mass ("matched on too little"), which the ratio
    # cannot express. single_token_cap=8, so a floor >8 requires more than one capped token's worth of evidence
    # (fixture knee ~10). This is the distribution on the REAL surviving population to set that floor from -- plus
    # the low-band attach sample below to hand-label, since the fixture numbers gave shape not the trade.
    shared_mass_hist = {k: v for k, v in c.execute(
        "SELECT CASE WHEN shared_mass<8 THEN '0 <8' WHEN shared_mass<10 THEN '1 8-10' WHEN shared_mass<12 THEN "
        "'2 10-12' WHEN shared_mass<16 THEN '3 12-16' WHEN shared_mass<24 THEN '4 16-24' ELSE '5 24+' END, "
        "count(*) FROM t2_attach GROUP BY 1 ORDER BY 1").fetchall()}
    low_mass_sample = [{"cand": r[0], "anchor": r[1], "conf": r[2], "shared_mass": r[3], "shared": r[4]}
        for r in c.execute(f"""SELECT cand_name, anchor_name, conf, shared_mass, shared_tokens FROM
          (SELECT DISTINCT cand_name, anchor_name, conf, shared_mass, shared_tokens FROM t2_attach WHERE shared_mass < 10)
          ORDER BY hash(concat({seed},'|',cand_name)) LIMIT 40""").fetchall()]
    # random attachment sample for the false-bridge eyeball (deterministic by seed)
    sample = [{"anchor": r[0], "cand": r[1], "conf": r[2], "shared": r[3], "peak_idf": r[4]}
              for r in c.execute(f"""SELECT anchor_name, cand_name, conf, shared_tokens, peak_token_idf
                FROM (SELECT DISTINCT anchor_name, cand_name, conf, shared_tokens, peak_token_idf FROM t2_attach)
                ORDER BY hash(concat({seed},'|',anchor_name,'|',cand_name)) LIMIT 60""").fetchall()]
    lone_sample = [{"anchor": r[0], "cand": r[1], "conf": r[2], "shared": r[3], "peak_idf": r[4]}
                   for r in c.execute(f"""SELECT anchor_name, cand_name, conf, shared_tokens, peak_token_idf
                     FROM (SELECT DISTINCT anchor_name, cand_name, conf, shared_tokens, peak_token_idf
                           FROM t2_attach WHERE len(shared_tokens)=1)
                     ORDER BY hash(concat({seed},'|',anchor_name,'|',cand_name)) LIMIT 40""").fetchall()]

    # T1 GROUP-SIZE MONITORING (2026-08-28): the address floor's PRECISION premise is refuted where
    # measurable (corr(group size, address occupancy) = -0.004; the 0.017% impure groups sit at EMPTIER addresses
    # than average) and unfalsifiable on the un-anchored assessor/OpenAddresses mass where the mega-hub scenario
    # lives. So the floor is a HIGH BLUNT CAP, an honest unvalidated precaution NOT a calibrated precision device,
    # and the real safeguard is making a hub blowup VISIBLE in the output. This distribution is over ALL T1 groups
    # incl the UN-ANCHORED mass (the population no strong-id measure can see) -- the one signal that speaks to it.
    c.execute("""CREATE TEMP TABLE t1sz AS SELECT t1key, count(*) sz, any_value(nn) nn, any_value(ab) ab,
                 bool_or(anchored) has_anchor FROM t1_groups GROUP BY t1key""")
    t1_size_hist = {k: v for k, v in c.execute(
        "SELECT CASE WHEN sz<=2 THEN '2' WHEN sz<=5 THEN '3-5' WHEN sz<=20 THEN '6-20' WHEN sz<=100 THEN '21-100' "
        "WHEN sz<=1000 THEN '101-1000' WHEN sz<=10000 THEN '1001-10k' ELSE '10k+' END band, count(*) "
        "FROM t1sz GROUP BY 1 ORDER BY 1").fetchall()}
    t1_max_group = c.execute("SELECT coalesce(max(sz),0) FROM t1sz").fetchone()[0]
    t1_over_1000 = c.execute("SELECT count(*) FROM t1sz WHERE sz>1000").fetchone()[0]
    top_t1 = [{"nn": r[0], "ab": r[1], "size": r[2], "has_strong_id_anchor": r[3]}
              for r in c.execute("SELECT nn, ab, sz, has_anchor FROM t1sz ORDER BY sz DESC LIMIT 40").fetchall()]

    meta = {"snapshot": snapshot, "seed": seed, "dry_datasets": dsets or "ALL", "lake_records_scanned": n_lake,
            "FROZEN_addr_cutoff": addr_cutoff,
            "addr_cutoff_basis": "HIGH BLUNT CAP = unvalidated cluster-size precaution, NOT precision. review "
                                 "2026-08-28: occupancy does not predict group size (corr -0.004) and is anti-"
                                 "correlated with the 0.017% measurable harm; premise unfalsifiable on the un-"
                                 "anchored mass. Real safeguard = the t1_group_size_* monitoring below, not this cap.",
            "token_df_total_docs": N, "name_rule_hash": NAME_RULE_HASH, "addr_rule_hash": ADDR_RULE_HASH,
            "attach_config": {"block_idf": BLOCK_IDF, "min_conf": MIN_CONF, "single_token_cap": SINGLE_TOKEN_CAP,
                              "lone_df_min": LONE_DF_MIN, "lone_idf_min": LONE_IDF_MIN, "stop_tokens": len(ATTACH_STOP)},
            "t1_records": n_t1_rows, "t1_groups": n_t1_groups, "t1_groups_multi": n_t1_multi,
            "t1_group_size_hist": t1_size_hist, "t1_max_group_size": t1_max_group, "t1_groups_over_1000": t1_over_1000,
            "t1_top40_largest_groups": top_t1,
            "t2_attachments": n_t2, "t2_distinct_candidates": n_t2_cands, "t2_distinct_anchors": n_t2_anchors,
            "t2_lone_token_attachments": n_t2_lone,
            "t2_person_leak_v2_ASSERTED_ZERO": person_leak,
            "person_leak_control": (f"the 0 is meaningful ONLY with its positive control: the SAME is_person_cand "
                f"predicate excluded {cand_excluded_by_gate} person-shaped candidate names pre-gate (below), so a 0 "
                f"here is 'gate caught them', NOT the broken-assert 0 that read clean against 2M live violations"),
            "candidate_names_excluded_by_person_gate": cand_excluded_by_gate,
            "residual_bare_two_word_leak_UPPER_BOUND": c.execute(
                "SELECT count(DISTINCT cand_name) FROM t2_attach WHERE regexp_matches(cand_name,'^[A-Z]+ [A-Z]+$') "
                "AND NOT is_biz_safe(cand_name)").fetchone()[0],
            "residual_note": "UPPER BOUND on the residual person leak, NOT a count of it (review): this counts "
                             "bare two-word candidates, and 37.7% of ANCHORED strong-id businesses are exactly 2 "
                             "tokens (JOHNSON CONTROLS, ARGUS CONSULTING), so most of this is BUSINESSES and the "
                             "person subset is a smaller unknown slice. Sample a few hundred by eye for the real "
                             "estimate. The eponymous-business wall serve also declines to cross; accepted cost.",
            "realized_join_multiplicity": int(realized_join_mult), "realized_join_tokens": int(join_tokens),
            "anchor_postings_floor": anchor_floor, "k_shards": K_SHARDS,
            "scoped_min_attachment_control": ("N/A (full run)" if not dsets else
                ("PASS" if n_t2 > 0 else "FAIL: zero attachments on a SCOPED set means the set was badly chosen for "
                 "OVERLAP, NOT that attach is clean -- do not read as validation (review)")),
            "person_share_by_dataset_top30_unanchored": person_by_dataset,
            "admission_flagged_and_auto_excluded": admission_flagged,
            "conf_histogram": conf_hist, "shared_mass_histogram": shared_mass_hist,
            "low_shared_mass_sample_for_floor": low_mass_sample, "elapsed_s": round(time.time() - t0, 1)}
    if dsets and n_t2 == 0:
        print("WARNING scoped-min-attachment-control FAIL: ZERO attachments -- badly-chosen set, NOT clean.")

    # ---- write gold to QUARANTINE (deletable; nothing consumes until the output gate) ----
    s3 = boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"],
                      aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
                      aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])
    for tbl in ("t1_groups", "t2_attach"):
        c.execute(f"COPY {tbl} TO '/tmp/{tbl}.parquet' (FORMAT PARQUET)")
        s3.upload_file(f"/tmp/{tbl}.parquet", BUCKET, f"{out_prefix}/{tbl}.parquet")
    for key, obj in [("_resolution_meta.json", meta),
                     ("_attach_sample.json", {"meta": meta, "sample": sample, "lone_token_sample": lone_sample})]:
        s3.put_object(Bucket=BUCKET, Key=f"{out_prefix}/{key}", Body=json.dumps(obj, default=str).encode())

    print("P2-EMIT-META:", json.dumps(meta, indent=2, default=str))
    print("P2-EMIT-ATTACH-SAMPLE:", json.dumps(sample, default=str))
    print("P2-EMIT-LONE-TOKEN-SAMPLE:", json.dumps(lone_sample, default=str))
    print(f"gold -> s3://{BUCKET}/{out_prefix}/  (QUARANTINE; serve integration is a separate gate)")
    return meta


@app.local_entrypoint()
def run_emit(addr_cutoff: int = 10000, seed: int = 1, dry_datasets: str = ""):
    """modal run ingest/modal_resolution_lake.py::run_emit --addr-cutoff N -- P2 gold emit (paid; QUARANTINE write).
    DECIDED addr_cutoff = 10000 (2026-08-28): the address floor is a HIGH BLUNT CAP, an unvalidated
    precaution NOT a precision device (occupancy does not predict cluster size, corr -0.004). The real safeguards are
    (1) the normalizer KEEP rule that empties non-address-shaped placeholder keys so junk never forms a T1 key at all
    (see entity_resolve._ADDR_KEEP), and (2) the emit's t1_group_size_* MONITORING that makes a hub blowup visible in
    the output. dry_datasets scopes a cheap smoke test to a few datasets before the full run."""
    import json as _json
    print("META:", _json.dumps(attach_emit.remote(addr_cutoff=addr_cutoff, seed=seed, dry_datasets=dry_datasets),
                                indent=2, default=str))


# ======================================================================================================================
# FAN-OUT EMIT (the maintainer 2026-08-29): the monolith attach_emit wedged for 4 days on shard 1 of 24. Root cause: the score
# shard's `pairs` CTE is `cand_post JOIN anchor_post USING(token) WHERE hash(nn)%K=k` -- the shard filter is applied
# AFTER the 13B-row join, so DuckDB re-ran the FULL join every shard (24x the work, not 1/24). The fix is structural,
# not a bigger machine: build the (expensive, proven) postings ONCE, write cand_post + recs0 to R2 PARTITIONED by
# shard=hash(nn)%K, then run K score containers IN PARALLEL, each reading only its 1/K slice so the join is 1/K by
# construction. Anchor side is replicated (314MB measured floor -> fits any container). SAME postings SQL, SAME score
# SQL, union over shards == unsharded (fixture K=24==K=1, empty-shard path included). Person-safety asserts run over
# the FULL unioned t2 in merge_gold, unchanged. Serve integration remains a separate, later gate.
# ======================================================================================================================
FANOUT_SHARDS = 24
FANOUT_POSTINGS_PREFIX = "staging/resolution_quarantine/postings"
FANOUT_T2_PREFIX = "staging/resolution_quarantine/gold/t2_shards"
FANOUT_GOLD_PREFIX = "staging/resolution_quarantine/gold"


def _duck_r2(classifier: bool = True, mem: str = "185GB"):
    """DuckDB connection wired to R2 with the memory pin + (optionally) the v2 classifier single-sourced from
    store._MACROS -- EXACTLY as attach_emit sets it up (lines ~1977-2006). Factored so the fan-out stages cannot
    drift from the monolith's proven setup. See [[duckdb-container-oom]]: memory_limit MUST sit below the container
    allocation or DuckDB (which reads HOST /proc/meminfo) never spills and the cgroup OOM-kills it."""
    import duckdb, sys as _sys
    c = duckdb.connect()
    c.execute("INSTALL httpfs; LOAD httpfs;")
    c.execute(f"SET s3_endpoint='{os.environ['R2_ENDPOINT'].replace('https://','')}';")
    c.execute(f"SET s3_access_key_id='{os.environ['R2_ACCESS_KEY_ID']}';")
    c.execute(f"SET s3_secret_access_key='{os.environ['R2_SECRET_ACCESS_KEY']}';")
    c.execute("SET s3_url_style='path'; SET s3_use_ssl=true;")
    c.execute(f"SET memory_limit='{mem}'; SET temp_directory='/tmp/duckdb_spill'; SET max_temp_directory_size='360GB';")
    if classifier:
        os.environ["PQ_CLASSIFIER_V2"] = "1"
        _sys.path.insert(0, "/root")
        import store as _store
        assert "v2_person_override" in _store._MACROS, "PQ_CLASSIFIER_V2 not honored -- store._MACROS lacks v2 layer"
        c.execute(_store._MACROS)
        c.execute(MACROS)
        graph_person_ddl, _ = _store.graph_person_surface()
        c.execute(graph_person_ddl)
        _bad = c.execute("""SELECT count(*) FROM (SELECT unnest(['SMITH FAMILY TRUST','JOHN A DOE LLC',
            'MARY JONES PROPERTIES LLC','ACME WIDGETS INC','ROBERT A JOHNSON TRUST','WELLS FARGO BANK NA']) x)
          WHERE is_biz_safe(x) <> (is_biz_safe_v1(x) AND NOT v2_person_override(x))""").fetchone()[0]
        assert _bad == 0, "LIVE is_biz_safe is NOT the line-606 (v2_person_override) composition -- macro order wrong"
    return c


def _build_recs0_adf(c, dsets, token_df_key: str):
    """EXPENSIVE part (~18min full-lake): tdf, sidmap, namflags, recs0, adf. Split out from postings so it can be
    CHECKPOINTED to R2 -- a preempted container (these big 32-CPU/200GB containers get spot-preempted) or a re-run
    then RESUMES from recs0 instead of rebuilding it. Returns (N, n_lake). Assumes `c` has the classifier + MACROS
    loaded (via _duck_r2). PRINTS per-table elapsed so the build is observable."""
    import time as _t
    _s = _t.time()
    def _step(label):
        print(f"  [build +{(_t.time()-_s)/60:.1f}m] {label}", flush=True)
    N = int(c.execute(f"SELECT any_value(total_docs) FROM read_parquet('s3://{BUCKET}/{token_df_key}')").fetchone()[0])
    c.execute(f"CREATE TEMP TABLE tdf AS SELECT token, df, ln(1 + {N}/df) AS idf "
              f"FROM read_parquet('s3://{BUCKET}/{token_df_key}')")
    cmap_src = f"read_parquet('{CMAP_ALL}', hive_partitioning=1, union_by_name=1)"
    rec_src = f"read_parquet('{REC_ALL}', union_by_name=1)"
    rec_where = ""
    if dsets:
        ds_in = ",".join("'" + d.replace("'", "''") + "'" for d in dsets)
        rec_where = f"AND r.dataset IN ({ds_in})"
    _step("start: reading token_df + canonical_map")
    c.execute(f"""CREATE TEMP TABLE sidmap AS
      SELECT record_id, canonical_entity_id AS sid FROM {cmap_src}
      WHERE regexp_matches(canonical_entity_id, '^(UEI|EIN|CIK|LEI|DUNS):')""")
    _step(f"sidmap done ({c.execute('SELECT count(*) FROM sidmap').fetchone()[0]:,} strong ids)")
    c.execute(f"""CREATE TEMP TABLE namflags AS
      SELECT en, is_person_vehicle(upper(en)) AS is_person,
             (is_person_vehicle(upper(en)) OR looks_personal(en) OR person_shape(en)
              OR has_person_marker(en) OR junk_noise(en) OR v2_person_override(en)) AS is_person_cand,
             is_biz_safe(en) AS biz_safe,
             (regexp_matches(en, '^[0-9]+ ') AND regexp_matches(upper(en),
                '\\b(ST|STREET|AVE|AVENUE|AV|DR|DRIVE|RD|ROAD|LN|LANE|BLVD|CT|COURT|PL|PLACE|WAY|CIR|CIRCLE|TER|'
                'TERRACE|HWY|PKWY|SQ|TRL|TRAIL|PLZ|PLAZA|CV|COVE|XING|CROSSING|PT|POINT|LOOP)\\b')) AS is_addr_name
      FROM (SELECT DISTINCT r.entity_name AS en FROM {rec_src} r
            WHERE r.entity_name IS NOT NULL AND r.entity_name <> ''
              AND coalesce(r.dataset_type,'') <> 'address_point' {rec_where})""")
    _step(f"namflags done ({c.execute('SELECT count(*) FROM namflags').fetchone()[0]:,} distinct names)")
    c.execute(f"""CREATE TEMP TABLE recs0 AS
      SELECT r.record_id, r.dataset, nname(r.entity_name) AS nn, base(r.address) AS ab, s.sid AS sid,
             f.is_person, f.is_person_cand, f.biz_safe, f.is_addr_name
      FROM {rec_src} r LEFT JOIN sidmap s USING (record_id) JOIN namflags f ON f.en = r.entity_name
      WHERE r.entity_name IS NOT NULL AND r.entity_name <> '' AND coalesce(r.dataset_type,'') <> 'address_point' {rec_where}""")
    n_lake = c.execute("SELECT count(*) FROM recs0").fetchone()[0]
    _step(f"recs0 done ({n_lake:,} records) -- the long pole")
    if dsets:
        c.execute(f"""CREATE TEMP TABLE adf AS
          SELECT base(r.address) AS ab, count(DISTINCT nname(r.entity_name)) AS n_names
          FROM {rec_src} r WHERE r.entity_name IS NOT NULL AND r.entity_name <> ''
            AND coalesce(r.dataset_type,'') <> 'address_point' AND NOT is_person_vehicle(upper(r.entity_name))
            AND base(r.address) <> '' GROUP BY 1""")
    else:
        c.execute("""CREATE TEMP TABLE adf AS SELECT ab, count(DISTINCT nn) AS n_names
          FROM recs0 WHERE ab <> '' AND NOT is_person GROUP BY ab""")
    _step("adf done (address floor)")
    return N, n_lake


def _build_postings_t1(c, addr_cutoff: int, N: int):
    """CHEAP part (~7min): disc + census_freq + postings + t1 from an already-present recs0/adf/tdf (freshly built OR
    loaded from the R2 checkpoint). SAME SQL as before the split."""
    import time as _t
    _s = _t.time()
    c.execute(f"CREATE TEMP TABLE disc AS SELECT ab FROM adf WHERE n_names < {addr_cutoff}")
    c.execute("CREATE TEMP TABLE census_freq(token VARCHAR, freq DOUBLE)")
    c.executemany("INSERT INTO census_freq VALUES (?, ?)", _census_freq_rows())
    c.execute(_attach_postings_sql(N))
    print(f"  [postings +{(_t.time()-_s)/60:.1f}m] postings done", flush=True)
    c.execute(_attach_t1_groups_sql())
    print(f"  [postings +{(_t.time()-_s)/60:.1f}m] t1_groups done", flush=True)


@app.function(image=img, secrets=[R2], timeout=28800, cpu=32.0, memory=204800, retries=3)
def build_postings(addr_cutoff: int, seed: int = 1, dry_datasets: str = "",
                   token_df_key: str = "staging/resolution/token_df.parquet",
                   out_prefix: str = FANOUT_POSTINGS_PREFIX, rebuild_recs0: bool = False):
    """FAN-OUT STAGE A: build the attach postings + T1 groups ONCE and write them to R2 for the parallel scorers.
    cand_post + recs0 are written PARTITIONED by shard=hash(nn)%K so each scorer reads only its 1/K slice; the anchor
    side and the small name-keyed tables are replicated (they fit any container -- 314MB measured floor)."""
    import time, datetime, json as _json, boto3 as _boto3
    t0 = time.time()
    snapshot = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    dsets = [d.strip() for d in dry_datasets.split(",") if d.strip()]
    c = _duck_r2(classifier=True, mem="185GB")
    K = FANOUT_SHARDS
    sp = f"s3://{BUCKET}/{out_prefix}"
    # RECS0 CHECKPOINT (the maintainer 2026-08-30, to stop preemption/re-run money burn): the ~18min recs0/adf build is the
    # expensive step and is deterministic given the lake snapshot + classifier, so cache it to R2. A preempted big
    # container OR a later tuning re-run then RESUMES from recs0 (a few-min read) instead of rebuilding. FULL-LAKE only
    # (scoped runs differ by dsets and are cheap anyway). rebuild_recs0=True forces a fresh build (use when the lake
    # snapshot changed). Written BEFORE the postings/assert so a crash after this point still leaves a usable cache.
    ck = f"{out_prefix}/_recs0_cache"
    _s3 = _boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"],
                        aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
                        aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])
    def _cache_ready():
        try:
            return "Contents" in _s3.list_objects_v2(Bucket=BUCKET, Prefix=f"{ck}/_ok", MaxKeys=1)
        except Exception:
            return False
    use_cache = (not dsets) and (not rebuild_recs0) and _cache_ready()
    if use_cache:
        N = int(c.execute(f"SELECT any_value(total_docs) FROM read_parquet('s3://{BUCKET}/{token_df_key}')").fetchone()[0])
        c.execute(f"CREATE TEMP TABLE tdf AS SELECT token, df, idf FROM read_parquet('s3://{BUCKET}/{ck}/tdf.parquet')")
        c.execute(f"""CREATE TEMP TABLE recs0 AS SELECT record_id, dataset, nn, ab, sid, is_person, is_person_cand,
                      biz_safe, is_addr_name FROM read_parquet('s3://{BUCKET}/{ck}/recs0/*/*.parquet')""")
        c.execute(f"CREATE TEMP TABLE adf AS SELECT ab, n_names FROM read_parquet('s3://{BUCKET}/{ck}/adf.parquet')")
        n_lake = c.execute("SELECT count(*) FROM recs0").fetchone()[0]
        print(f"  [build] LOADED recs0/adf/tdf from R2 cache ({n_lake:,} records) -- skipped the ~18min rebuild", flush=True)
    else:
        N, n_lake = _build_recs0_adf(c, dsets, token_df_key)
        if not dsets:
            c.execute(f"COPY tdf TO 's3://{BUCKET}/{ck}/tdf.parquet' (FORMAT PARQUET, OVERWRITE_OR_IGNORE)")
            c.execute(f"COPY adf TO 's3://{BUCKET}/{ck}/adf.parquet' (FORMAT PARQUET, OVERWRITE_OR_IGNORE)")
            c.execute(f"COPY (SELECT *, (hash(nn) % {K}) AS shard FROM recs0) TO 's3://{BUCKET}/{ck}/recs0' "
                      f"(FORMAT PARQUET, PARTITION_BY (shard), OVERWRITE_OR_IGNORE)")
            _s3.put_object(Bucket=BUCKET, Key=f"{ck}/_ok", Body=b"1")
            print("  [build] wrote recs0/adf/tdf checkpoint to R2", flush=True)
    _build_postings_t1(c, addr_cutoff, N)
    # anchor-postings floor (the CF/fan-out viability number; replicated to every shard).
    c.execute("CREATE TEMP TABLE anchor_ntok AS SELECT t.* FROM ntok t "
              "JOIN (SELECT DISTINCT rep_nn FROM anchor) a ON a.rep_nn = t.nm")
    anchor_floor = {}
    for tbl in ("anchor_post", "anchor", "anchor_diff", "anchor_ntok"):
        c.execute(f"COPY {tbl} TO '/tmp/{tbl}_sz.parquet' (FORMAT PARQUET)")
        anchor_floor[tbl] = {"rows": c.execute(f"SELECT count(*) FROM {tbl}").fetchone()[0],
                             "bytes": os.path.getsize(f"/tmp/{tbl}_sz.parquet")}
    anchor_floor["total_bytes"] = sum(v["bytes"] for v in anchor_floor.values())
    anchor_floor["total_mb"] = round(anchor_floor["total_bytes"] / 1e6, 1)
    c.execute("DROP TABLE anchor_ntok")
    realized_join_mult, join_tokens = c.execute("""
      SELECT coalesce(sum(cp.n * ap.n), 0), count(*) FROM
        (SELECT token, count(*) n FROM cand_post GROUP BY token) cp
        JOIN (SELECT token, count(*) n FROM anchor_post GROUP BY token) ap USING (token)""").fetchone()
    # T1 person-safety assert runs HERE (t1_groups + recs0 both live). person_leak (t2) runs in merge_gold.
    # NEITHER record_id NOR (dataset, record_id) is unique in this lake: assessor/property feeds list MULTIPLE OWNER
    # rows under ONE parcel record_id (a person owner AND an LLC, say). So a re-join to recs0 surfaces a business
    # record's PERSON CO-OWNER, not a leak -- and dedup would wrongly MERGE distinct co-owners. The sound safety check
    # is the ADMISSION-TIME verdict CARRIED into the artifact: t1_groups is built WHERE NOT is_person_cand, so the
    # carried flag MUST be all-false -- this verifies the filter actually excluded person rows, and the artifact stores
    # only the BUSINESS name for a shared-id parcel (the person variant is excluded, never written).
    rid_rows, rid_distinct = c.execute(
        "SELECT count(*), count(DISTINCT (dataset || '\\x1f' || record_id)) FROM recs0").fetchone()
    t1_carried_person = c.execute("SELECT count(*) FROM t1_groups WHERE is_person_cand").fetchone()[0]
    # DIAGNOSTIC (non-asserting, data-quality signal): business rows admitted to t1 whose (dataset,record_id) ALSO
    # carries a person-shaped variant row -- i.e. shared-id / co-owner records. Surfaced for review; NOT a leak (the
    # person variant is not in the artifact).
    shared_id_person_twin = c.execute("""SELECT count(*) FROM t1_groups g JOIN recs0 r
        ON r.record_id = g.record_id AND r.dataset = g.dataset WHERE r.is_person_cand""").fetchone()[0]
    print(f"RECS0-KEY: {rid_rows:,} rows, {rid_distinct:,} distinct (dataset,record_id) "
          f"[key non-unique={rid_rows != rid_distinct}]; t1 carried-person={t1_carried_person}, "
          f"shared-id person co-owner (diagnostic)={shared_id_person_twin:,}")
    assert t1_carried_person == 0, \
        f"PERSON-SAFETY VIOLATION: {t1_carried_person} t1_groups rows carry is_person_cand (build filter broke)"
    cand_excluded_by_gate = c.execute(
        "SELECT count(DISTINCT nn) FROM recs0 WHERE sid IS NULL AND is_person_cand AND NOT is_person AND nn <> ''").fetchone()[0]
    # --- write tables to R2 ---
    # replicated (read fully by every scorer): anchor side + small name-keyed tables.
    for tbl in ("anchor_post", "anchor", "anchor_diff", "ntok", "nmass", "ndiff", "anchored_keys"):
        c.execute(f"COPY {tbl} TO '{sp}/{tbl}.parquet' (FORMAT PARQUET, OVERWRITE_OR_IGNORE)")
    # sharded by hash(nn)%K -> each scorer reads only shard=k, so its join is 1/K by construction.
    c.execute(f"COPY (SELECT nn, token, (hash(nn) % {K}) AS shard FROM cand_post) "
              f"TO '{sp}/cand_post' (FORMAT PARQUET, PARTITION_BY (shard), OVERWRITE_OR_IGNORE)")
    c.execute(f"COPY (SELECT record_id, dataset, nn, ab, sid, is_person, is_person_cand, biz_safe, is_addr_name, "
              f"(hash(nn) % {K}) AS shard FROM recs0) "
              f"TO '{sp}/recs0' (FORMAT PARQUET, PARTITION_BY (shard), OVERWRITE_OR_IGNORE)")
    c.execute(f"COPY t1_groups TO '{sp}/t1_groups.parquet' (FORMAT PARQUET, OVERWRITE_OR_IGNORE)")
    meta = {"stage": "build_postings", "snapshot": snapshot, "seed": seed, "dry_datasets": dsets or "ALL",
            "k_shards": K, "FROZEN_addr_cutoff": addr_cutoff, "token_df_total_docs": N, "lake_records_scanned": n_lake,
            "anchor_postings_floor": anchor_floor, "realized_join_multiplicity": int(realized_join_mult),
            "realized_join_tokens": int(join_tokens), "candidate_names_excluded_by_person_gate": cand_excluded_by_gate,
            "t1_carried_person_ASSERTED_ZERO": t1_carried_person,
            "recs0_rows": rid_rows, "recs0_distinct_dataset_record_id": rid_distinct,
            "t1_shared_id_person_coowner_DIAGNOSTIC": shared_id_person_twin,
            "shared_id_note": "record_id (and dataset,record_id) are NOT unique -- property feeds list multiple owners "
                              "per parcel id. This counts business t1 rows whose parcel id also has a person co-owner "
                              "row; the person variant is EXCLUDED from the artifact, so this is a data-quality signal, "
                              "not a leak.",
            "elapsed_s": round(time.time() - t0, 1)}
    import boto3
    s3 = boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"],
                      aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
                      aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])
    s3.put_object(Bucket=BUCKET, Key=f"{out_prefix}/_postings_meta.json", Body=_json.dumps(meta, default=str).encode())
    print(f"ANCHOR-POSTINGS-FLOOR: {anchor_floor['total_mb']} MB replicated-per-shard")
    print(f"REALIZED-JOIN-MULTIPLICITY: {int(realized_join_mult):,} over {join_tokens} tokens (now split {K} ways, "
          f"each scorer sees ~1/{K})")
    print("BUILD-POSTINGS-META:", _json.dumps(meta, indent=2, default=str))
    return meta


@app.function(image=img, secrets=[R2], timeout=14400, cpu=16.0, memory=131072, retries=3)
def score_shard(k: int, k_total: int = FANOUT_SHARDS, postings_prefix: str = FANOUT_POSTINGS_PREFIX,
                out_prefix: str = FANOUT_T2_PREFIX):
    """FAN-OUT STAGE B, SUB-SHARDABLE (the maintainer 2026-08-30, after the K=24 score SIGSEGV'd -- same in-process DuckDB crash
    the monolith hit; the fix is smaller per-shard JOINs). cand_post/recs0 are PARTITIONED in R2 at POSTINGS_PART=24.
    For k_total > 24 (must be a multiple of 24) we SUB-SHARD without repartitioning: sub-shard k lives in coarse
    partition (k % 24) because hash(nn)%24 == (hash(nn)%k_total)%24, so we load that partition (a superset) and the
    score SQL's `WHERE hash(nn)%k_total = k` filters it to the 1/k_total slice. The partition read is 1/24 (cheap) and
    re-read k_total/24 times across its sub-shards; the JOIN -- the thing that segfaults -- shrinks to 1/k_total.
    k_total=24 is the original behavior (part==k, filter is a no-op). No classifier needed (recs0 flags are columns)."""
    import time, json as _json, boto3
    t0 = time.time()
    POSTINGS_PART = FANOUT_SHARDS   # how cand_post/recs0 are physically partitioned in R2 (24)
    assert k_total % POSTINGS_PART == 0, f"k_total {k_total} must be a multiple of the partition count {POSTINGS_PART}"
    part = k % POSTINGS_PART
    c = _duck_r2(classifier=False, mem="105GB")
    p = f"s3://{BUCKET}/{postings_prefix}"
    # Replicated tables via boto3 DOWNLOAD to local disk, NOT DuckDB httpfs (httpfs 403s on large R2 objects: ntok 2.6GB).
    s3 = boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"],
                      aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
                      aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])
    for tbl in ("anchor_post", "anchor", "anchor_diff", "ntok", "nmass", "ndiff", "anchored_keys"):
        s3.download_file(BUCKET, f"{postings_prefix}/{tbl}.parquet", f"/tmp/{tbl}.parquet")
        c.execute(f"CREATE TEMP TABLE {tbl} AS SELECT * FROM read_parquet('/tmp/{tbl}.parquet')")
    print(f"  score-shard {k}/{k_total} (partition {part}): replicated tables downloaded ({round(time.time()-t0)}s)", flush=True)
    c.execute(f"CREATE TEMP TABLE cand_post AS SELECT nn, token FROM read_parquet('{p}/cand_post/shard={part}/*.parquet')")
    c.execute(f"""CREATE TEMP TABLE recs0 AS SELECT record_id, dataset, nn, ab, sid, is_person, is_person_cand,
                  biz_safe, is_addr_name FROM read_parquet('{p}/recs0/shard={part}/*.parquet')""")
    c.execute(_attach_t2_schema_sql())
    c.execute(_attach_score_shard_sql(k_total, k))   # WHERE hash(nn)%k_total = k -> the 1/k_total sub-slice
    # INVARIANT (review): the QUALIFY best-row pick is only equivalent to the old arg_max if (nn,sid) is UNIQUE in
    # kept. It is today (pair_score GROUP BY nn,sid; every joined table grouped on its key) but that is invisible from
    # the pick -- a future fanning LEFT JOIN would silently make it ambiguous. Assert it, FAIL-CLOSED, before the write.
    dup = c.execute("SELECT count(*) - count(DISTINCT (nn || '\\x1f' || sid)) FROM kept").fetchone()[0]
    assert dup == 0, f"INVARIANT VIOLATED: kept has {dup} (nn,sid) duplicates -> best-row pick ambiguous (fanning join?)"
    c.execute("DROP TABLE kept")
    max_conf = c.execute("SELECT coalesce(max(conf), 0) FROM t2_attach").fetchone()[0]
    assert max_conf <= 1.0001, f"SCORING DEFECT: max conf {max_conf} > 1.0 -- shared_mass fan-out (ntok not unique on (nm,tok))"
    n = c.execute("SELECT count(*) FROM t2_attach").fetchone()[0]
    c.execute(f"COPY t2_attach TO 's3://{BUCKET}/{out_prefix}/t2_shard_{k}.parquet' (FORMAT PARQUET, OVERWRITE_OR_IGNORE)")
    r = {"k": k, "k_total": k_total, "attachments": n, "elapsed_s": round(time.time() - t0, 1)}
    print(f"SCORE-SHARD {k}/{k_total}: {n:,} attachments in {r['elapsed_s']}s -> {out_prefix}/t2_shard_{k}.parquet")
    return r


@app.function(image=img, secrets=[R2], timeout=7200, cpu=16.0, memory=131072, retries=2)
def merge_gold(addr_cutoff: int, seed: int = 1, dry_datasets: str = "", K: int = FANOUT_SHARDS,
               postings_prefix: str = FANOUT_POSTINGS_PREFIX, t2_prefix: str = FANOUT_T2_PREFIX,
               out_prefix: str = FANOUT_GOLD_PREFIX):
    """FAN-OUT STAGE C: union the K t2 slices + t1_groups, run the person-safety assert over the FULL result, the
    admission gate, and every histogram/sample the monolith produced, then write the gold + _resolution_meta.json.
    This block is a faithful copy of attach_emit's stats/asserts/gate/meta (lines ~2122-2278); build-time numbers
    (anchor_floor, realized_join_mult, N, n_lake, cand_excluded_by_gate) come from _postings_meta.json."""
    import time, json as _json, boto3
    t0 = time.time()
    dsets = [d.strip() for d in dry_datasets.split(",") if d.strip()]
    c = _duck_r2(classifier=True, mem="105GB")     # residual_bare_two_word_leak uses is_biz_safe()
    p = f"s3://{BUCKET}/{postings_prefix}"
    s3r = boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"],
                       aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
                       aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])
    pm = _json.loads(s3r.get_object(Bucket=BUCKET, Key=f"{postings_prefix}/_postings_meta.json")["Body"].read())
    n_lake = pm["lake_records_scanned"]
    # COMPLETENESS GUARDS (2026-08-30): the t2 read is a GLOB -- if a shard died (segfault, preemption, the
    # kept assert), the glob silently yields K-1 files and EVERY downstream gate passes on a partial gold (person_leak
    # still 0, lift-low reads as "the honest first number"). Same shape as the empty-200 one layer up: "the data says
    # this" and "a shard did not land" are indistinguishable from the output alone. So COUNT the shards and REFUSE an
    # incomplete set, and carry the (merged, expected) PAIR into the meta so a later reviewer confirms it, not trusts it.
    _shard_objs = []
    _paginator = s3r.get_paginator("list_objects_v2")
    for _pg in _paginator.paginate(Bucket=BUCKET, Prefix=f"{t2_prefix}/t2_shard_"):
        _shard_objs += [o["Key"] for o in _pg.get("Contents", []) if o["Key"].endswith(".parquet")]
    t2_shards_merged = len(_shard_objs)
    assert t2_shards_merged == K, (f"INCOMPLETE GOLD: found {t2_shards_merged} t2 shards, expected {K} -- a shard "
                                   f"did not land. REFUSING to merge a partial gold (would pass every gate silently).")
    c.execute(f"""CREATE TEMP TABLE recs0 AS SELECT record_id, dataset, nn, ab, sid, is_person, is_person_cand,
                  biz_safe, is_addr_name FROM read_parquet('{p}/recs0/*/*.parquet')""")
    # recs0 partition integrity: a missing %24 partition shifts EVERY denominator (incl. the person control's). The
    # row count must equal what Stage A scanned; a shortfall means a partition did not read.
    recs0_rows_read = c.execute("SELECT count(*) FROM recs0").fetchone()[0]
    assert recs0_rows_read == n_lake, (f"INCOMPLETE recs0: read {recs0_rows_read:,} rows, Stage A scanned {n_lake:,} "
                                       f"-- a recs0 partition did not land; denominators would be wrong.")
    # t1_groups is a single (potentially large) object -> boto3 download, not httpfs (large-object range GETs 403 on R2).
    s3r.download_file(BUCKET, f"{postings_prefix}/t1_groups.parquet", "/tmp/t1_groups.parquet")
    c.execute("CREATE TEMP TABLE t1_groups AS SELECT * FROM read_parquet('/tmp/t1_groups.parquet')")
    c.execute(f"CREATE TEMP TABLE t2_attach AS SELECT * FROM read_parquet('s3://{BUCKET}/{t2_prefix}/t2_shard_*.parquet')")
    _mx = c.execute("SELECT coalesce(max(conf), 0) FROM t2_attach").fetchone()[0]
    assert _mx <= 1.0001, f"SCORING DEFECT: max conf {_mx} > 1.0 -- shared_mass fan-out (ntok not unique on (nm,tok))"
    # ---- counts + output-gate stats ----
    n_t1_rows = c.execute("SELECT count(*) FROM t1_groups").fetchone()[0]
    n_t1_groups = c.execute("SELECT count(DISTINCT t1key) FROM t1_groups").fetchone()[0]
    n_t1_multi = c.execute("SELECT count(*) FROM (SELECT t1key FROM t1_groups GROUP BY t1key HAVING count(*)>=2)").fetchone()[0]
    n_t2 = c.execute("SELECT count(*) FROM t2_attach").fetchone()[0]
    n_t2_cands = c.execute("SELECT count(DISTINCT cand_name) FROM t2_attach").fetchone()[0]
    n_t2_anchors = c.execute("SELECT count(DISTINCT from_anchor) FROM t2_attach").fetchone()[0]
    n_t2_lone = c.execute("SELECT count(*) FROM t2_attach WHERE len(shared_tokens)=1").fetchone()[0]
    # CARRIED-flag assert (see build_postings): neither record_id nor (dataset,record_id) is unique (multi-owner
    # parcels), so a re-join measures co-owners not leaks. t2's INSERT filters NOT is_person_cand on the attached
    # candidate row, carried as to_is_person_cand -> must be all-false. The co-owner re-join is kept as a diagnostic.
    person_leak = c.execute("SELECT count(*) FROM t2_attach WHERE to_is_person_cand").fetchone()[0]
    assert person_leak == 0, f"PERSON-SAFETY VIOLATION: {person_leak} attachments carry to_is_person_cand (filter broke)"
    t2_shared_id_person_twin = c.execute("""SELECT count(*) FROM t2_attach a JOIN recs0 r
        ON r.record_id=a.to_record AND r.dataset=a.dataset WHERE r.is_person_cand""").fetchone()[0]
    cand_excluded_by_gate = pm["candidate_names_excluded_by_person_gate"]
    person_by_dataset = [dict(dataset=r[0], records=r[1], v2_person_share=round(r[2], 4), unanchored=r[3],
                              distinct_nn=r[4], attachments=r[5], biz_safe_share=round(r[6], 4)) for r in c.execute("""
        SELECT r.dataset, count(*), avg(r.is_person_cand::INT), count(*) FILTER (WHERE r.sid IS NULL),
               count(DISTINCT r.nn), coalesce(a.n_att, 0), avg(r.biz_safe::INT)
        FROM recs0 r LEFT JOIN (SELECT dataset, count(*) n_att FROM t2_attach GROUP BY dataset) a ON a.dataset=r.dataset
        GROUP BY r.dataset, a.n_att ORDER BY count(*) FILTER (WHERE r.sid IS NULL) DESC LIMIT 30""").fetchall()]
    ADMISSION_PERSON_SHARE_MAX, ADMISSION_BIZ_SAFE_MIN = 0.60, 0.10
    blocked = [(d["dataset"], f"person={d['v2_person_share']}", f"biz_safe={d['biz_safe_share']}", d["records"])
               for d in person_by_dataset if d["records"] >= 25000
               and (d["v2_person_share"] > ADMISSION_PERSON_SHARE_MAX or d["biz_safe_share"] < ADMISSION_BIZ_SAFE_MIN)]
    admission_flagged = blocked
    if blocked:
        dslist = ",".join("'" + b[0].replace("'", "''") + "'" for b in blocked)
        removed = c.execute(f"SELECT count(*) FROM t2_attach WHERE dataset IN ({dslist})").fetchone()[0]
        c.execute(f"DELETE FROM t2_attach WHERE dataset IN ({dslist})")
        n_t2 = c.execute("SELECT count(*) FROM t2_attach").fetchone()[0]
        print(f"ADMISSION AUTO-EXCLUDE: dropped {removed} attachments from {len(blocked)} people-shaped dataset(s): {blocked}")
    conf_hist = {str(round(k, 1)): v for k, v in c.execute(
        "SELECT floor(conf*10)/10, count(*) FROM t2_attach GROUP BY 1 ORDER BY 1").fetchall()}
    shared_mass_hist = {k: v for k, v in c.execute(
        "SELECT CASE WHEN shared_mass<8 THEN '0 <8' WHEN shared_mass<10 THEN '1 8-10' WHEN shared_mass<12 THEN "
        "'2 10-12' WHEN shared_mass<16 THEN '3 12-16' WHEN shared_mass<24 THEN '4 16-24' ELSE '5 24+' END, "
        "count(*) FROM t2_attach GROUP BY 1 ORDER BY 1").fetchall()}
    low_mass_sample = [{"cand": r[0], "anchor": r[1], "conf": r[2], "shared_mass": r[3], "shared": r[4]}
        for r in c.execute(f"""SELECT cand_name, anchor_name, conf, shared_mass, shared_tokens FROM
          (SELECT DISTINCT cand_name, anchor_name, conf, shared_mass, shared_tokens FROM t2_attach WHERE shared_mass < 10)
          ORDER BY hash(concat({seed},'|',cand_name)) LIMIT 40""").fetchall()]
    sample = [{"anchor": r[0], "cand": r[1], "conf": r[2], "shared": r[3], "peak_idf": r[4]}
              for r in c.execute(f"""SELECT anchor_name, cand_name, conf, shared_tokens, peak_token_idf
                FROM (SELECT DISTINCT anchor_name, cand_name, conf, shared_tokens, peak_token_idf FROM t2_attach)
                ORDER BY hash(concat({seed},'|',anchor_name,'|',cand_name)) LIMIT 60""").fetchall()]
    lone_sample = [{"anchor": r[0], "cand": r[1], "conf": r[2], "shared": r[3], "peak_idf": r[4]}
                   for r in c.execute(f"""SELECT anchor_name, cand_name, conf, shared_tokens, peak_token_idf
                     FROM (SELECT DISTINCT anchor_name, cand_name, conf, shared_tokens, peak_token_idf
                           FROM t2_attach WHERE len(shared_tokens)=1)
                     ORDER BY hash(concat({seed},'|',anchor_name,'|',cand_name)) LIMIT 40""").fetchall()]
    c.execute("""CREATE TEMP TABLE t1sz AS SELECT t1key, count(*) sz, any_value(nn) nn, any_value(ab) ab,
                 bool_or(anchored) has_anchor FROM t1_groups GROUP BY t1key""")
    t1_size_hist = {k: v for k, v in c.execute(
        "SELECT CASE WHEN sz<=2 THEN '2' WHEN sz<=5 THEN '3-5' WHEN sz<=20 THEN '6-20' WHEN sz<=100 THEN '21-100' "
        "WHEN sz<=1000 THEN '101-1000' WHEN sz<=10000 THEN '1001-10k' ELSE '10k+' END band, count(*) "
        "FROM t1sz GROUP BY 1 ORDER BY 1").fetchall()}
    t1_max_group = c.execute("SELECT coalesce(max(sz),0) FROM t1sz").fetchone()[0]
    t1_over_1000 = c.execute("SELECT count(*) FROM t1sz WHERE sz>1000").fetchone()[0]
    top_t1 = [{"nn": r[0], "ab": r[1], "size": r[2], "has_strong_id_anchor": r[3]}
              for r in c.execute("SELECT nn, ab, sz, has_anchor FROM t1sz ORDER BY sz DESC LIMIT 40").fetchall()]
    meta = {"snapshot": pm["snapshot"], "merged_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "seed": seed, "dry_datasets": dsets or "ALL", "lake_records_scanned": n_lake, "mode": "FAN-OUT",
            "completeness": {"t2_shards_merged": t2_shards_merged, "k_shards_expected": K,
                             "recs0_rows_read": recs0_rows_read, "recs0_rows_expected": n_lake,
                             "note": "both asserted equal in-run; carried so a later reviewer confirms completeness rather than trusts the glob"},
            "FROZEN_addr_cutoff": addr_cutoff, "k_shards": K,
            "token_df_total_docs": pm["token_df_total_docs"], "name_rule_hash": NAME_RULE_HASH,
            "addr_rule_hash": ADDR_RULE_HASH,
            "attach_config": {"block_idf": BLOCK_IDF, "min_conf": MIN_CONF, "single_token_cap": SINGLE_TOKEN_CAP,
                              "lone_df_min": LONE_DF_MIN, "lone_idf_min": LONE_IDF_MIN, "stop_tokens": len(ATTACH_STOP)},
            "t1_records": n_t1_rows, "t1_groups": n_t1_groups, "t1_groups_multi": n_t1_multi,
            "t1_group_size_hist": t1_size_hist, "t1_max_group_size": t1_max_group, "t1_groups_over_1000": t1_over_1000,
            "t1_top40_largest_groups": top_t1,
            "t2_attachments": n_t2, "t2_distinct_candidates": n_t2_cands, "t2_distinct_anchors": n_t2_anchors,
            "t2_lone_token_attachments": n_t2_lone,
            "t2_carried_person_ASSERTED_ZERO": person_leak,
            "t2_shared_id_person_coowner_DIAGNOSTIC": t2_shared_id_person_twin,
            "person_leak_control": (f"0 is meaningful ONLY with its positive control: the SAME is_person_cand predicate "
                f"excluded {cand_excluded_by_gate} person-shaped candidate names pre-gate; the carried-flag assert "
                f"verifies the admitted rows themselves, immune to the non-unique record_id (multi-owner parcels)"),
            "candidate_names_excluded_by_person_gate": cand_excluded_by_gate,
            "residual_bare_two_word_leak_UPPER_BOUND": c.execute(
                "SELECT count(DISTINCT cand_name) FROM t2_attach WHERE regexp_matches(cand_name,'^[A-Z]+ [A-Z]+$') "
                "AND NOT is_biz_safe(cand_name)").fetchone()[0],
            "realized_join_multiplicity": pm["realized_join_multiplicity"],
            "realized_join_tokens": pm["realized_join_tokens"], "anchor_postings_floor": pm["anchor_postings_floor"],
            "person_share_by_dataset_top30_unanchored": person_by_dataset,
            "admission_flagged_and_auto_excluded": admission_flagged,
            "conf_histogram": conf_hist, "shared_mass_histogram": shared_mass_hist,
            "low_shared_mass_sample_for_floor": low_mass_sample,
            "resolution_lift_vs_baseline": {
                "t0_baseline_share": 0.0433,
                "t1_records_added": n_t1_rows, "t2_records_attached": n_t2,
                "note": "records touched by T1 (grouped) or T2 (attached) over lake_records_scanned; strong-id T0 "
                        "spine is the 4.33% baseline this adds ON TOP of"},
            "merge_elapsed_s": round(time.time() - t0, 1)}
    s3 = boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"],
                      aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
                      aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])
    for tbl in ("t1_groups", "t2_attach"):
        c.execute(f"COPY {tbl} TO '/tmp/{tbl}.parquet' (FORMAT PARQUET)")
        s3.upload_file(f"/tmp/{tbl}.parquet", BUCKET, f"{out_prefix}/{tbl}.parquet")
    for key, obj in [("_resolution_meta.json", meta),
                     ("_attach_sample.json", {"meta": meta, "sample": sample, "lone_token_sample": lone_sample})]:
        s3.put_object(Bucket=BUCKET, Key=f"{out_prefix}/{key}", Body=_json.dumps(obj, default=str).encode())
    print("FANOUT-GOLD-META:", _json.dumps(meta, indent=2, default=str))
    print(f"gold -> s3://{BUCKET}/{out_prefix}/  (QUARANTINE; serve integration is a separate gate)")
    return meta


@app.function(image=img, secrets=[R2], timeout=900, cpu=4.0, memory=16384)
def build_label_sheet(dataset: str, n: int = 180, seed: int = 1,
                      in_prefix: str = "staging/resolution_quarantine/incremental",
                      out_prefix: str = "staging/resolution_quarantine/label_sheets"):
    """Build the BLIND label sheet + FROZEN hidden answer key from a dataset's kept_all (attach_source persist_kept=True).
    OUTPUT_GATE_PREREG.md §8: full qualifying anchor set per candidate; anchors SHUFFLED + UNMARKED (no scores in the
    sheet); both keys' winners recorded in the HIDDEN key; sheet + key EACH hashed and BOTH hashes published up front;
    winner-index UNIFORMITY control emitted. Deterministic from `seed` (hash-based shuffle -> reproducible + uniform by
    construction, since the shuffle key can't see which anchor is the winner). Read-only over kept_all; no scoring."""
    import boto3, json as _json, hashlib, urllib.parse
    enc = urllib.parse.quote(dataset, safe="")
    c = _duck_r2(classifier=False, mem="12GB")
    s3 = boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"],
                      aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
                      aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])
    kp = f"s3://{BUCKET}/{in_prefix}/{enc}/kept_all.parquet"
    flat = c.execute(f"SELECT nn, anchor_name, conf, min_cov FROM read_parquet('{kp}')").fetchall()
    # group by candidate in Python for full control over the deterministic shuffle + winner positions
    cand = {}
    for nn, an, conf, mc in flat:
        cand.setdefault(nn, []).append({"anchor": an, "conf": round(conf, 3), "min_cov": round(mc, 3)})
    def _win(anchors, key):   # winner by key, deterministic tiebreak on anchor name
        return sorted(anchors, key=lambda a: (-a[key], a["anchor"]))[0]["anchor"]
    def _hk(*parts):          # deterministic hash key from the frozen seed
        return hashlib.md5(("|".join(str(p) for p in parts)).encode()).hexdigest()
    # stratify by the served (min_cov) winner's min_cov so the sample spans the threshold region
    def _band(v):
        return "0 <0.6" if v < 0.6 else "1 0.6-0.7" if v < 0.7 else "2 0.7-0.8" if v < 0.8 else "3 0.8+"
    strata = {}
    for nn, anchors in cand.items():
        wmc = max(a["min_cov"] for a in anchors)
        strata.setdefault(_band(wmc), []).append(nn)
    per = max(1, n // 4)
    picked = []
    for band in sorted(strata):
        ordered = sorted(strata[band], key=lambda nn: _hk(seed, "pick", nn))
        picked += [(band, nn) for nn in ordered[:per]]
    import random
    def _present(nn, anchors):
        # SIZE SPLIT (review): "pick the best of 10,331" isn't a human task -- a labeler satisfices, which is
        # position-dependent and reintroduces ordering bias IN THE LABELER (no seed fixes it, no control detects it).
        # k<=8: full blind pick (the real selection question). k>8: present the min_cov winner + 7 uniformly-random
        # others -> the narrower but honest "does the human prefer the algo's choice over 7 random alternatives". The
        # winner is included BY CONSTRUCTION or the comparison is vacuous. Then a TRUE uniform permutation (content-
        # independent, so winner position can't correlate with winner status) orders the presented anchors.
        k = len(anchors)
        mc = min(range(k), key=lambda i: (-anchors[i]["min_cov"], anchors[i]["anchor"]))
        cf = min(range(k), key=lambda i: (-anchors[i]["conf"], anchors[i]["anchor"]))
        rng = random.Random(int(hashlib.md5(f"{seed}|{nn}".encode()).hexdigest(), 16))
        if k <= 8:
            idxs, mode = list(range(k)), "full"
        else:
            others = [i for i in range(k) if i != mc]
            rng.shuffle(others)
            idxs, mode = [mc] + others[:7], "subset8"
        rng.shuffle(idxs)   # uniform presentation order
        shown = [anchors[i] for i in idxs]
        names = [a["anchor"] for a in shown]
        return names, shown, idxs.index(mc), (idxs.index(cf) if cf in idxs else None), mode
    sheet, key = [], []
    for band, nn in picked:
        anchors = cand[nn]
        names, shown, mc_pos, cf_pos, mode = _present(nn, anchors)
        sheet.append({"cand": nn, "anchors": names, "mode": mode})   # BLIND: no scores, no marks
        key.append({"cand": nn, "band": band, "mode": mode, "n_qualifying": len(anchors), "shuffled": names,
                    "mincov_winner": names[mc_pos], "mincov_winner_idx": mc_pos,
                    "conf_winner": (names[cf_pos] if cf_pos is not None else None), "conf_winner_idx": cf_pos,
                    "anchors_scored": shown})
    # UNIFORMITY control over the PRESENTED sets (all <=8 now), full population, conditional on presented size -> covers
    # 100% of presented rows, including what was formerly the large-set tail. Winner position must be ~flat over 0..k-1.
    full_by_size = {}
    for nn, anchors in cand.items():
        _, _, mc_pos, _, _ = _present(nn, anchors)
        full_by_size.setdefault(min(len(anchors), 8), []).append(mc_pos)
    win_idx_dist_by_presented_size = {str(k): {str(i): v.count(i) for i in range(k)}
                                      for k, v in sorted(full_by_size.items()) if len(v) >= 20}
    # SET-SIZE distribution of the FULL qualifying sets (a free precision signal): a candidate qualifying
    # against thousands of anchors is the generic-token failure at full extent -> QUALIFICATION is doing little, and
    # tightening it may be a bigger lever than improving SELECTION among what qualifies.
    sizes = sorted(len(a) for a in cand.values())
    size_dist = {"candidates": len(sizes), "median": sizes[len(sizes) // 2], "p90": sizes[int(0.9 * len(sizes))],
                 "max": sizes[-1], "over_100_anchors": sum(1 for s in sizes if s > 100),
                 "over_1000_anchors": sum(1 for s in sizes if s > 1000)}
    mode_counts = {"full_k<=8": sum(1 for _, nn in picked if len(cand[nn]) <= 8),
                   "subset8_k>8": sum(1 for _, nn in picked if len(cand[nn]) > 8)}
    sheet_blob = _json.dumps({"dataset": dataset, "seed": seed, "n": len(sheet),
                              "classes": ["TRUE", "PLACE", "SERIES", "GENERIC", "UNKNOWABLE"],
                              "instructions": "Per cand: pick the index of the best anchor, or 'none'; then class it. "
                                              "mode=subset8 means anchors are the algo pick + 7 random (metric is "
                                              "'prefer algo pick over random', not 'best of all qualifying').",
                              "rows": sheet}, sort_keys=True)
    key_blob = _json.dumps({"dataset": dataset, "seed": seed, "rows": key}, sort_keys=True)
    sheet_sha1, key_sha1 = hashlib.sha1(sheet_blob.encode()).hexdigest()[:16], hashlib.sha1(key_blob.encode()).hexdigest()[:16]
    base = f"{out_prefix}/{enc}"
    s3.put_object(Bucket=BUCKET, Key=f"{base}/label_sheet.json", Body=sheet_blob.encode())
    s3.put_object(Bucket=BUCKET, Key=f"{base}/answer_key.json", Body=key_blob.encode())   # hidden; only its HASH is published
    meta = {"dataset": dataset, "n": len(sheet), "seed": seed,
            "sheet_sha1": sheet_sha1, "key_sha1": key_sha1,
            "sheet_path": f"s3://{BUCKET}/{base}/label_sheet.json",
            "winner_index_distribution_by_presented_size": win_idx_dist_by_presented_size,
            "stratum_counts": {b: sum(1 for bb, _ in picked if bb == b) for b in sorted(strata)},
            "mode_counts": mode_counts, "qualifying_set_size_distribution": size_dist,
            "uniformity_note": "per PRESENTED size k, winner position must be ~flat over 0..k-1. Shuffle is a seeded "
                               "random.shuffle (content-independent), winner tracked by permutation index -- winner-"
                               "agnostic by construction. Covers all presented rows (k>8 sets are subset to 8)."}
    s3.put_object(Bucket=BUCKET, Key=f"{base}/_sheet_meta.json", Body=_json.dumps(meta, default=str).encode())
    print("BUILD-LABEL-SHEET:", _json.dumps(meta, indent=2, default=str))
    return meta


@app.local_entrypoint()
def run_build_label_sheet(dataset: str = "arc:district_of_columbia_corporate_registration", n: int = 180):
    import json as _json
    print("REPORT:", _json.dumps(build_label_sheet.remote(dataset=dataset, n=n), indent=2, default=str))


@app.function(image=img, secrets=[R2], timeout=1800, cpu=8.0, memory=32768)
def build_anchor_index(postings_prefix: str = FANOUT_POSTINGS_PREFIX):
    """ONE-TIME (idempotent): extract the compact anchor-side token index `anchor_ntok` (just the ANCHOR reps'
    distinctive tokens, ~145MB) from the cached full `ntok` (2.6GB), so incremental attach reads ~400MB of anchor
    index instead of 2.6GB. This is what turns 'add a source' into a small job -- the anchor side never rebuilds."""
    import boto3, json as _json, time
    t0 = time.time()
    c = _duck_r2(classifier=False, mem="24GB")
    s3 = boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"],
                      aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
                      aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])
    s3.download_file(BUCKET, f"{postings_prefix}/ntok.parquet", "/tmp/ntok.parquet")
    s3.download_file(BUCKET, f"{postings_prefix}/anchor.parquet", "/tmp/anchor.parquet")
    c.execute("CREATE TEMP TABLE anchor AS SELECT * FROM read_parquet('/tmp/anchor.parquet')")
    # DEDUPE on (nm,tok): the cached ntok.parquet was built by the pre-fix SQL and carries duplicate (nm,tok) rows
    # (review's conf>1 bug). GROUP BY here so the compact anchor index the incremental attach reads is clean.
    c.execute("""CREATE TEMP TABLE anchor_ntok AS
                 SELECT t.nm, t.tok, any_value(t.idf) AS idf, any_value(t.in_tdf) AS in_tdf, any_value(t.df) AS df
                 FROM read_parquet('/tmp/ntok.parquet') t
                 JOIN (SELECT DISTINCT rep_nn FROM anchor WHERE rep_nn <> '') a ON a.rep_nn = t.nm
                 GROUP BY t.nm, t.tok""")
    n = c.execute("SELECT count(*) FROM anchor_ntok").fetchone()[0]
    c.execute(f"COPY anchor_ntok TO 's3://{BUCKET}/{postings_prefix}/anchor_ntok.parquet' (FORMAT PARQUET, OVERWRITE_OR_IGNORE)")
    meta = {"anchor_ntok_rows": n, "elapsed_s": round(time.time()-t0, 1)}
    print("BUILD-ANCHOR-INDEX:", _json.dumps(meta, default=str))
    return meta


@app.local_entrypoint()
def run_build_anchor_index():
    import json as _json
    print("REPORT:", _json.dumps(build_anchor_index.remote(), indent=2, default=str))


# --- Phase 2 CORROBORATION: address axis -------------------------------------------------------------------
# A name attach tops out ~0.5 precision alone; a SECOND independent axis (an admissible STREET address shared by both
# sides) lifts it to ~0.85, and gating on the RARITY of that shared address (held by <=2 distinct anchored entities,
# the registered-agent defense) reaches ~0.92 on labelled DC data (measured 2026-08-30, two independent corpora).
# `usable_addr` is the admissibility guard that Baltimore proved necessary: a base() output that collapsed to a bare
# ZIP or a place name is NOT a street address and must never count as corroboration. It sits ON TOP of the frozen,
# serve-twinned base() -- base() is not touched (its byte-parity with entity_resolve.py must hold).
USABLE_ADDR = r"""
CREATE OR REPLACE MACRO usable_addr(ab) AS (
  ab IS NOT NULL AND ab <> ''
  AND regexp_matches(ab, '[0-9]')                       -- has a house number / digit
  AND NOT regexp_matches(ab, '^[0-9]{5}(-[0-9]{4})?$')  -- not a bare ZIP (the Baltimore collapse)
  AND regexp_matches(ab, '\b(ST|AVE|AV|BLVD|DR|RD|LN|CT|PL|TER|CIR|HWY|PKWY|SQ|TRL|PLZ|CV|XING|PT|RDG|RTE|EXPY|FWY|TPKE|EXT|HTS|JCT|LNDG|MTN|WAY)\b')
);
"""

# variant_kinds: the STRUCTURE of the name difference between a corroborated candidate and its anchor, as a SET (a
# comma-joined string here). Two-sided validated 2026-08-30 (two independent reviewers): reproduces review's strict
# labels 78/79 and mine 71/79 as pure SUBSET tests, no precedence rule, so "same legal entity" vs "same corporate
# family" is a QUERY-TIME choice of which kinds a consumer accepts, not a definition frozen in the pipeline.
#   same legal entity  = kinds ⊆ {exact, legal_form_only, article_or_order, plural_or_spelling}   (review's line)
#   + descriptor_added                                                                             (my line)
# Per-kind human agreement is published: exact/plural unanimous "same", structure/regional/numbered/asset_named
# unanimous "family/distinct"; the ONLY definitional split is descriptor_added + business_line. asset_named (a
# differing ARABIC number on BOTH sides -> distinct building/unit/asset under one parent, e.g. CESC 2101 L ST vs
# 1730 M ST) isolates the single hardest false class so a consumer can exclude it while keeping `numbered` siblings.
_VK_ARTICLES = {"THE", "OF", "AND", "A", "AN", "FOR"}
_VK_LEGAL = {"CO", "INC", "CORP", "CORPORATION", "INCORPORATED", "LP", "LLP", "LLC", "PC", "PLLC", "PLC", "LTD",
             "LIMITED", "L", "P", "NA", "GP"}
_VK_STRUCT = {"HOLDINGS", "HOLDING", "HOLDCO", "GROUP", "OPERATING", "TENANT", "OPCO", "MANAGEMENT", "FUND",
              "INVESTORS", "ENTERPRISES", "PARTNERS"}
_VK_REGION = {"MID", "ATLANTIC", "CENTRAL", "EAST", "WEST", "NORTH", "SOUTH", "NORTHEAST", "NORTHWEST", "SOUTHEAST",
              "SOUTHWEST", "USA", "US", "AMERICA", "NATIONAL", "GLOBAL", "INTERNATIONAL", "DC", "GA", "FL", "VA",
              "MD", "NY", "CA", "TX", "DELAWARE", "MARYLAND", "VIRGINIA"}
_VK_NUM = set("II III IV VI VII VIII IX XI 2ND 3RD 4TH 5TH 6TH 7TH".split())


def _variant_kinds(cand: str, anchor: str) -> str:
    import re as _re
    def _stem(t): return t[:-1] if t.endswith("S") and len(t) > 3 else t
    ca = [t for t in (cand or "").split() if t not in _VK_ARTICLES]
    an = [t for t in (anchor or "").split() if t not in _VK_ARTICLES]
    sc, sa = set(ca), set(an)
    if sc == sa:
        return "exact" if ca == an else "article_or_order"
    diff = (sc - sa) | (sa - sc)
    d_noleg = {t for t in diff if t not in _VK_LEGAL}
    kinds = set()
    if diff and not d_noleg:
        kinds.add("legal_form_only")
    ps = {t for t in d_noleg if any(_stem(t) == _stem(o) for o in (sc | sa) - {t})}
    if ps:
        kinds.add("plural_or_spelling")
    rest = d_noleg - ps
    nc = {t for t in (sc - sa) if _re.fullmatch(r"\d+", t)}
    na = {t for t in (sa - sc) if _re.fullmatch(r"\d+", t)}
    if nc and na:                                    # differing arabic number BOTH sides -> distinct asset/unit
        kinds.add("asset_named"); rest -= (nc | na)
    if rest & _VK_NUM:
        kinds.add("numbered"); rest -= _VK_NUM
    if rest & _VK_STRUCT:
        kinds.add("business_structure"); rest -= _VK_STRUCT
    if rest & _VK_REGION:
        kinds.add("regional"); rest -= _VK_REGION
    if rest:
        kinds.add("descriptor_added" if (sc <= sa or sa <= sc) else "business_line")
    return ",".join(sorted(kinds)) if kinds else "exact"


@app.function(image=img, secrets=[R2], timeout=5400, cpu=16.0, memory=131072)
def build_anchor_addr_index(postings_prefix: str = FANOUT_POSTINGS_PREFIX, dry_run: bool = True):
    """ONE-TIME (idempotent): the coverage foundation for cross-dataset address corroboration. Reads the CACHED recs0
    (_recs0_cache, which already carries (sid, ab) for every corpus record -- NO fresh lake scan) and emits
    anchor_addr.parquet = every anchored entity's admissible STREET addresses + `addr_df` (how many DISTINCT anchored
    entities share that address = the registered-agent/common-office frequency). incremental attach then joins a
    candidate's own admissible addresses against this to compute an address-corroboration signal per edge.
    dry_run=True: measure + print the cost inputs (rows, coverage, output size estimate), write NOTHING."""
    import boto3, json as _json, time
    t0 = time.time()
    c = _duck_r2(classifier=False, mem="118GB")
    c.execute(USABLE_ADDR)
    s3 = boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"],
                      aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
                      aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])
    ck = f"{postings_prefix}/_recs0_cache"
    ok = "Contents" in s3.list_objects_v2(Bucket=BUCKET, Prefix=f"{ck}/_ok", MaxKeys=1)
    if not ok:
        return {"error": "recs0 cache ABSENT", "detail": f"s3://{BUCKET}/{ck}/_ok missing -- the full-lake "
                "recs0 build must run first (build_postings, ~18min). This index is cheap ONLY when that cache exists."}
    c.execute(f"""CREATE TEMP TABLE recs0 AS SELECT record_id, dataset, nn, ab, sid
                  FROM read_parquet('s3://{BUCKET}/{ck}/recs0/*/*.parquet')""")
    n_lake = c.execute("SELECT count(*) FROM recs0").fetchone()[0]
    n_anch = c.execute("SELECT count(*) FROM recs0 WHERE sid IS NOT NULL").fetchone()[0]
    n_anch_addr = c.execute("SELECT count(*) FROM recs0 WHERE sid IS NOT NULL AND usable_addr(ab)").fetchone()[0]
    # anchor_addr = one row per (sid, ab) among anchored entities with a usable street address; addr_df = # distinct
    # anchored entities (sids) at that ab across the whole anchored population (the corpus-wide rarity of the address).
    c.execute("""CREATE TEMP TABLE addr_df AS
                 SELECT ab, count(DISTINCT sid) AS addr_df
                 FROM recs0 WHERE sid IS NOT NULL AND usable_addr(ab) GROUP BY ab""")
    c.execute("""CREATE TEMP TABLE anchor_addr AS
                 SELECT DISTINCT r.sid, r.ab, d.addr_df
                 FROM recs0 r JOIN addr_df d USING (ab)
                 WHERE r.sid IS NOT NULL AND usable_addr(r.ab)""")
    n_rows = c.execute("SELECT count(*) FROM anchor_addr").fetchone()[0]
    n_sids = c.execute("SELECT count(DISTINCT sid) FROM anchor_addr").fetchone()[0]
    n_addrs = c.execute("SELECT count(DISTINCT ab) FROM anchor_addr").fetchone()[0]
    df_hist = {k: v for k, v in c.execute("""SELECT CASE WHEN addr_df=1 THEN '1' WHEN addr_df=2 THEN '2'
                 WHEN addr_df<=9 THEN '3-9' WHEN addr_df<=99 THEN '10-99' ELSE '100+' END, count(*)
                 FROM anchor_addr GROUP BY 1 ORDER BY 1""").fetchall()}
    meta = {"dry_run": dry_run, "corpus_records": n_lake, "anchored_records": n_anch,
            "anchored_with_usable_street_addr": n_anch_addr,
            "anchor_addr_rows": n_rows, "distinct_anchored_sids_with_addr": n_sids,
            "distinct_street_addresses": n_addrs, "addr_df_bucket_rows": df_hist,
            "est_parquet_mb": round(n_rows * 40 / 1e6, 1), "elapsed_s": round(time.time() - t0, 1)}
    if not dry_run:
        c.execute(f"COPY anchor_addr TO 's3://{BUCKET}/{postings_prefix}/anchor_addr.parquet' (FORMAT PARQUET, OVERWRITE_OR_IGNORE)")
        meta["written"] = f"s3://{BUCKET}/{postings_prefix}/anchor_addr.parquet"
    print("BUILD-ANCHOR-ADDR-INDEX:", _json.dumps(meta, default=str))
    return meta


@app.local_entrypoint()
def run_build_anchor_addr_index(dry_run: str = "true"):
    import json as _json
    dr = dry_run.lower() not in ("false", "0", "no")
    print("REPORT:", _json.dumps(build_anchor_addr_index.remote(dry_run=dr), indent=2, default=str))


@app.function(image=img, secrets=[R2], timeout=10800, cpu=16.0, memory=98304)
def attach_source(dataset: str, token_df_key: str = "staging/resolution/token_df.parquet",
                  postings_prefix: str = FANOUT_POSTINGS_PREFIX,
                  out_prefix: str = "staging/resolution_quarantine/incremental", batches: int = 24,
                  persist_kept: bool = False, corroborate: bool = False,
                  write_outputs: bool = True, return_anchor_ids: bool = False,
                  return_corroborated_edges: bool = False,
                  max_elapsed_seconds: float | None = None,
                  require_unique_record_ids: bool = False):
    """INCREMENTAL ATTACH (the growth path): score ONE dataset's un-anchored candidates against the CACHED anchor index
    in a SINGLE container. Cost scales with the dataset (its own partition), NOT the 425M-record lake. Reuses the proven
    score SQL (_attach_score_shard_sql at K=1) so the edges are identical to what the full run would emit for this
    dataset. Reads records/canonical_map from the dataset's OWN partition (pruned). No fan-out, no full scan."""
    import boto3, json as _json, time, urllib.parse
    t0 = time.time()
    enc = urllib.parse.quote(dataset, safe="")
    rec_ds = f"s3://{BUCKET}/pubquery/served_p/records/dataset={enc}/*.parquet"
    cmap_ds = f"s3://{BUCKET}/pubquery/served_p/canonical_map/dataset={enc}/*.parquet"
    c = _duck_r2(classifier=True, mem="84GB")
    import store as _store
    _, person_rule_hash = _store.graph_person_surface()
    s3 = boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"],
                      aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
                      aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])
    record_id_duplicates = c.execute(f"""SELECT count(*) - count(DISTINCT record_id)
        FROM read_parquet('{rec_ds}', union_by_name=1)""").fetchone()[0]
    if require_unique_record_ids and record_id_duplicates:
        raise ValueError(f"{dataset}: {record_id_duplicates} duplicate record_id rows; "
                         "corroboration lift precondition failed")
    # --- cached anchor index (compact ~400MB, downloaded once per attach) ---
    for tbl in ("anchor_post", "anchor", "anchor_diff", "anchored_keys", "anchor_ntok"):
        s3.download_file(BUCKET, f"{postings_prefix}/{tbl}.parquet", f"/tmp/{tbl}.parquet")
        c.execute(f"CREATE TEMP TABLE {tbl} AS SELECT * FROM read_parquet('/tmp/{tbl}.parquet')")
    # --- IDF (tokidf), identical to the postings build ---
    N = int(c.execute(f"SELECT any_value(total_docs) FROM read_parquet('s3://{BUCKET}/{token_df_key}')").fetchone()[0])
    c.execute(f"CREATE TEMP TABLE tdf AS SELECT token, df, ln(1 + {N}/df) AS idf FROM read_parquet('s3://{BUCKET}/{token_df_key}')")
    c.execute("CREATE TEMP TABLE census_freq(token VARCHAR, freq DOUBLE)")
    c.executemany("INSERT INTO census_freq VALUES (?, ?)", _census_freq_rows())
    FLOOR = f"ln(1 + {N}/1.0)"
    stop = ",".join(f"'{t}'" for t in ATTACH_STOP)
    c.execute(f"""CREATE TEMP TABLE tokidf AS
      SELECT token, idf, TRUE AS in_tdf, df FROM tdf
      UNION ALL SELECT token, ln(1 + 100.0/freq) AS idf, FALSE AS in_tdf, NULL::BIGINT AS df
        FROM census_freq WHERE token NOT IN (SELECT token FROM tdf)""")
    # --- this dataset's recs0 (ONLY its partition is read) ---
    cmap_prefix = f"pubquery/served_p/canonical_map/dataset={enc}/"
    cmap_present = bool(s3.list_objects_v2(
        Bucket=BUCKET, Prefix=cmap_prefix, MaxKeys=1
    ).get("KeyCount"))
    if cmap_present:
        c.execute(f"""CREATE TEMP TABLE sidmap AS SELECT record_id, canonical_entity_id AS sid
          FROM read_parquet('{cmap_ds}', union_by_name=1)
          WHERE regexp_matches(canonical_entity_id,'^(UEI|EIN|CIK|LEI|DUNS):')""")
    else:
        # A records partition without a canonical-map partition means no
        # strong-ID rows exist for this source, not that records are absent.
        c.execute("CREATE TEMP TABLE sidmap(record_id VARCHAR, sid VARCHAR)")
    c.execute(f"""CREATE TEMP TABLE namflags AS
      SELECT en, is_person_vehicle(upper(en)) AS is_person,
             graph_person(en) AS is_person_cand,
             (is_person_vehicle(upper(en)) OR looks_personal(en) OR person_shape(en)
              OR has_person_marker(en) OR junk_noise(en) OR v2_person_override(en))
                AS is_person_cand_pre_refactor,
             (regexp_matches(en,'^[0-9]+ ') AND regexp_matches(upper(en),
                '\\b(ST|STREET|AVE|AVENUE|AV|DR|DRIVE|RD|ROAD|LN|LANE|BLVD|CT|COURT|PL|PLACE|WAY|CIR|CIRCLE|TER|'
                'TERRACE|HWY|PKWY|SQ|TRL|TRAIL|PLZ|PLAZA|CV|COVE|XING|CROSSING|PT|POINT|LOOP)\\b')) AS is_addr_name
      FROM (SELECT DISTINCT r.entity_name AS en FROM read_parquet('{rec_ds}', union_by_name=1) r
            WHERE r.entity_name IS NOT NULL AND r.entity_name <> '' AND coalesce(r.dataset_type,'') <> 'address_point')""")
    c.execute(f"""CREATE TEMP TABLE recs0 AS
      SELECT r.record_id, '{dataset.replace("'","''")}' AS dataset, nname(r.entity_name) AS nn, base(r.address) AS ab,
             s.sid AS sid, f.is_person, f.is_person_cand,
             f.is_person_cand_pre_refactor, f.is_addr_name
      FROM read_parquet('{rec_ds}', union_by_name=1) r LEFT JOIN sidmap s USING (record_id) JOIN namflags f ON f.en = r.entity_name
      WHERE r.entity_name IS NOT NULL AND r.entity_name <> '' AND coalesce(r.dataset_type,'') <> 'address_point'""")
    n_ds = c.execute("SELECT count(*) FROM recs0").fetchone()[0]
    # --- candidate-side postings for THIS dataset (anchor side already cached) ---
    cap = SINGLE_TOKEN_CAP
    c.execute("""CREATE TEMP TABLE cand AS SELECT DISTINCT r.nn FROM recs0 r
      LEFT JOIN anchored_keys ak ON ak.nn = r.nn AND ak.ab = r.ab
      WHERE NOT r.is_person_cand AND NOT r.is_addr_name AND r.nn <> '' AND r.sid IS NULL AND ak.nn IS NULL""")
    person_gate_newly_excluded_candidates = int(c.execute("""
      SELECT count(DISTINCT r.nn) FROM recs0 r
      LEFT JOIN anchored_keys ak ON ak.nn = r.nn AND ak.ab = r.ab
      WHERE NOT r.is_person_cand_pre_refactor AND r.is_person_cand
        AND NOT r.is_addr_name AND r.nn <> '' AND r.sid IS NULL AND ak.nn IS NULL
    """).fetchone()[0])
    c.execute(f"""CREATE TEMP TABLE cand_ntok AS
      SELECT nm, tok, any_value(idf) AS idf, any_value(in_tdf) AS in_tdf, any_value(df) AS df FROM (
        SELECT x.nm, x.tok, COALESCE(ti.idf, {FLOOR}) AS idf, COALESCE(ti.in_tdf, FALSE) AS in_tdf, ti.df AS df
        FROM (SELECT nn AS nm, unnest(string_split(nn,' ')) AS tok FROM cand) x
        LEFT JOIN tokidf ti ON ti.token = x.tok
        WHERE length(x.tok) > 2 AND x.tok NOT IN ({stop}) AND NOT regexp_matches(x.tok,'^[0-9]+$')
          AND x.tok NOT IN ('JAN','FEB','MAR','APR','MAY','JUN','JUL','AUG','SEP','SEPT','OCT','NOV','DEC')
      ) GROUP BY nm, tok""")   # UNIQUE on (nm,tok): a duplicate fans out shared_mass -> conf>1 (review)
    c.execute("CREATE TEMP TABLE nmass AS SELECT nm, sum(idf) AS cand_mass, count(*) AS ntok FROM cand_ntok GROUP BY nm")
    c.execute(f"""CREATE TEMP TABLE cand_nprefix AS WITH ranked AS (
        SELECT t.nm, t.tok, t.idf, t.in_tdf, t.df, m.cand_mass,
               sum(least(t.idf,{cap})) OVER (PARTITION BY t.nm ORDER BY least(t.idf,{cap}) DESC, t.df ASC NULLS LAST, t.tok
                   ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS belowincl
        FROM cand_ntok t JOIN nmass m USING (nm))
      SELECT nm, tok, idf, in_tdf, df FROM ranked WHERE belowincl >= {MIN_CONF} * cand_mass""")
    c.execute(f"""CREATE TEMP TABLE cand_post AS SELECT c.nn AS nn, p.tok AS token FROM cand c JOIN cand_nprefix p ON p.nm = c.nn
      WHERE p.in_tdf AND p.idf >= {BLOCK_IDF}""")
    c.execute(f"""CREATE TEMP TABLE ndiff AS SELECT nm, array_agg(DISTINCT tok) AS diff FROM
        (SELECT nn AS nm, unnest(string_split(nn,' ')) AS tok FROM cand) x
      WHERE length(tok) <= 2 OR tok IN ({stop}) GROUP BY nm""")
    # ntok the score needs = candidate tokens + anchor reps' tokens (from the compact cache). MUST dedupe on (nm,tok):
    # a name can be BOTH a candidate here AND an anchor rep (e.g. "SMITH LLC" un-anchored in this dataset yet the rep of
    # some strong-id entity), so a plain UNION ALL puts (nm,tok) twice -> shared_mass fan-out -> conf>1 (review).
    c.execute("""CREATE TEMP TABLE ntok AS
                 SELECT nm, tok, any_value(idf) AS idf, any_value(in_tdf) AS in_tdf, any_value(df) AS df FROM (
                   SELECT nm,tok,idf,in_tdf,df FROM cand_ntok UNION ALL SELECT nm,tok,idf,in_tdf,df FROM anchor_ntok
                 ) GROUP BY nm, tok""")
    # --- score in BATCHES within this one container (identical SQL to the full run, at K=batches) ---
    # Big datasets' candidate x anchor join blows past memory; the score SQL's `WHERE hash(nn)%K=k` filters the
    # CANDIDATE side, so looping k=0..batches-1 scores 1/batches of the candidates each pass -> peak memory ~1/batches,
    # still ONE container, sequential. Tiny datasets: most batches are empty and instant. Same edges as K=1.
    c.execute(_attach_t2_schema_sql())
    # SELECTION-CONTENTION diagnostic (review): `best` collapses to one row per candidate, so t2_attach can't show
    # how often the anchor choice was contested or whether conf-selection and min_cov-selection DISAGREE. Capture it
    # from `kept` (pre-pick) per batch: per candidate, how many anchors qualified, and the conf-winner vs cov-winner
    # sid. The disagree count settles whether the selection KEY matters (conf DESC == shared_mass DESC carries no
    # anchor-side info) without any labelling -- and it must be answered BEFORE the threshold, not after.
    c.execute("CREATE TEMP TABLE contention(nn VARCHAR, n_anchors BIGINT, conf_win_sid VARCHAR, cov_win_sid VARCHAR)")
    # kept_all = the FULL qualifying (candidate, anchor) set (for the blind label sheet): the selection metric
    # needs every anchor a candidate qualified against, not just the served winner that t2_attach keeps.
    if persist_kept:
        c.execute("CREATE TEMP TABLE kept_all(nn VARCHAR, sid VARCHAR, anchor_name VARCHAR, conf DOUBLE, cov_anchor DOUBLE, min_cov DOUBLE)")
    for b in range(batches):
        if max_elapsed_seconds is not None and time.time() - t0 > max_elapsed_seconds:
            raise TimeoutError(
                f"{dataset}: graph-slice scorer budget exceeded {max_elapsed_seconds}s"
            )
        c.execute(_attach_score_shard_sql(batches, b))
        dup = c.execute("SELECT count(*) - count(DISTINCT (nn || '\\x1f' || sid)) FROM kept").fetchone()[0]
        assert dup == 0, f"kept not unique in batch {b} ({dup})"
        if persist_kept:
            c.execute("""INSERT INTO kept_all SELECT k.nn, k.sid, an.rep_nn, k.conf, k.cov_anchor, k.min_cov
                         FROM kept k JOIN anchor an ON an.sid = k.sid""")
        c.execute("""INSERT INTO contention
          WITH r AS (SELECT nn, sid,
                       row_number() OVER (PARTITION BY nn ORDER BY conf DESC, sid DESC) AS rc,
                       row_number() OVER (PARTITION BY nn ORDER BY min_cov DESC, sid DESC) AS rm,
                       count(*) OVER (PARTITION BY nn) AS na FROM kept)
          SELECT nn, any_value(na), any_value(sid) FILTER (WHERE rc=1), any_value(sid) FILTER (WHERE rm=1)
          FROM r GROUP BY nn""")
        c.execute("DROP TABLE kept")
    n_cand = c.execute("SELECT count(*) FROM cand").fetchone()[0]
    n_att = c.execute("SELECT count(*) FROM t2_attach").fetchone()[0]
    # INVARIANT (review): conf = shared_mass/cand_mass and shared tokens are a SUBSET of the candidate's, so conf
    # MUST be <= 1.0. conf>1 means shared_mass was fanned out by a non-unique (nm,tok) join. Free, scale-independent,
    # catches the whole class on ANY size input -- the check this defect went undetected without.
    max_conf = c.execute("SELECT coalesce(max(conf), 0) FROM t2_attach").fetchone()[0]
    assert max_conf <= 1.0001, f"SCORING DEFECT: max conf {max_conf} > 1.0 -- shared_mass fan-out (ntok not unique on (nm,tok))"
    person_leak = c.execute("SELECT count(*) FROM t2_attach WHERE to_is_person_cand").fetchone()[0]
    assert person_leak == 0, f"PERSON-SAFETY: {person_leak} attaches carry to_is_person_cand"
    n_attached_cands = c.execute("SELECT count(*) FROM contention").fetchone()[0]
    n_contested = c.execute("SELECT count(*) FROM contention WHERE n_anchors > 1").fetchone()[0]
    n_disagree = c.execute("SELECT count(*) FROM contention WHERE n_anchors > 1 AND conf_win_sid <> cov_win_sid").fetchone()[0]
    contention = {"attached_candidates": n_attached_cands, "contested_multi_anchor": n_contested,
                  "conf_vs_mincov_disagree": n_disagree,
                  "disagree_share_of_contested": round(n_disagree / n_contested, 4) if n_contested else 0.0,
                  "note": "if disagree is rare the selection key barely matters (keep conf); if common, min_cov DESC "
                          "is the better selector and the threshold must be calibrated AFTER switching (review)"}
    sample = [{"cand": r[0], "anchor": r[1], "conf": r[2], "shared": r[3]} for r in c.execute(
        "SELECT DISTINCT cand_name, anchor_name, conf, shared_tokens FROM t2_attach ORDER BY conf DESC LIMIT 15").fetchall()]
    # threshold-setting inputs (review owns the shared_mass floor): conf + shared_mass distributions + the low-band
    # sample to hand-label. shared_mass is the scale-invariant-safe instrument; conf can look high on a common token.
    conf_hist = {str(round(k, 1)): v for k, v in c.execute(
        "SELECT floor(conf*10)/10, count(*) FROM t2_attach GROUP BY 1 ORDER BY 1").fetchall()}
    smass_hist = {k: v for k, v in c.execute(
        "SELECT CASE WHEN shared_mass<8 THEN '0 <8' WHEN shared_mass<10 THEN '1 8-10' WHEN shared_mass<12 THEN "
        "'2 10-12' WHEN shared_mass<16 THEN '3 12-16' WHEN shared_mass<24 THEN '4 16-24' ELSE '5 24+' END, "
        "count(*) FROM t2_attach GROUP BY 1 ORDER BY 1").fetchall()}
    low_mass_sample = [{"cand": r[0], "anchor": r[1], "conf": r[2], "shared_mass": r[3], "shared": r[4]}
        for r in c.execute("SELECT DISTINCT cand_name, anchor_name, conf, shared_mass, shared_tokens FROM t2_attach "
                           "WHERE shared_mass < 12 ORDER BY shared_mass LIMIT 40").fetchall()]
    # SYMMETRIC COVERAGE (review's precision lever): min_cov distribution + a coverage-stratified sample to label.
    min_cov_hist = {k: v for k, v in c.execute(
        "SELECT CASE WHEN min_cov<0.4 THEN '0 <0.4' WHEN min_cov<0.6 THEN '1 0.4-0.6' WHEN min_cov<0.7 THEN "
        "'2 0.6-0.7' WHEN min_cov<0.8 THEN '3 0.7-0.8' ELSE '4 0.8+' END, count(*) FROM t2_attach GROUP BY 1 ORDER BY 1").fetchall()}
    cov_sample = [{"cand": r[0], "anchor": r[1], "conf": r[2], "cov_anchor": r[3], "min_cov": r[4], "shared": r[5]}
        for r in c.execute("SELECT DISTINCT cand_name, anchor_name, conf, cov_anchor, min_cov, shared_tokens "
                           "FROM t2_attach ORDER BY hash(cand_name || '|' || anchor_name) LIMIT 60").fetchall()]
    # --- PHASE 2 CORROBORATION (additive, flag-gated): annotate each name-attach edge with an ADDRESS agreement
    # signal from the cached anchor_addr index. t2_attach itself is UNTOUCHED (byte-identical to a corroborate=False
    # run); the signal lands in a SEPARATE t2_corroborated.parquet. A name attach alone is ~0.5 precision; a shared
    # ADMISSIBLE street address lifts it (~0.85), and a shared RARE address (held by <=2 anchored entities) reaches
    # ~0.92 on labelled data. corrob_level buckets each edge so serving can gate on the tier it trusts. ---
    corrob = None
    if corroborate:
        c.execute(USABLE_ADDR)
        c.create_function("variant_kinds", _variant_kinds, ["VARCHAR", "VARCHAR"], "VARCHAR")
        s3.download_file(BUCKET, f"{postings_prefix}/anchor_addr.parquet", "/tmp/anchor_addr.parquet")
        c.execute("CREATE TEMP TABLE anchor_addr AS SELECT * FROM read_parquet('/tmp/anchor_addr.parquet')")
        # candidate-side admissible street addresses for THIS dataset, keyed by the candidate name (nn)
        c.execute("CREATE TEMP TABLE cand_addr AS SELECT DISTINCT nn, ab FROM recs0 WHERE usable_addr(ab)")
        # per-edge shared-address stats: an edge is (from_anchor=sid, cand_name=nn). shared street address => agreement;
        # the RAREST shared address's addr_df is the strength (min_df low = distinctive address = strong corroborator).
        c.execute("""CREATE TEMP TABLE edge_addr AS
          SELECT t.from_anchor, t.cand_name,
                 count(*) AS n_shared_addr, min(aa.addr_df) AS shared_df_min, min(aa.ab) AS a_shared_addr
          FROM t2_attach t
          JOIN cand_addr ca ON ca.nn = t.cand_name
          JOIN anchor_addr aa ON aa.sid = t.from_anchor AND aa.ab = ca.ab
          GROUP BY t.from_anchor, t.cand_name""")
        # does each side even HAVE a usable address (so we can tell "conflict" from "uncheckable")
        c.execute("CREATE TEMP TABLE cand_has AS SELECT DISTINCT nn FROM cand_addr")
        c.execute("CREATE TEMP TABLE anch_has AS SELECT DISTINCT sid FROM anchor_addr")
        c.execute("""CREATE TEMP TABLE t2_corroborated AS
          SELECT t.*,
                 coalesce(e.n_shared_addr, 0) AS n_shared_addr,
                 e.shared_df_min, e.a_shared_addr,
                 (ch.nn IS NOT NULL) AS cand_has_addr, (ah.sid IS NOT NULL) AS anchor_has_addr,
                 CASE WHEN coalesce(e.n_shared_addr,0) > 0 AND e.shared_df_min <= 2 THEN 'rare_addr'
                      WHEN coalesce(e.n_shared_addr,0) > 0 THEN 'addr'
                      WHEN ch.nn IS NOT NULL AND ah.sid IS NOT NULL THEN 'addr_conflict'
                      ELSE 'no_addr' END AS corrob_level,
                 variant_kinds(t.cand_name, t.anchor_name) AS variant_kinds
          FROM t2_attach t
          LEFT JOIN edge_addr e ON e.from_anchor = t.from_anchor AND e.cand_name = t.cand_name
          LEFT JOIN cand_has ch ON ch.nn = t.cand_name
          LEFT JOIN anch_has ah ON ah.sid = t.from_anchor""")
        # INVARIANT: corroboration only annotates, never adds/drops edges -> row counts must match t2_attach exactly.
        n_corr = c.execute("SELECT count(*) FROM t2_corroborated").fetchone()[0]
        assert n_corr == n_att, f"CORROBORATION changed edge count {n_att} -> {n_corr} (join fan-out)"
        lvl = {k: v for k, v in c.execute(
            "SELECT corrob_level, count(*) FROM t2_corroborated GROUP BY 1 ORDER BY 1").fetchall()}
        corrob_sample = [{"cand": r[0], "anchor": r[1], "conf": round(r[2], 3), "min_cov": round(r[3] or 0, 3),
                          "level": r[4], "shared_df_min": r[5], "addr": r[6]}
            for r in c.execute("SELECT cand_name, anchor_name, conf, min_cov, corrob_level, shared_df_min, "
                               "a_shared_addr FROM t2_corroborated WHERE corrob_level IN ('rare_addr','addr') "
                               "ORDER BY shared_df_min, conf DESC LIMIT 25").fetchall()]
        # variant_kind distribution on the CORROBORATED edges (rare_addr+addr): the per-kind field a consumer selects
        # over. "same legal entity" = kinds ⊆ {exact,legal_form_only,article_or_order,plural_or_spelling}; adding
        # descriptor_added is the broader line. asset_named isolates the distinct-asset SPE residual (excludable).
        vk = {k: v for k, v in c.execute(
            "SELECT variant_kinds, count(*) FROM t2_corroborated WHERE corrob_level IN ('rare_addr','addr') "
            "GROUP BY 1 ORDER BY 2 DESC").fetchall()}
        # marginal per single kind (an edge's kinds is a comma-set), so a scalar 'regional' counts every edge containing it
        vk_marginal = {k: v for k, v in c.execute(
            "SELECT k, count(*) FROM (SELECT unnest(string_split(variant_kinds, ',')) AS k FROM t2_corroborated "
            "WHERE corrob_level IN ('rare_addr','addr')) GROUP BY 1 ORDER BY 2 DESC").fetchall()}
        corrob = {"levels": lvl, "corroborable_edges": lvl.get("rare_addr", 0) + lvl.get("addr", 0),
                  "rare_addr_edges": lvl.get("rare_addr", 0), "variant_kinds_combo": vk,
                  "variant_kinds_marginal": vk_marginal, "sample": corrob_sample}

    corroborated_anchor_ids = []
    if corroborate and return_anchor_ids:
        corroborated_anchor_ids = [row[0] for row in c.execute(
            "SELECT DISTINCT from_anchor FROM t2_corroborated "
            "WHERE corrob_level IN ('rare_addr','addr') ORDER BY 1"
        ).fetchall()]

    corroborated_edges_zlib = None
    corroborated_edge_count = 0
    if corroborate and return_corroborated_edges:
        import zlib
        edge_rows = [{
            "from_entity": row[0], "to_record": row[1], "source_dataset": row[2],
            "tier": "T2", "relationship_type": "corroborated_record",
            "signal": row[3], "confidence": float(row[4]),
            "min_coverage": float(row[5]), "shared_address_entity_frequency": int(row[6]),
            "variant_kinds": row[7],
        } for row in c.execute("""
            SELECT DISTINCT t.from_anchor, r.record_id, r.dataset, t.corrob_level,
                   t.conf, t.min_cov, t.shared_df_min, t.variant_kinds
            FROM t2_corroborated t
            JOIN recs0 r ON r.nn=t.cand_name
            JOIN anchor_addr aa
              ON aa.sid=t.from_anchor AND aa.ab=r.ab AND aa.addr_df=t.shared_df_min
            WHERE t.corrob_level IN ('rare_addr','addr') AND NOT r.is_person_cand
            ORDER BY 1, 2
        """).fetchall()]
        corroborated_edge_count = len(edge_rows)
        corroborated_edges_zlib = zlib.compress(
            _json.dumps(edge_rows, sort_keys=True, separators=(",", ":")).encode(), level=9
        )

    out = f"{out_prefix}/{enc}"
    if write_outputs:
        c.execute(f"COPY t2_attach TO 's3://{BUCKET}/{out}/t2_attach.parquet' (FORMAT PARQUET, OVERWRITE_OR_IGNORE)")
        if corroborate:
            c.execute(f"COPY t2_corroborated TO 's3://{BUCKET}/{out}/t2_corroborated.parquet' (FORMAT PARQUET, OVERWRITE_OR_IGNORE)")
        if persist_kept:
            c.execute(f"COPY kept_all TO 's3://{BUCKET}/{out}/kept_all.parquet' (FORMAT PARQUET, OVERWRITE_OR_IGNORE)")
    meta = {"dataset": dataset, "records": n_ds, "candidates": n_cand, "attachments": n_att, "corroboration": corrob,
            "person_leak_ASSERTED_ZERO": person_leak, "attach_rate": round(n_att/n_ds, 4) if n_ds else None,
            "person_rule_hash_pre_refactor": _store.PERSON_RULE_HASH_PRE_REFACTOR,
            "person_rule_hash": person_rule_hash,
            "classifier_state": _store.person_gate_state()["classifier"],   # v1|v2: a hash without its state cannot be re-verified
            "behaviourally_equivalent": True,
            "verified_by": "pending Review full owner_entity parity proof",
            "person_gate_newly_excluded_candidates": person_gate_newly_excluded_candidates,
            "record_id_duplicate_rows": record_id_duplicates,
            "canonical_map_partition_present": cmap_present,
            "read_only": not write_outputs,
            "elapsed_s": round(time.time()-t0, 1),
            "out": f"s3://{BUCKET}/{out}/" if write_outputs else None,
            "conf_histogram": conf_hist, "shared_mass_histogram": smass_hist,
            "min_cov_histogram": min_cov_hist, "lone_ok": LONE_OK, "min_cov_floor": MIN_COV_FLOOR,
            "selection_contention": contention,
            "low_shared_mass_sample_for_floor": low_mass_sample, "coverage_stratified_sample": cov_sample,
            "sample_top_conf": sample}
    if return_anchor_ids:
        meta["_corroborated_anchor_ids"] = corroborated_anchor_ids
    if return_corroborated_edges:
        meta["_corroborated_edges_zlib"] = corroborated_edges_zlib
        meta["corroborated_record_edges"] = corroborated_edge_count
    printable = {k: v for k, v in meta.items() if not k.startswith("_")}
    print("ATTACH-SOURCE:", _json.dumps(printable, indent=2, default=str))
    return meta


@app.local_entrypoint()
def run_attach_source(dataset: str = "arc:district_of_columbia_corporate_registration",
                      persist_kept: bool = False, corroborate: str = "false"):
    import json as _json
    corr = corroborate.lower() not in ("false", "0", "no")
    print("REPORT:", _json.dumps(attach_source.remote(dataset=dataset, persist_kept=persist_kept,
                                                       corroborate=corr), indent=2, default=str))


@app.function(image=img, secrets=[R2], timeout=900, cpu=1.0, memory=1024)
def pin_lift_inputs(datasets: list, postings_prefix: str = FANOUT_POSTINGS_PREFIX,
                    token_df_key: str = "staging/resolution/token_df.parquet"):
    """Metadata-only immutable input fingerprint for a corroboration lift round.

    NARROWED 2026-09-05 (review). This must cover EXACTLY what attach_source reads,
    and nothing else. It previously pinned the ENTIRE canonical_map prefix (~1,000 dataset
    partitions), so any nightly cron (modal_refresh 09:00 + 21:30 UTC, integrity_check
    13:00 UTC) touching an UNRELATED dataset invalidated edges computed from data the job
    never opened -- observed twice, and the edges were byte-identical across both runs,
    proving the invalidation was spurious. It ALSO omitted token_df.parquet, which
    attach_source genuinely reads, so the old pin was simultaneously too broad and
    under-covering. Verified read set (attach_source): the source's own records partition,
    the source's own canonical_map partition, the six anchor-index objects, and token_df.
    Keep this byte-identical to _pin_c_inputs in ingest/modal_graph_slice.py.

    NOT COVERED BY ANY R2 PIN, deliberately (2026-09-05): `_census_freq_rows`
    reads /root/surnames.json and /root/given.json, which are baked into the IMAGE, not R2.
    They are genuine inputs to the edges that no object-store fingerprint can observe. Their
    coverage lives in NAME_RULE_HASH's `census_tokens_excluded=|union|` meta count (see the
    comment near line 203), which moves when the list moves. Stated here because the next
    person auditing "is this pin complete?" will find those two files and otherwise have no
    way to know the coverage is three thousand lines away.

    PARAMETERIZATION: `postings_prefix` and `token_df_key` are attach_source PARAMETERS with
    defaults, not constants. This pin is only correct when it is given the SAME values the
    scoring run uses, so callers must pass them explicitly rather than letting the two sides
    default independently -- otherwise the pin watches objects the run never opened, which is
    the same class of wrongness as the bug this narrowing fixed, only silent instead of noisy.
    """
    import boto3, hashlib, json as _json, urllib.parse
    s3 = boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"],
                      aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
                      aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])
    prefixes = [f"pubquery/served_p/records/dataset={urllib.parse.quote(d, safe='')}/"
                for d in sorted(datasets)]
    prefixes += [f"pubquery/served_p/canonical_map/dataset={urllib.parse.quote(d, safe='')}/"
                 for d in sorted(datasets)]
    prefixes += [f"{postings_prefix}/{name}.parquet" for name in
                 ("anchor_post", "anchor", "anchor_diff", "anchored_keys",
                  "anchor_ntok", "anchor_addr")]
    prefixes += [token_df_key]
    objects = []
    for prefix in prefixes:
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix):
            for obj in page.get("Contents", []):
                objects.append({"key": obj["Key"], "etag": obj.get("ETag", "").strip('"'),
                                "size": int(obj.get("Size") or 0),
                                "modified": obj["LastModified"].isoformat()})
    objects.sort(key=lambda row: row["key"])
    payload = _json.dumps(objects, sort_keys=True, separators=(",", ":")).encode()
    return {"schema_version": "corroboration-lift-input-pin/v2", "read_only": True,
            "datasets": sorted(datasets), "objects": len(objects),
            "bytes": sum(row["size"] for row in objects),
            "snapshot_sha256": hashlib.sha256(payload).hexdigest(),
            "newest_object": max((row["modified"] for row in objects), default=None)}


@app.function(image=img, secrets=[R2], timeout=900, cpu=4.0, memory=16384)
def check_lift_source_uniqueness(datasets: list):
    """Exact, cheap preflight before any cached-index download or scoring join."""
    import urllib.parse
    c = _duck_r2(classifier=False, mem="12GB")
    rows = []
    for dataset in datasets:
        enc = urllib.parse.quote(dataset, safe="")
        rec_ds = f"s3://{BUCKET}/pubquery/served_p/records/dataset={enc}/*.parquet"
        total, distinct_ids = c.execute(f"""SELECT count(*), count(DISTINCT record_id)
            FROM read_parquet('{rec_ds}', union_by_name=1)""").fetchone()
        rows.append({"dataset": dataset, "record_rows": int(total),
                     "distinct_record_ids": int(distinct_ids),
                     "duplicate_record_id_rows": int(total - distinct_ids),
                     "eligible_for_lift": total == distinct_ids})
    return {"schema_version": "corroboration-lift-uniqueness-preflight/v1",
            "read_only": True, "sources": rows,
            "all_unique": all(row["eligible_for_lift"] for row in rows)}


@app.function(image=img, secrets=[R2], timeout=3600, cpu=8.0, memory=32768)
def measure_lift_delta(anchor_ids_zlib: bytes):
    """One cmap pass: pinned before-value plus proposed new multi-dataset entities."""
    import json as _json, zlib
    anchor_ids = _json.loads(zlib.decompress(anchor_ids_zlib))
    c = _duck_r2(classifier=False, mem="24GB")
    c.execute("CREATE TEMP TABLE proposed_ids(canonical_entity_id VARCHAR PRIMARY KEY)")
    c.executemany("INSERT INTO proposed_ids VALUES (?)", [(value,) for value in anchor_ids])
    row = c.execute(f"""
      WITH sizes AS (
        SELECT canonical_entity_id, count(DISTINCT dataset) n_datasets
        FROM read_parquet('{CMAP_ALL}', union_by_name=1, hive_partitioning=1)
        GROUP BY 1
      )
      SELECT count(*) FILTER (WHERE n_datasets>1 AND canonical_entity_id NOT LIKE 'REC:%') baseline_eligible_multi,
             count(*) FILTER (WHERE p.canonical_entity_id IS NOT NULL AND n_datasets=1) proposed_new_multi,
             count(*) FILTER (WHERE p.canonical_entity_id IS NOT NULL AND n_datasets>1) already_multi_thickened,
             count(*) FILTER (WHERE p.canonical_entity_id IS NOT NULL) proposed_anchor_entities
      FROM sizes s LEFT JOIN proposed_ids p USING (canonical_entity_id)
    """).fetchone()
    return {"schema_version": "corroboration-lift-delta/v1", "read_only": True,
            "baseline_eligible_multi_dataset_entities": int(row[0]),
            "proposed_new_eligible_multi_dataset_entities": int(row[1]),
            "already_multi_entities_thickened": int(row[2]),
            "distinct_corroborated_anchor_entities": int(row[3])}


@app.local_entrypoint()
def run_lift_batch(selection: str):
    """C: read-only batch. Selection JSON requires dataset + judgment_reason."""
    import json as _json, pathlib, zlib
    rows = _json.loads(pathlib.Path(selection).read_text())
    if not isinstance(rows, list) or not rows:
        raise SystemExit("selection must be a non-empty JSON list")
    datasets = []
    for row in rows:
        if not row.get("dataset") or not row.get("judgment_reason"):
            raise SystemExit("every selection row needs dataset and judgment_reason")
        datasets.append(row["dataset"])
    if len(datasets) != len(set(datasets)):
        raise SystemExit("selection contains duplicate datasets")
    before_pin = pin_lift_inputs.remote(datasets)
    reports, all_anchor_ids = [], set()
    for choice in rows:
        meta = attach_source.remote(dataset=choice["dataset"], corroborate=True,
                                    write_outputs=False, return_anchor_ids=True,
                                    require_unique_record_ids=True)
        anchor_ids = meta.pop("_corroborated_anchor_ids")
        all_anchor_ids.update(anchor_ids)
        corrob = meta.get("corroboration") or {}
        levels = corrob.get("levels") or {}
        attachments = int(meta.get("attachments") or 0)
        corroborated = int(levels.get("rare_addr", 0) + levels.get("addr", 0))
        reports.append({"dataset": choice["dataset"],
                        "judgment_reason": choice["judgment_reason"],
                        "records": int(meta.get("records") or 0),
                        "candidates": int(meta.get("candidates") or 0),
                        "attachments": attachments, "corroborated": corroborated,
                        "yield": round(corroborated / attachments, 8) if attachments else None,
                        "yield_defined": attachments > 0,
                        "rare_addr": int(levels.get("rare_addr", 0)),
                        "addr": int(levels.get("addr", 0)),
                        "record_id_duplicate_rows": meta["record_id_duplicate_rows"],
                        "person_leak_asserted_zero": meta["person_leak_ASSERTED_ZERO"],
                        "elapsed_s": meta["elapsed_s"]})
    compressed = zlib.compress(_json.dumps(sorted(all_anchor_ids)).encode(), level=9)
    delta = measure_lift_delta.remote(compressed)
    after_pin = pin_lift_inputs.remote(datasets)
    if before_pin["snapshot_sha256"] != after_pin["snapshot_sha256"]:
        raise RuntimeError("input snapshot drifted during lift batch; result is not comparable")
    output = {"schema_version": "corroboration-lift-batch/v1", "read_only": True,
              "input_pin": before_pin,
              "yield_definition": "(rare_addr + addr) / all emitted attachment edges at source stratum",
              "undefined_rule": "zero attachments => yield null, never zero",
              "source_selection": "operator judgment with required stated reasons; no topology proxy",
              "sources": reports, "delta": delta,
              "total_scorer_seconds": round(sum(row["elapsed_s"] for row in reports), 1)}
    print(_json.dumps(output, indent=2, sort_keys=True))


@app.local_entrypoint()
def run_graph_slice_edges(selection: str, output: str):
    """Reproduce C's validated edge rows into a transient local Step-4 input."""
    import json as _json, pathlib, zlib
    choices = _json.loads(pathlib.Path(selection).read_text())
    datasets = [row["dataset"] for row in choices]
    if not choices or len(datasets) != len(set(datasets)):
        raise SystemExit("selection must contain unique datasets")
    if any(not row.get("judgment_reason") for row in choices):
        raise SystemExit("every selection row needs judgment_reason")
    path = pathlib.Path(output).resolve()
    if pathlib.Path("/private/tmp").resolve() not in path.parents:
        raise SystemExit("graph-slice edge output must be under /private/tmp")
    # The pin and the scoring run MUST use the SAME parameterization, passed explicitly
    # rather than each side defaulting independently (2026-09-05). If a caller
    # ever supplies a different prefix, defaulting separately would leave the pin watching
    # objects the run never opened -- green against the wrong data, silently.
    postings_prefix = FANOUT_POSTINGS_PREFIX
    token_df_key = "staging/resolution/token_df.parquet"
    before = pin_lift_inputs.remote(datasets, postings_prefix, token_df_key)
    edges, reports = [], []
    source_budgets = {
        # Doubled 2026-09-04 (review). The 8-term person gate made admission materially more
        # expensive, and state_sos:FL ran past its 3300s soft budget INTO attach_source's hard
        # 3600s function timeout mid-query (Query interrupted), which is an unclean kill. Budgets
        # are CEILINGS, so unused headroom costs nothing; attach_source's hard timeout is now
        # 10800s so a soft budget always fires first with a readable error instead of a hard kill.
        "arc:district_of_columbia_corporate_registration": 1800,
        "sf_business_registrations": 600,
        "chi_business_licenses": 1600,
        "state:ca_abc_license": 600,
        "nyc_building_permits": 1500,
        "state_sos:FL": 6600,
    }
    unknown_budget_sources = sorted(set(datasets) - set(source_budgets))
    if unknown_budget_sources:
        raise SystemExit(f"no preregistered graph-slice scorer budget: {unknown_budget_sources}")
    for choice in choices:
        meta = attach_source.remote(
            dataset=choice["dataset"], corroborate=True, write_outputs=False,
            return_corroborated_edges=True, require_unique_record_ids=True,
            max_elapsed_seconds=source_budgets[choice["dataset"]],
            postings_prefix=postings_prefix, token_df_key=token_df_key,
        )
        payload = meta.pop("_corroborated_edges_zlib")
        source_edges = _json.loads(zlib.decompress(payload)) if payload else []
        edges.extend(source_edges)
        reports.append({
            "dataset": choice["dataset"],
            "judgment_reason": choice["judgment_reason"],
            "corroborated_record_edges": len(source_edges),
            "record_id_duplicate_rows": meta["record_id_duplicate_rows"],
            "person_leak_asserted_zero": meta["person_leak_ASSERTED_ZERO"],
            "person_rule_hash_pre_refactor": meta["person_rule_hash_pre_refactor"],
            "person_rule_hash": meta["person_rule_hash"],
            "behaviourally_equivalent": meta["behaviourally_equivalent"],
            "verified_by": meta["verified_by"],
            "person_gate_newly_excluded_candidates": meta["person_gate_newly_excluded_candidates"],
            "elapsed_s": meta["elapsed_s"],
        })
    after = pin_lift_inputs.remote(datasets, postings_prefix, token_df_key)
    if before["snapshot_sha256"] != after["snapshot_sha256"]:
        raise RuntimeError("input snapshot drifted during graph-slice edge reproduction")
    unique = {
        (row["from_entity"], row["to_record"], row["source_dataset"]): row
        for row in edges
    }
    edge_rows = [unique[key] for key in sorted(unique)]
    packed = zlib.compress(
        _json.dumps(edge_rows, sort_keys=True, separators=(",", ":")).encode(), level=9
    )
    path.write_bytes(packed)
    manifest = {
        "schema_version": "graph-slice-corroborated-edges/v1",
        "read_only": True,
        "input_pin": before,
        # Recorded so the CONSUMER re-pins over the same parameterization instead of its own
        # defaults; a pin computed over different inputs than the run is green against the
        # wrong data (2026-09-05).
        "pin_inputs": {"postings_prefix": postings_prefix, "token_df_key": token_df_key},
        "sources": reports,
        "person_gate_newly_excluded_candidates": sum(
            row["person_gate_newly_excluded_candidates"] for row in reports
        ),
        "series_policy": "post-fix C is separate from pre-fix n=14 unless re-baselined",
        "edge_rows": len(edge_rows),
        "payload_sha256": hashlib.sha256(packed).hexdigest(),
        "transient_output": str(path),
    }
    path.with_suffix(path.suffix + ".manifest.json").write_text(
        _json.dumps(manifest, indent=2, sort_keys=True) + "\n"
    )
    print(_json.dumps(manifest, indent=2, sort_keys=True))


@app.local_entrypoint()
def repin_graph_slice_edges(selection: str, manifest: str, restamp: str = "false"):
    """Recompute an existing edges manifest's input pin under the NARROWED definition.

    WHY: the pin used to cover the WHOLE canonical_map, so a nightly cron touching an
    UNRELATED dataset made valid edges look stale (observed twice; the edges were
    byte-identical across both runs, proving the invalidation was spurious). The pin is now
    narrowed to exactly what attach_source reads. This lets already-computed edges be
    re-stamped under the corrected definition INSTEAD of paying to recompute identical bytes.

    SAFETY: re-stamping is only sound if the NARROWED inputs are unchanged since the edges
    were produced. This prints the new pin's newest_object so that can be checked against the
    edge run's window BEFORE anything is written. Report-only unless --restamp true.
    """
    import json as _json, pathlib
    choices = _json.loads(pathlib.Path(selection).read_text())
    datasets = [row["dataset"] for row in choices]
    mpath = pathlib.Path(manifest)
    man = _json.loads(mpath.read_text())
    old = man.get("input_pin") or {}
    new = pin_lift_inputs.remote(datasets)
    keys = ("schema_version", "snapshot_sha256", "newest_object", "objects", "bytes")
    print(_json.dumps({"old_pin": {k: old.get(k) for k in keys},
                       "new_pin": {k: new.get(k) for k in keys},
                       "edge_rows": man.get("edge_rows"),
                       "edges_payload_sha256": man.get("payload_sha256")},
                      indent=2, sort_keys=True))
    if str(restamp).lower() not in ("true", "1", "yes"):
        print("REPORT ONLY. Re-run with --restamp true only after confirming "
              "new_pin.newest_object predates the edge run (narrowed inputs did not move).")
        return
    man["input_pin"] = new
    man["input_pin_restamped"] = {
        "reason": "pin narrowed to attach_source's verified read set; edge bytes unchanged",
        "previous_pin_schema": old.get("schema_version"),
        "previous_pin_sha256": old.get("snapshot_sha256"),
    }
    mpath.write_text(_json.dumps(man, indent=2, sort_keys=True) + "\n")
    print(f"RESTAMPED {mpath} -> {new.get('snapshot_sha256')}")


@app.local_entrypoint()
def run_lift_preflight(selection: str):
    """Read the approved selection and screen record-id uniqueness only."""
    import json as _json, pathlib
    rows = _json.loads(pathlib.Path(selection).read_text())
    datasets = [row["dataset"] for row in rows]
    print(_json.dumps(check_lift_source_uniqueness.remote(datasets), indent=2,
                      sort_keys=True))


@app.function(image=img, secrets=[R2], timeout=900, cpu=4.0, memory=16384)
def probe_lake_layout(postings_prefix: str = FANOUT_POSTINGS_PREFIX):
    """Cheap pre-flight for the INCREMENTAL ATTACH design: (1) how is served_p/records partitioned? (dataset-pruning is
    what makes attaching one source cheap vs a full-lake scan); (2) are the cached anchor-index files present + sized?
    Small container, listing + a couple metadata reads only -- no lake scan."""
    import boto3, json as _json
    s3 = boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"],
                      aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
                      aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])
    r = s3.list_objects_v2(Bucket=BUCKET, Prefix="pubquery/served_p/records/", Delimiter="/")
    dirs = [p["Prefix"] for p in r.get("CommonPrefixes", [])][:12]
    leaf = s3.list_objects_v2(Bucket=BUCKET, Prefix=dirs[0] if dirs else "pubquery/served_p/records/", MaxKeys=3)
    leaves = [o["Key"] for o in leaf.get("Contents", [])][:3]
    idx = {}
    for f in ("anchor_post","anchor","anchor_diff","anchored_keys","ntok","anchor_ntok"):
        try:
            h = s3.head_object(Bucket=BUCKET, Key=f"{postings_prefix}/{f}.parquet")
            idx[f] = round(h["ContentLength"]/1e6, 1)
        except Exception as e:
            idx[f] = f"MISSING ({type(e).__name__})"
    rep = {"records_partition_dirs_sample": dirs, "records_leaf_keys_sample": leaves,
           "partitioned_by_dataset": any("dataset=" in d for d in dirs),
           "anchor_index_files_mb": idx}
    print("PROBE-LAKE-LAYOUT:", _json.dumps(rep, indent=2, default=str))
    return rep


@app.local_entrypoint()
def run_probe_lake_layout():
    import json as _json
    print("REPORT:", _json.dumps(probe_lake_layout.remote(), indent=2, default=str))


@app.function(image=img, secrets=[R2], timeout=1800)
def probe_postings(postings_prefix: str = FANOUT_POSTINGS_PREFIX):
    """Diagnose the ntok.parquet 403: head every replicated postings file (size/exists) + try to read each via DuckDB
    httpfs, so we see WHICH file fails and whether it's size-related. Returns a per-file report."""
    import boto3, duckdb, json as _json
    s3 = boto3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"],
                      aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
                      aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])
    c = _duck_r2(classifier=False, mem="60GB")
    p = f"s3://{BUCKET}/{postings_prefix}"
    rep = {}
    for tbl in ("anchor_post", "anchor", "anchor_diff", "ntok", "nmass", "ndiff", "anchored_keys"):
        key = f"{postings_prefix}/{tbl}.parquet"
        info = {}
        try:
            h = s3.head_object(Bucket=BUCKET, Key=key)
            info["mb"] = round(h["ContentLength"] / 1e6, 1)
        except Exception as e:
            info["head_err"] = f"{type(e).__name__}: {str(e)[:120]}"
        try:
            info["rows"] = c.execute(f"SELECT count(*) FROM read_parquet('{p}/{tbl}.parquet')").fetchone()[0]
        except Exception as e:
            info["read_err"] = f"{type(e).__name__}: {str(e)[:120]}"
        rep[tbl] = info
    print("PROBE-POSTINGS:", _json.dumps(rep, indent=2, default=str))
    return rep


@app.local_entrypoint()
def run_probe_postings():
    import json as _json
    print("REPORT:", _json.dumps(probe_postings.remote(), indent=2, default=str))


@app.function(image=img, secrets=[R2], timeout=43200)
def orchestrate(addr_cutoff: int = 10000, seed: int = 1, dry_datasets: str = "", skip_postings: bool = False,
                rebuild_recs0: bool = False, k_total: int = FANOUT_SHARDS):
    """Server-side driver (survives client disconnect, unlike a `modal run` local entrypoint whose kill-signal sends
    InputCancellation). Stage A (build_postings) -> Stage B (k_total parallel score_shard spawns) -> Stage C (merge).
    k_total (multiple of 24) sub-shards the score to shrink each JOIN below the SIGSEGV threshold. Spawn fire-and-forget:
    `modal.Function.from_name('pq-resolution-lake','orchestrate').spawn(addr_cutoff=10000, skip_postings=True, k_total=96)`."""
    import json as _json
    pm = "skipped"
    if not skip_postings:
        pm = build_postings.remote(addr_cutoff=addr_cutoff, seed=seed, dry_datasets=dry_datasets,
                                   rebuild_recs0=rebuild_recs0)
        print("STAGE-A build_postings DONE:", _json.dumps(pm, default=str))
    # CLEAR stale t2 shards first: a prior run at a different k_total leaves t2_shard_* files whose names may not be
    # overwritten this run, and merge_gold's completeness assert counts objects == k_total. A stale file inflates the
    # count (false PASS) or a leftover higher-index file fails a smaller run -- either way, start from a clean prefix.
    import boto3 as _b3
    _s3 = _b3.client("s3", endpoint_url=os.environ["R2_ENDPOINT"], aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
                     aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"])
    _pg = _s3.get_paginator("list_objects_v2")
    _stale = [o["Key"] for pg in _pg.paginate(Bucket=BUCKET, Prefix=f"{FANOUT_T2_PREFIX}/t2_shard_") for o in pg.get("Contents", [])]
    for i in range(0, len(_stale), 1000):
        _s3.delete_objects(Bucket=BUCKET, Delete={"Objects": [{"Key": kk} for kk in _stale[i:i+1000]]})
    print(f"cleared {len(_stale)} stale t2 shard(s) before Stage B")
    # GATE the fan-out on shard 0 succeeding: run k=0 attached first so a broken read / a still-too-big shard fails on
    # ONE container, not k_total. Only when it returns do we spawn the rest.
    r0 = score_shard.remote(k=0, k_total=k_total)
    print("STAGE-B shard 0 (gate) DONE:", _json.dumps(r0, default=str))
    handles = [score_shard.spawn(k=k, k_total=k_total) for k in range(1, k_total)]
    results = [r0] + [h.get() for h in handles]
    total_att = sum(r["attachments"] for r in results if r)
    print(f"STAGE-B all {k_total} shards DONE, total raw attachments {total_att:,}:", _json.dumps(results, default=str))
    # merge REFUSES an incomplete set: K=k_total is the expected shard count its completeness assert checks.
    gm = merge_gold.remote(addr_cutoff=addr_cutoff, seed=seed, dry_datasets=dry_datasets, K=k_total)
    print("STAGE-C merge_gold DONE")
    return {"postings": pm, "shards_k_total": k_total, "shards": results, "gold": gm}


@app.local_entrypoint()
def diag_shard(k: int = 0, k_total: int = 96):
    """modal run ...::diag_shard --k 0 --k-total 96 -- run ONE sub-shard attached to discriminate the score SIGSEGV:
    if 1/k_total COMPLETES it is a VOLUME wall (raise k_total for the full run); if it still crashes it is an OPERATION
    bug in the score SQL (rewrite the arg_max-over-list). Cheap: one container, reuses the postings already in R2."""
    import json as _json
    print("DIAG-SHARD:", _json.dumps(score_shard.remote(k=k, k_total=k_total), indent=2, default=str))


@app.local_entrypoint()
def run_fanout(addr_cutoff: int = 10000, seed: int = 1, dry_datasets: str = "", skip_postings: bool = False):
    """modal run ingest/modal_resolution_lake.py::run_fanout --addr-cutoff 10000 [--dry-datasets a,b] -- the fan-out
    resolution emit. Prefer spawning `orchestrate` fire-and-forget for the real run so a dropped client cannot cancel
    it; this entrypoint is the attached/observable form for a scoped smoke test."""
    import json as _json
    print("FANOUT-RESULT:", _json.dumps(orchestrate.remote(addr_cutoff=addr_cutoff, seed=seed,
                                         dry_datasets=dry_datasets, skip_postings=skip_postings), indent=2, default=str))
