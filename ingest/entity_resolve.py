"""Entity resolution — the moat. Build-time, DERIVABLE, re-runnable.

Design (the maintainer set moat-depth as center of gravity 2026-08-25; review's five pressure-tests folded in):
see notes/Entity Resolution Architecture (the moat).

CORE INVARIANTS (each is a hard property, not a heuristic):
  * DERIVABLE (review #3): we emit EDGES (from,to,tier,signal,why) and compute clusters as a
    derived union-find view. A record's own identity is NEVER overwritten. A bad rule is fixed by
    re-deriving, not re-ingesting. Every merge carries its justifying edge for the entity view.
  * STRONG-ID CONFLICT = HARD SPLIT (review #2): two records with DIFFERENT strong ids of the
    same KIND (EIN != EIN, UEI, LEI, CIK) can never share a cluster; a lower-tier edge that would
    fuse them is REJECTED and logged. Highest-precision guardrail, deterministic, no battery needed.
  * ENTROPY + INDEPENDENCE (review #4): an address shared by many entities (registered-agent hubs,
    CT Corp / CSC) carries ~no information and is EXCLUDED from the identity signal — generalized as a
    corpus-frequency floor, not just a regex. Corroboration must be a dimension NOT in the match key.
  * CLUSTER-LEVEL SAFETY (review #1): the failure mode is not a wrong pair, it is one bad edge
    welding two large clusters into a 5,000-member blob. resolve() emits cluster metrics (max size,
    bridge edges that connect two already-large components, single-edge cohesion) so no rule ships blind.
  * NO RE-IDENTIFICATION ORACLE (person-safety): a cluster id is a stable hash of its MEMBER
    RECORD IDS, never a name+address hash — so a guessed name+address cannot recompute it and confirm a
    masked person. Person-shaped/withheld records are never given a cluster id (enforced by the caller
    excluding them from the input; battery #4 verifies).
"""
from __future__ import annotations
import re, hashlib, unicodedata
from collections import defaultdict, Counter

# ---------- strong ids: the deterministic spine ----------
_SID = re.compile(r"^(CIK|EIN|UEI|LEI|OWNCL|DUNS):", re.I)
_SID_KIND = re.compile(r"^([A-Z]+):", re.I)

def strong_ids(rec: dict) -> set[str]:
    """All strong ids on a record, as 'KIND:VALUE'. canonical_entity_id when it's a strong id,
    plus anything in attributes/external_ids the adapters carry."""
    out = set()
    c = rec.get("canonical_entity_id") or ""
    if _SID.match(c):
        out.add(c.upper())
    ext = rec.get("external_ids") or {}
    if isinstance(ext, dict):
        for k, v in ext.items():
            if v:
                out.add(f"{k.upper()}:{v}")
    return out

def _kind(sid: str) -> str:
    m = _SID_KIND.match(sid)
    return m.group(1).upper() if m else ""

# ---------- normalization (T1) ----------
# LEGAL-FORM STRIP — byte-identical to the SQL nname() alternation in modal_resolution_lake.py, which built
# the LIVE token_df at staging/resolution (rule-hash 80d00ddd3021). PARITY WITH THE PROMOTED TABLE is the
# requirement, not "best" normalization: the resolver tokenizes a name with norm_name and looks each token up
# in a table built by SQL nname, so the two tokenizers MUST agree or the IDF lookup silently misses (review,
# 2026-08-27, the Phase-1 twin-close gate). Applied AFTER the keep-class strip (dots are already -> spaces), so
# 'L.L.C.' arrives as 'L L C' and the SPACED 'L L C' alternative matches it — exactly as SQL does. NOTE (path b,
# deferred, the maintainer-gated): the BETTER handling — strip the legal form BEFORE punctuation in BOTH twins so
# 'ACME L.P.' and 'ACME LP' both collapse to 'ACME' (they diverge today: SQL/PY agree on 'ACME L P' vs 'ACME')
# — changes the tokens and therefore needs a token_df REBUILD. Measure the IDF lift on the current table first;
# rebuild only if this recall bug proves material. Tracked in the moat MOC.
_LEGAL = re.compile(r"\b(L L C|LLC|LLLP|LLP|LP|INCORPORATED|INC|CORPORATION|CORP|CO|LIMITED|LTD|PLLC|PLC|PC|"
                    r"GMBH|REIT|PTE|PVT|SCSP|NA)\b")

# nname v5 keep-class (2026-08-27): the Unicode general-category subcategories norm_name keeps,
# the exact twin of the SQL keep-class [^\p{Lu}\p{Ll}\p{Lt}\p{Lo}\p{Nd} ]. Real letters + decimal digits.
# Lm (modifier letters), Nl (roman-numeral chars) and No (super/subscripts) are DROPPED — see norm_name.
_NNAME_KEEP_CATS = frozenset({"Lu", "Ll", "Lt", "Lo", "Nd"})


# CASE-FOLD PARITY with DuckDB upper() — the COMPLETE oracle-derived diff table, not a rule (review's method,
# 2026-08-27). DuckDB uses Unicode SIMPLE (1:1) case mapping; Python str.upper() uses FULL mapping. They disagree
# on exactly 129 code points, found by sweeping ALL Unicode with duckdb-1.1.3 upper() (the PINNED engine that
# built the live token_df) as oracle and diffing against Python 3.14 str.upper() — INDEPENDENTLY reproduced by
# review, 0 disagreement, both installs valid. Three classes: (A) 28 chars Python EXPANDS but DuckDB maps to a
# distinct single char (ß + Greek iota-subscript); (B) 74 chars Python EXPANDS but DuckDB leaves (ligatures
# ﬁﬀﬃﬄﬅ, polytonic); (C) 27 chars Python maps 1:1 but DuckDB's older Unicode leaves (ƛɤᲊꟍꟛ + Garay). We inferred
# this with a rule three times (ß-only -> len==1 -> len==1+leave) and each rule had a blind spot the NEXT
# enumeration exposed; the fix is to bake the whole table. VERSION PINS: DuckDB is IRRELEVANT (1.1.3==1.5.5
# upper(), measured both ways). The pin that matters is PYTHON's — class C is exactly what Python knows is cased
# and DuckDB does not, so a Python UPGRADE silently GROWS the divergence (Garay took C from ~5 under 3.11 to 27
# under 3.14). qa/resolution/test_casemap_parity regenerates + asserts, so a Python bump trips a test instead of
# shifting IDF weights silently. Regeneration is cheap+local: dump duckdb upper(), diff vs str.upper().
_SIMPLE_UPPER = {chr(a): chr(b) for a, b in [   # (A) Python expands -> DuckDB gives a DISTINCT single char
    (0xDF, 0x1E9E),  # ß -> ẞ
    *[(cp, cp + 8) for cp in (*range(0x1F80, 0x1F88), *range(0x1F90, 0x1F98), *range(0x1FA0, 0x1FA8))],
    (0x1FB3, 0x1FBC), (0x1FC3, 0x1FCC), (0x1FF3, 0x1FFC),  # Greek ᾳ/ῃ/ῳ + prosgegrammeni
]}
# (B)+(C): the 101 code points DuckDB-1.1.3 upper() LEAVES unchanged but Python 3.14 str.upper() would alter.
_DDB_LEAVE = frozenset({
    0x149, 0x19b, 0x1f0, 0x264, 0x390, 0x3b0, 0x587, 0x1c8a, 0x1e96, 0x1e97, 0x1e98, 0x1e99, 0x1e9a, 0x1f50,
    0x1f52, 0x1f54, 0x1f56, 0x1f88, 0x1f89, 0x1f8a, 0x1f8b, 0x1f8c, 0x1f8d, 0x1f8e, 0x1f8f, 0x1f98, 0x1f99,
    0x1f9a, 0x1f9b, 0x1f9c, 0x1f9d, 0x1f9e, 0x1f9f, 0x1fa8, 0x1fa9, 0x1faa, 0x1fab, 0x1fac, 0x1fad, 0x1fae,
    0x1faf, 0x1fb2, 0x1fb4, 0x1fb6, 0x1fb7, 0x1fbc, 0x1fc2, 0x1fc4, 0x1fc6, 0x1fc7, 0x1fcc, 0x1fd2, 0x1fd3,
    0x1fd6, 0x1fd7, 0x1fe2, 0x1fe3, 0x1fe4, 0x1fe6, 0x1fe7, 0x1ff2, 0x1ff4, 0x1ff6, 0x1ff7, 0x1ffc, 0xa7cd,
    0xa7db, 0xfb00, 0xfb01, 0xfb02, 0xfb03, 0xfb04, 0xfb05, 0xfb06, 0xfb13, 0xfb14, 0xfb15, 0xfb16, 0xfb17,
    0x10d70, 0x10d71, 0x10d72, 0x10d73, 0x10d74, 0x10d75, 0x10d76, 0x10d77, 0x10d78, 0x10d79, 0x10d7a, 0x10d7b,
    0x10d7c, 0x10d7d, 0x10d7e, 0x10d7f, 0x10d80, 0x10d81, 0x10d82, 0x10d83, 0x10d84, 0x10d85,
})


def _simple_upper(s: str) -> str:
    """Reproduce DuckDB-1.1.3 upper() exactly so norm_name tokenizes byte-for-byte like the SQL nname that built
    the live token_df — the resolver looks its Python-tokenized names up in that table, so any mismatch silently
    misses. Complete oracle-derived map (see above), no rule. Verified 0-divergence vs the full duckdb-1.1.3
    upper() table over ALL Unicode, and cross-checked against review's independent derivation."""
    out = []
    for ch in s:
        m = _SIMPLE_UPPER.get(ch)
        if m is not None:
            out.append(m)               # (A) distinct simple-uppercase
        elif ord(ch) in _DDB_LEAVE:
            out.append(ch)              # (B)+(C) DuckDB leaves it unchanged
        else:
            out.append(ch.upper())      # engines agree (1:1)
    return "".join(out)

def norm_name(n: str | None) -> str:
    """SAFE tier: legal-form + punctuation + &/AND + whitespace only. NO risky abbreviation expansion
    (CONS could be CONSULTING or CONSTRUCTION) — that is a battery-gated tier, not this one.

    KNOWN TWIN DIVERGENCE — MUST FIX BEFORE token_df ADOPTION (2026-08-26; tracked, NOT a
    blocker for the measurement run). Punctuation is stripped BEFORE the legal-form pattern, so 'L.L.C.'
    becomes 'L L C' and _LEGAL (which allows dots, not spaces) no longer matches it:
        'GREYSTAR MANAGEMENT, L.L.C.'  ->  PY 'GREYSTAR MANAGEMENT L L C'  vs  SQL 'GREYSTAR MANAGEMENT'
    The SQL nname() twin only agrees on some forms because it lists 'L L C' as a literal alternative;
    'P.L.L.C.' diverges (SQL 'ACME P' / PY 'ACME P L L C') and 'L.P.'/'P.C.'/'N.A.'/'L.L.P.'/'S.A.R.L.'
    are BOTH wrong (shared 'L P' etc. residue). This is also a plain resolver recall bug independent of
    token_df ('ACME L.P.' -> 'ACME L P' but 'ACME LP' -> 'ACME', so one company written two ways won't
    self-match). Likely fix: apply the legal-form strip BEFORE punctuation in BOTH twins — needs its own
    battery (dotted + spaced + bare forms) before trust, per review. It does not affect the current
    measurement: the residue is single letters, dropped by length(t)>2, and the trust strata match RAW
    entity_name via is_person_vehicle, not nname. The invariant it violates (entropy floor measured in the
    SAME space matching happens in) goes live the moment the resolver consumes token_df. See lake_job_spec.md.

    SECOND KNOWN TWIN DIVERGENCE — CASE-FOLD ON ß (2026-08-26; tracked, NOT a blocker, NO LONGER
    a safety question). Python str.upper() maps ß -> 'SS' (WEIß -> WEISS) but DuckDB upper() maps it to ẞ
    U+1E9E (WEIß -> WEIẞ). It is NOT the punctuation fix, and it is NOT a census leak: censusfold() below
    transliterates BOTH ẞ and ß to SS, so SQL token WEIẞ and PY token WEISS BOTH fold to WEISS and the census
    exclusion fires identically in either engine. What remains is a pure token-SPACE divergence (WEIẞ vs
    WEISS in token_df), same adoption-time class as the L.L.C. one, to fix in that same batch. Deliberately
    NOT patched in nname per review's stop rule (do not keep patching the tokenizer reflexively).
    """
    if not n:
        return ""
    # CASE-FOLD PARITY with DuckDB upper() via SIMPLE (1:1) case mapping (2026-08-27) — see
    # _simple_upper: closes ß AND the whole expanding-case class (ﬁ/ﬀ/ŉ/...), which would otherwise flip a token
    # between IDF extremes depending on which engine looked it up. censusfold still folds to the census space, so
    # person-safety is unchanged; this only closes the token-SPACE divergence against the live table.
    s = _simple_upper(n).replace("&", " AND ")
    # UNICODE-AWARE keep-class, SUBCATEGORY-NARROWED (2026-08-27; nname v5). Keep only REAL letters
    # (Lu/Ll/Lt/Lo) + DECIMAL digits (Nd) + space; strip the rest. History: the enumerated blacklist was
    # surprised four times (;: -> backtick/!/? -> Unicode curly quotes/NBSP/guillemets), so v4 switched to a
    # whitelist \p{L}\p{N}. But \p{L}\p{N} was TOO BROAD: \p{N} carries Nl (roman-numeral chars) and No
    # (super/subscripts, circled numbers), and \p{L} carries Lm (modifier letters) — all typography that can
    # hide a surname behind it (SCHMID³ leaked leak_punct_only=1 on the v4 run; SCHMIDⅠ and SCHMIDᵀ evade the
    # same way). v5 narrows to the CONTENT subcategories once, by reading the class definition. The SQL nname()
    # twin uses [^\p{Lu}\p{Ll}\p{Lt}\p{Lo}\p{Nd} ] (RE2 supports the 2-letter category codes); Python's re
    # REJECTS \p{...}, so the twin keeps a char iff unicodedata.category(ch) is in that same set — the exact
    # subcategory twin, NOT \w (\w would re-admit Nl/No/Lm). Verified 0-divergence vs SQL over a battery
    # covering every kept and dropped subcategory. Diacritics are KEPT (CAFÉ/JOSÉ/MUÑOZ; É is Lu/Ll); the
    # accent FOLD is a census-anti-join step in the modal job, NOT here.
    # NFC-normalise BEFORE the keep-class strip (2026-08-27). A combining mark is category Mn,
    # which is NOT in the keep-class, so an NFD-decomposed accent becomes a SPACE and SPLITS the token:
    # NFD 'MUÑOZ' -> 'MUN OZ', and then censusfold sees MUN and OZ (neither folds to MUNOZ), so a person named
    # Muñoz in NFD encoding EVADES the census exclusion we just fixed for JOSÉ — worse, the fragments are rare
    # and land in the high-IDF df 1..3 tail. macOS filesystems emit NFD and several public feeds pass it
    # through, so this is not hypothetical. NFC first composes 'n'+combining-tilde back to 'ñ' (kept, Ll), so
    # NFD and NFC of the same name produce IDENTICAL tokens. SQL twin uses DuckDB's nfc_normalize(); verified
    # 0-divergence across engines with inputs in BOTH normal forms.
    s = unicodedata.normalize("NFC", s)
    s = "".join(ch if (ch == " " or unicodedata.category(ch) in _NNAME_KEEP_CATS) else " " for ch in s)
    s = _LEGAL.sub(" ", s)
    return re.sub(r"\s+", " ", s).strip()


# CENSUS-FOLD twin of the SQL censusfold() macro in ingest/modal_resolution_lake.py (2026-08-26).
# Maps a token into the ASCII space the census surname/given lists live in, so the person-name exclusion
# fires the same whether a name is spelled JOSE or JOSÉ, WEISS or WEIß, MOLLER or MØLLER. TRANSLITERATE the
# non-decomposable letters FIRST (they never decompose under NFKD, so strip_accents/NFKD alone leaves WEIß
# unmatched against census WEISS), THEN drop combining marks. NEVER ascii-ignore, which amputates letters by
# tradition. Keep byte-identical to the SQL macro; the modal job is the authority, this is the adoption twin.
_CENSUS_TRANSLIT = {"ß": "SS", "ẞ": "SS", "Ø": "O", "ø": "O", "Ł": "L", "ł": "L", "Æ": "AE", "æ": "AE",
                    "Đ": "D", "đ": "D", "Þ": "TH", "þ": "TH", "Ð": "D", "ð": "D"}


def _censusfold(s: str | None) -> str:
    if not s:
        return ""
    s = s.upper()
    for k, v in _CENSUS_TRANSLIT.items():
        s = s.replace(k, v)
    return "".join(ch for ch in unicodedata.normalize("NFKD", s) if not unicodedata.combining(ch))

# known commercial registered-agent fronts (belt; the frequency floor is the real guard)
# ---------- canonical address normalizer: the TWIN of SQL base() in ingest/modal_resolution_lake.py ----------
# Byte-parity with base() over 684k real addresses, parity-by-construction: ONE ordered _ADDR_OPS list applied
# here AND generated into the SQL macro, so both run identical patterns. Interim BRIDGE to OpenAddresses
# component/geocode (1c). _simple_upper pins upper() to DuckDB-1.1.3 (Python .upper() maps eszett->SS and diverges);
# whitespace and digits ASCII-pinned ([ \t\n\r\f], [0-9]) since Python re is Unicode and RE2 is ASCII. Registered
# agents are NOT special-cased (the old _AGENT list is gone): an agent address is a HUB by construction, so the
# global hub floor (make_addr_floor, distinct-nname) suppresses it. Placeholder parcels (house-number-0 / UNKNOWN)
# empty out so they never form a T1 key.
_ADDR_SUF = [
    ("STREET", "ST"), ("AVENUE", "AVE"), ("BOULEVARD", "BLVD"), ("DRIVE", "DR"), ("ROAD", "RD"),
    ("LANE", "LN"), ("COURT", "CT"), ("PLACE", "PL"), ("TERRACE", "TER"), ("CIRCLE", "CIR"),
    ("HIGHWAY", "HWY"), ("PARKWAY", "PKWY"), ("SQUARE", "SQ"), ("TRAIL", "TRL"), ("PLAZA", "PLZ"),
    ("COVE", "CV"), ("CROSSING", "XING"), ("POINT", "PT"), ("RIDGE", "RDG"), ("ROUTE", "RTE"),
    ("EXPRESSWAY", "EXPY"), ("FREEWAY", "FWY"), ("TURNPIKE", "TPKE"), ("EXTENSION", "EXT"),
    ("HEIGHTS", "HTS"), ("JUNCTION", "JCT"), ("LANDING", "LNDG"), ("MOUNTAIN", "MTN"),
]
# ADDRESS-SHAPE KEEP RULE (2026-08-28). The occupancy TAIL is not buildings, it is PLACEHOLDER junk with
# no house number and no street suffix -- "NA", "PO BOX", "COMPLETE ADDRESS", "CLARKSTON WA" (city only), "BROOKLYN",
# "NO NORFOLK ADDRESS REQUIRED" -- 6.1% of addresses / half the occupancy tail in review's corpus. Left in, two
# records sharing a name and the literal string "NA" would T1-merge; a blunt occupancy cap can't catch them (they
# sit UNDER any sane cap), and a cap low enough to catch them is the low-precision cutoff we retired. So EMPTY any
# key that isn't address-shaped, here in the normalizer (same place as the house-number-0 fix), so it never forms a
# T1 key. RULE: keep iff (leading digit) OR (leading number-word ONE..TEN) OR (contains a street suffix). BOTH the
# number-word and suffix clauses are load-bearing: a bare leading-digit test kills "ONE MICROSOFT WAY"; a bare suffix
# test kills "8 THE GREEN DOVER" (a real Delaware agent address, kept here by its leading digit). LESSON IN THE
# COMMENT ON PURPOSE (review): an earlier no-leading-digit scan found ZERO of this class and declined to add it --
# but that scan was the ASSESSOR SLICE ONLY, unrepresentative; in the broad corpus it is 6.1%. Do not re-derive this
# exclusion from an assessor-only scan. SUFFIX SET = the standardized abbreviations + WAY, deliberately CONSERVATIVE:
# ambiguous English words (PARK/RUN/BEND/GREEN) are EXCLUDED because they keep city/place collisions ("MENLO PARK");
# review owns the recall-vs-precision of this set and may broaden it against their verified corpus.
# AV INCLUDED (2026-08-28): excluding it killed 36 addresses, almost all Spanish/Portuguese "Avenida"
# (AV GUARDIA CIVIL LIMA, MAO TSE TUNG AV MAPUTO) -- a SYSTEMATIC bias against Latin American / Lusophone addresses
# (same fairness shape as the census-given-name issue), not neutral attrition; AV is an unambiguous abbreviation
# (matches only \bAV\b, never AVON) and is in store.py's own base() extract set. ROW/PATH/WALK stay EXCLUDED (place
# collisions). The MTN place-word leak (MOUNTAIN->MTN keeping "MOUNTAIN VIEW CA") is ACCEPTED: keys kept ONLY via a
# place-word suffix with no house number = 262/159,146 = 0.16%, mostly legitimate, none a MOUNTAIN VIEW in the head,
# vs COMPLETE ADDRESS at 1,109 names now killed -- ~200x smaller than what the rule fixes; a real MOUNTAIN RD keeps
# via RD regardless, so dropping MTN buys almost nothing.
_KEEP_SUF = [ab for _, ab in _ADDR_SUF] + ["WAY", "AV"]
_ADDR_KEEP = (r"^([0-9].*"
              r"|(?:ONE|TWO|THREE|FOUR|FIVE|SIX|SEVEN|EIGHT|NINE|TEN)\b.*"
              r"|.*\b(?:" + "|".join(_KEEP_SUF) + r")\b.*)$")
_ADDR_OPS = [
    ("upper",), ("collapse",),
    ("re", r"\bC\s*/\s*O\b[^0-9]*", ""),                        # strip C/O routing up to the house number
    # ORDINAL FLOOR FIRST (review): "16TH FLOOR" designator PRECEDES the keyword, and the optional designator in
    # the unit op below lets FLOOR match alone there -> run ordinal before so it is not orphaned to "16TH".
    ("re", r"\b[0-9]+(ST|ND|RD|TH)[ ]+(FLOOR|FL)\b", " "),
    # unit/suite: keyword + OPTIONAL designator that is digit-bearing ("STE 286") OR a single letter ("SUITE B").
    # The single-letter alt is [A-Z][ ]|[A-Z]$ (letter-then-space, or letter-at-end), NOT [A-Z]\b: RE2's \b is
    # ASCII-only while Python re's \b is Unicode-aware, so a single letter followed by a NON-ASCII letter (Puerto
    # Rico / Spanish assessor addresses) would part the twins under \b -- explicit delimiters keep both engines
    # identical (2026-08-28). Optional so bare "STE" is consumed; digit-or-single-letter is what stops
    # "FLOOR NEW"/"STE NY" eating a city/state (NEW/NY are not single-letter designators).
    ("re", r"\b(SUITE|STE|FLOOR|UNIT|APT|APARTMENT|ROOM|RM|BLDG|BUILDING)\b[ #]*([A-Z0-9\-]*[0-9][A-Z0-9\-]*|[A-Z][ ]|[A-Z]$)?", ""),
    ("re", r"#\s*[A-Z0-9\-]+", ""),
    ("re", r"[ ][0-9]{5}(-[0-9]{4})?( |$)", " "),               # drop 5(-4) zip, keep state before it
    ("re", r"\bFL[ ]+[0-9]{1,3}\b", " "),                       # FL floor (after zip drop; "MIAMI FL" state kept)
] + [("re", r"\b" + long + r"\b", ab) for long, ab in _ADDR_SUF] + [
    ("re", r"[^A-Z0-9 ]", " "), ("collapse",), ("trim",),
    ("re", r"^0( .*)?$", ""),                                   # house-number-0 placeholder parcel -> empty
    ("re", r"^.*\b(UNKNOWN|NONE|NULL|VACANT|NO ADDRESS|NOT AVAILABLE|TBD|UNDECLARED)\b.*$", ""),
    ("keep", _ADDR_KEEP),                                        # EMPTY if not address-shaped (see _ADDR_KEEP) -- LAST
]

def norm_addr(a: str | None) -> str:
    """Building-level canonical address key, the byte-twin of SQL base(). See _ADDR_OPS."""
    if a is None:
        return ""
    s = a
    for op in _ADDR_OPS:
        if op[0] == "upper":
            s = _simple_upper(s)
        elif op[0] == "collapse":
            s = re.sub(r"[ \t\n\r\f]+", " ", s)
        elif op[0] == "trim":
            s = s.strip()
        elif op[0] == "keep":
            m = re.match(op[1], s); s = m.group(1) if m else ""   # keep iff address-shaped, else EMPTY (twin: regexp_extract)
        else:
            s = re.sub(op[1], op[2], s)
    return s

def addr_base_macro() -> str:
    """Render the SQL base() macro from _ADDR_OPS, the SINGLE SOURCE for both address twins. norm_addr (above) and
    modal_resolution_lake.ADDR_MACROS must BOTH derive from _ADDR_OPS; qa/resolution/test_addr_twin_generated asserts
    the committed ADDR_MACROS literal equals this render byte-for-byte, so an _ADDR_OPS edit that forgets to
    regenerate the SQL fails the test instead of silently parting the twins. (base() lives as a literal, not an
    import, because the Modal image does not bake entity_resolve.py -- the test is the enforcement, run before deploy.)"""
    assert _ADDR_OPS[0] == ("upper",), (             # the seed below SKIPS _ADDR_OPS[0] (review mutation M5): an
        "addr_base_macro seeds upper(x) and iterates _ADDR_OPS[1:], so _ADDR_OPS[0] MUST be ('upper',) or an op "
        f"REPLACING it would be silently absent from the SQL twin while norm_addr applies it. Found {_ADDR_OPS[0]!r}.")
    s = "upper(x)"                                   # seed applies _ADDR_OPS[0] == ("upper",)
    for op in _ADDR_OPS[1:]:
        if op[0] == "collapse":
            s = f"regexp_replace({s}, '[ \\t\\n\\r\\f]+', ' ', 'g')"
        elif op[0] == "trim":
            s = f"trim({s})"
        elif op[0] == "upper":
            s = f"upper({s})"
        elif op[0] == "keep":
            s = f"regexp_extract({s}, '{op[1]}', 1)"   # keep iff address-shaped, else '' (twin: norm_addr re.match)
        else:
            s = f"regexp_replace({s}, '{op[1]}', '{op[2]}', 'g')"
    return f"CREATE OR REPLACE MACRO base(x) AS {s};"


# ---------- union-find with a hard strong-id-conflict constraint ----------
class _UF:
    def __init__(self, n):
        self.p = list(range(n))
        self.sids = [set() for _ in range(n)]      # strong ids reachable in this component, by root
    def find(self, x):
        while self.p[x] != x:
            self.p[x] = self.p[self.p[x]]; x = self.p[x]
        return x
    def _conflict(self, ra, rb):
        by_kind = defaultdict(set)
        for s in self.sids[ra] | self.sids[rb]:
            by_kind[_kind(s)].add(s)
        return any(len(v) > 1 for v in by_kind.values())
    def union(self, a, b):
        """Returns True if merged, False if REJECTED by a strong-id conflict."""
        ra, rb = self.find(a), self.find(b)
        if ra == rb:
            return True
        if self._conflict(ra, rb):
            return False
        self.p[ra] = rb
        self.sids[rb] |= self.sids[ra]
        return True


def resolve(records: list[dict], *, addr_freq_floor: int = 25, addr_floor=None, hide_strong: bool = False) -> dict:
    """Resolve records into clusters via emitted edges. Returns edges, clusters (derived), metrics,
    and rejected-by-strong-id-conflict edges. hide_strong=True strips strong ids from the T0 pass
    (they still seed the conflict constraint via a held-out set) — for review's recall harness.
    """
    n = len(records)
    sids = [strong_ids(r) for r in records]
    uf = _UF(n)
    edges = []
    rejected = []

    # DISTINCT-NNAME count per building-level address -> the hub floor (2026-08-28: NAMES, not records).
    # The record-count floor was wrong in BOTH directions: it SUPPRESSED single-tenant addresses that filed many
    # records (LILLY CORPORATE CENTER: 2,581 records, ONE name, discarded as a "hub") and MISSED multi-tenant hubs
    # with few records each. distinct-nname-per-address proxies distinct entities at corr 0.9999 without the
    # circularity (entities are what T1 produces). A GLOBAL FROZEN floor (addr_floor, from the lake address_df)
    # OVERRIDES the local record-batch count when provided; runtime-adaptive cutoffs are self-referential (a new
    # dataset shifts the distribution and silently moves yesterday's merges), so the lake cutoff is a frozen absolute.
    addr_names = defaultdict(set)
    normed_addr = []
    normed_name = []
    for r in records:
        na = norm_addr(r.get("address"))
        nn = norm_name(r.get("entity_name"))
        normed_addr.append(na)
        normed_name.append(nn)
        if na and nn:
            addr_names[na].add(nn)
    if addr_floor is not None:
        discriminating = addr_floor                                    # global frozen distinct-name floor (callable)
    else:
        def discriminating(na):
            return bool(na) and len(addr_names[na]) < addr_freq_floor  # local distinct-name fallback (test/dev)

    # seed conflict constraint with ALL strong ids (even when hidden from the T0 merge pass, a
    # conflict must still block a lower-tier merge — that's the whole point of #2)
    for i in range(n):
        uf.sids[i] |= sids[i]

    def rid(i):
        return records[i].get("record_id", str(i))

    # T0: shared strong id -> deterministic merge (unless hidden, for the recall harness)
    if not hide_strong:
        by_sid = defaultdict(list)
        for i in range(n):
            for s in sids[i]:
                by_sid[s].append(i)
        for s, idxs in by_sid.items():
            for j in idxs[1:]:
                if uf.union(idxs[0], j):
                    edges.append({"from_record": rid(idxs[0]), "to_record": rid(j), "tier": "T0",
                                  "signal": f"strong_id:{_kind(s)}", "confidence": 1.0,
                                  "justification": {"shared_strong_id": s}})

    # T1: normalized name + a DISCRIMINATING (non-hub, non-agent) building address
    by_key = defaultdict(list)
    for i in range(n):
        nn = normed_name[i]
        na = normed_addr[i]
        if nn and discriminating(na):
            by_key[(nn, na)].append(i)
    for (nn, na), idxs in by_key.items():
        for j in idxs[1:]:
            if uf.union(idxs[0], j):
                edges.append({"from_record": rid(idxs[0]), "to_record": rid(j), "tier": "T1",
                              "signal": "name+addr_norm", "confidence": 0.9,
                              "justification": {"norm_name": nn, "norm_addr": na,
                                                "addr_distinct_names": len(addr_names[na])}})
            else:
                rejected.append({"from_record": rid(idxs[0]), "to_record": rid(j), "tier": "T1",
                                 "why": f"REJECTED strong-id conflict: {nn!r} @ {na!r}"})

    # derive clusters (never materialized onto records)
    comp = defaultdict(list)
    for i in range(n):
        comp[uf.find(i)].append(i)
    clusters = []
    for root, members in comp.items():
        rids = sorted(records[i].get("record_id", str(i)) for i in members)
        cid = "ENT:" + hashlib.sha256("\n".join(rids).encode()).hexdigest()[:24]  # opaque, member-derived
        clusters.append({"cluster_id": cid, "members": members, "size": len(members),
                         "strong_ids": sorted(set().union(*[sids[i] for i in members]) or [])})

    metrics = _cluster_metrics(clusters, edges, records, n)
    return {"edges": edges, "rejected": rejected, "clusters": clusters, "metrics": metrics}


import math


def _load_census_freq(surnames_path: str, given_path: str) -> dict:
    """{TOKEN: freq_pct} from the SAME public census lists the Modal job bakes in (server/census_*.json). This
    is the OTHER HALF of the hybrid-DF design (review): census surnames + given names are absent from
    token_df BY CONSTRUCTION (person-safety), so their IDF must come from PUBLIC FREQUENCY, not from a floor.
    Without this a common surname (SMITH, absent by construction) would score as maximally rare and bridge
    SMITH PLUMBING<->SMITH ROOFING — the person-safety guard turned into a false-bridge engine. Same filter as
    the Modal _census_tokens (given: collision None AND freq_pct>=0.001); keep the MAX freq if a token is both a
    surname and a given name (more common -> lower weight, the safe direction)."""
    import json
    surn = json.load(open(surnames_path)).get("surnames", {})    # {SURNAME: freq_pct}
    givn = json.load(open(given_path)).get("names", [])           # [{name, freq_pct, collision}]
    freq: dict = {}
    for k, v in surn.items():
        t = k.upper()
        freq[t] = max(freq.get(t, 0.0), float(v))
    for n in givn:
        if n.get("collision") is None and (n.get("freq_pct") or 0) >= 0.001:
            t = n["name"].upper()
            freq[t] = max(freq.get(t, 0.0), float(n["freq_pct"]))
    return freq


def make_token_idf(dfmap: dict, total_docs: int, census_freq: dict, floor_df: int = 1):
    """The GLOBAL entropy floor as a 4-case IDF (2026-08-27) — replaces the local-batch Counter that
    scored GLOBAL at 4.37 and false-bridged GREYSTAR<->CUSHMAN. Absence is NOT one thing:
      (1) token PRESENT in token_df           -> log(1 + N/df), the corpus IDF.
      (2) CENSUS token (surname/given)         -> log(1 + 100/freq_pct): common surname low, rare surname higher,
                                                  but NEVER the corpus-rare ceiling. This is the hybrid-DF half.
      (3) len<=2                               -> never reaches here (dropped in _name_tokens); no weight.
      (4) genuinely UNSEEN business token      -> floor at df=1. NOT arbitrary and NOT worth tuning: log(1+N/df)
                                                  is nearly flat across the rare tail (df1=16.34 df3=15.24) and
                                                  63.7% of token_df already sits at df=1, so an unseen token
                                                  scores like the MODAL token. The per-token CAP in the scorer,
                                                  not this floor, is what stops a garbled token from bridging.
    DISJOINTNESS IS ASSERTED, not handled (2026-08-27): census tokens are anti-joined OUT of token_df
    by construction, and that is MEASURED true (zero census tokens in the real table). The spec calls a census
    token found IN token_df 'a hard bug, not a judgement call', so we RAISE on it at construction rather than
    silently hand it corpus IDF — a silent branch over an impossible state is exactly how that hard bug would
    ship unnoticed. With disjointness guaranteed, a token is in at most one of {token_df, census}."""
    bug = set(dfmap) & set(census_freq)
    if bug:
        raise ValueError(f"HARD BUG (spec): {len(bug)} census token(s) present in token_df, e.g. "
                         f"{sorted(bug)[:5]} — the person-safety census anti-join FAILED; census tokens must be "
                         "absent by construction. Do NOT proceed: the entropy floor would leak surname weight.")
    N = max(1, int(total_docs))
    _floor = math.log(1 + N / max(1, floor_df))
    def idf(t: str) -> float:
        d = dfmap.get(t)
        if d is not None:
            return math.log(1 + N / d)                # (1) present business token (census-disjoint, asserted)
        f = census_freq.get(t)
        if f and f > 0:
            return math.log(1 + 100.0 / f)            # (2) census surname/given -> public frequency (percent)
        return _floor                                 # (4) genuinely unseen business token (flat rare-tail floor)
    return idf


def make_lone_ok(dfmap: dict, token_idf, *, df_min: int = 3, idf_min: float = 10.0):
    """Predicate for the LONE-TOKEN EXCEPTION (2026-08-27): a single shared token may carry an attach
    only if it is a CORROBORATED rare CORPUS token — PRESENT in token_df with df >= df_min (not a one-off typo
    that happened to land in the table) AND IDF >= idf_min (genuinely distinctive, not a common present token).
    PRESENCE is the discriminator IDF value cannot give on its own: an absent garbled token floors at MAX IDF but
    fails presence; a census surname is absent by construction so lone-SMITH fails; GREYSTAR (df=70, IDF 12.09)
    passes. This buys back part of min_shared=2's measured 15.7-pt recall cost without a flat IDF threshold (which
    fails because garbled 16.34 > GREYSTAR 12.09). review tunes (df_min, idf_min) on the recall harness + the
    false-bridge battery; if it recovers recall without reopening a false bridge it goes to the maintainer, else strict
    min_shared=2 ships with 15.7 documented."""
    def ok(t: str) -> bool:
        d = dfmap.get(t)
        return d is not None and d >= df_min and token_idf(t) >= idf_min
    return ok


def make_addr_floor(addr_name_count: dict, cutoff: int):
    """The T1 ADDRESS HUB FLOOR (2026-08-28): discriminating(addr) is True iff the canonical base()
    address is carried by FEWER than `cutoff` DISTINCT NNAMES lake-wide. Distinct names, not records — the
    record-count floor was wrong in BOTH directions (suppressed single-tenant addresses that filed many records
    like LILLY CORPORATE CENTER = 2,581 records / ONE name, and missed multi-tenant hubs with few records each).
    Distinct-nname-per-address proxies distinct entities at corr 0.9999 without the circularity (entities are what
    T1 produces, so they cannot be counted before it). `cutoff` is a FROZEN absolute chosen from the LAKE
    distribution (a registered-agent hub is a tail outlier; the 1-2 vs tail gap makes any 6..20 defensible), never
    runtime-adaptive — a self-derived cutoff would make the rule a function of its own input and silently move
    yesterday's merges when a new dataset shifts the distribution. addr_name_count is the served address_df
    {base_address: distinct_nname_count}; an address absent from it (never seen) floors to 1 -> discriminating.

    STANDING ASSUMPTION, not a deferred measurement (2026-08-28): the cutoff is calibrated on the
    FORMAL-entity population (the in-region names-vs-entities ratio needs strong ids to measure). The assessor
    population the floor primarily serves has NO strong ids by construction, so the cutoff can NEVER be validated
    on it -- a strong-id recompute only confirms the formal answer at larger n, it is the same population bigger.
    We calibrate on formal entities and APPLY to assessors ASSUMING they behave similarly; residential may not (a
    duplex with two owner names is not a hub). Testing the assessor case would need a DIFFERENT ground truth --
    parcel identity, not strong id. Placeholder parcels are handled UPSTREAM in norm_addr (house-number-0 /
    UNKNOWN -> '') so they never reach this floor."""
    def discriminating(addr: str) -> bool:
        return bool(addr) and addr_name_count.get(addr, 1) < cutoff
    return discriminating


# INTERIM stopword list. The REAL entropy floor must be a GLOBAL token document-frequency table
# computed from the whole lake (analogous to the census name lists) — local-batch IDF is fooled:
# on a 3-entity fixture 'GLOBAL' scored IDF 4.37 and false-bridged GREYSTAR GLOBAL STRATEGIC to
# CUSHMAN & WAKEFIELD GLOBAL SERVICES. Generic descriptors below are the band-aid; the global table
# is the fix (review's "external authority, not self-derived data"). Lake-dependent, the maintainer-gated.
_STOP = frozenset("AND THE OF FOR INC LLC LP CO CORP COMPANY GROUP SERVICES SERVICE MANAGEMENT "
                  "DEVELOPMENT PROPERTIES PROPERTY HOLDINGS FUND PARTNERS CAPITAL INVESTMENTS "
                  "REALTY CONSTRUCTION SYSTEMS SOLUTIONS ENTERPRISES ASSOCIATES NATIONAL AMERICAN "
                  "GLOBAL STRATEGIC INTERNATIONAL GENERAL STANDARD UNITED FIRST PREMIER ADVANCED "
                  "INTEGRATED UNIVERSAL CONSOLIDATED FEDERAL CENTRAL PACIFIC ATLANTIC EQUITY "
                  "GROWTH INCOME STUDENT HOUSING RESIDENTIAL COMMERCIAL INDUSTRIAL FEEDER REIT "
                  "TRUST INVESTORS ADVISORY GROWTH CREDIT OPPORTUNITIES VENTURES".split())

def _name_tokens(nn: str) -> list[str]:
    return [t for t in nn.split() if len(t) > 2 and t not in _STOP]


def _diff_tokens(nn: str) -> set:
    """The tokens _name_tokens DISCARDS — short (<=2 char) prefixes and _STOP descriptors — kept ONLY as a
    negative DIFFERENCE signal (2026-08-28). Two records with identical long-token sets that DIFFER
    in these are likely DISTINCT entities: PL vs SE GAINGELS FUND (2-char prefix is the whole identity), ACME
    GLOBAL vs ACME SERVICES (_STOP descriptor is the whole difference). This is a REFUSAL signal, never a weight,
    so token_df is untouched — no rebuild. Measured to make ~90% of the name-collision ceiling RESOLVABLE (short
    74.3% + stop 40.3% -> both 89.9%, ceiling 90.86% -> 99.08%). But a refusal can only LOSE recall, so the WIRED
    recovery is measured against recall_fixture separately, NOT assumed equal to the ceiling."""
    return {t for t in nn.split() if len(t) <= 2 or t in _STOP}


WITHHELD_SENTINEL = "[INDIVIDUAL — NAME WITHHELD]"


def _person_excluded(rec: dict, person_pred=None) -> bool:
    """Attachment IS aggregation, so a THIRD person-safety channel (2026-08-26): an
    attachment pointing at a withheld individual publishes 'this masked person belongs with X' — the
    linkage we masked the name to prevent, which neither the serve-null containment nor the build-time
    id fix covers. We exclude person/withheld records from the attachment pool AT GENERATION so a
    violating edge is never CONSTRUCTED (not filtered at serve — that is the query-time posture that
    produced the oracle). Default is the served sentinel; a build-time caller MUST pass person_pred (a
    real person-shape predicate over RAW names), since at build time the name is not yet masked."""
    if str(rec.get("entity_name")) == WITHHELD_SENTINEL:
        return True
    return bool(person_pred(rec)) if person_pred else False


# ACCEPTED T2 ATTACH CONFIG — "B", the maintainer-approved 2026-08-28. The name-bridge ships with the lone-token exception
# ON: a single distinctive shared token attaches iff it is a corroborated-rare CORPUS token (present in token_df,
# df>=3, IDF>=12) — see make_lone_ok. Measured lift over strict min_shared=2 (option A): +9.2 recall points, 95%
# CI [6.8, 11.8] via cluster bootstrap, precision cost near zero. min_shared_idf_min stays 0.0 (the IDF-floor was
# measured and REJECTED for the Class B series-LLC boilerplate defect; see the gate comment). Production callers
# build:  idf = make_token_idf(dfmap, N, census); lone_ok = make_lone_ok(dfmap, idf, **LONE_OK);
#         name_bridge(records, idf, lone_ok=lone_ok, **ATTACH_CONFIG)
ATTACH_CONFIG = dict(min_conf=0.35, single_token_cap=8.0, min_shared=2, min_shared_idf_min=0.0)
LONE_OK = dict(df_min=3, idf_min=12.0)


def name_bridge_attachments(records: list[dict], res: dict, *, min_conf: float = 0.35, person_pred=None,
                            token_idf=None, single_token_cap: float = 8.0, min_shared: int = 2,
                            min_shared_idf_min: float = 0.0, lone_ok=None, diff_refuse: bool = False) -> list[dict]:
    """The T2 NAME-BRIDGE as a SCORED ATTACHMENT, never a merge (2026-08-26). Links a
    strong-id-anchored cluster to name-matching records it could NOT merge with (no shared address to
    corroborate) WITHOUT collapsing identity — T3-attach-never-merge, one tier up. Attachments are a
    SEPARATE stream: they never enter the union-find, so a cluster can never grow from a name match.
    Person/withheld records are excluded from BOTH anchors and candidates at generation (see
    _person_excluded) — the third person-safety channel.

    Confidence = IDF-weighted shared-token overlap: a distinctive token ('GREYSTAR', rare across the
    corpus) carries the bridge; a common one ('SMITH', shared by many entities) carries almost nothing
    — the census-surname entropy maths (review #4). MERGE stays a separate promotion that needs an
    independent nameable signal (shared officer / NAICS / parent / temporal), earned per-signal.
    """
    clusters = res["clusters"]
    excluded = {i: _person_excluded(records[i], person_pred) for c in clusters for i in c["members"]}
    idx_name = {i: ("" if excluded[i] else norm_name(records[i].get("entity_name")))
                for c in clusters for i in c["members"]}
    # per-cluster representative name + whether it is strong-id-anchored. A cluster with ANY excluded
    # member is barred as an anchor (a person must never anchor a family) and its excluded members are
    # never emitted as candidates.
    reps, anchored, cluster_diff = {}, {}, {}
    for c in clusters:
        names = Counter(idx_name[i] for i in c["members"] if idx_name[i])
        reps[c["cluster_id"]] = names.most_common(1)[0][0] if names else ""
        has_person = any(excluded[i] for i in c["members"])
        anchored[c["cluster_id"]] = bool(c["strong_ids"]) and not has_person
        # UNION of the discarded short/_STOP tokens across the cluster's members — the DIFFERENCE signal. Union
        # (not per-member) so a legit multi-registration entity that has seen both PL and SE does not refuse a
        # third member carrying PL (2026-08-28).
        du = set()
        for i in c["members"]:
            if idx_name[i]:
                du |= _diff_tokens(idx_name[i])
        cluster_diff[c["cluster_id"]] = du
    # IDF: GLOBAL token_df (external authority) when token_idf is provided, else LOCAL batch IDF. The local one
    # is [[A check that derives its expectation from the data it validates cannot detect what is missing]] applied
    # to entropy — it scored GLOBAL at 4.37 on a 3-entity fixture and false-bridged GREYSTAR<->CUSHMAN — kept only
    # as a test fallback. The global path (make_token_idf) routes census surnames to public frequency and unseen
    # tokens to a flat floor, and the per-token CAP below (single_token_cap) is what actually stops a lone token.
    if token_idf is not None:
        IDF = token_idf                                      # (callable) 4-case global IDF
        maxidf = None                                        # peak term is OFF under the cap
    else:
        df = Counter()
        for cid, nm in reps.items():
            for t in set(_name_tokens(nm)):
                df[t] += 1
        Nloc = max(1, len(reps))
        _idf = {t: math.log(1 + Nloc / df[t]) for t in df}
        maxidf = max(_idf.values()) if _idf else 1.0
        IDF = lambda t: _idf.get(t, 0.0)

    anchors = [(c["cluster_id"], reps[c["cluster_id"]], set(_name_tokens(reps[c["cluster_id"]])),
                cluster_diff[c["cluster_id"]])
               for c in clusters if anchored[c["cluster_id"]] and reps[c["cluster_id"]]]
    atts = []
    for c in clusters:
        cid = c["cluster_id"]
        if anchored[cid]:
            continue                                   # only attach UN-anchored records to anchors
        cand_tokens = set(_name_tokens(reps[cid]))
        if not cand_tokens:
            continue
        cand_diff = cluster_diff[cid]
        best = None
        for acid, aname, atoks, adiff in anchors:
            if acid == cid:
                continue
            shared = cand_tokens & atoks
            if not shared:
                continue
            # SHORT/_STOP DIFFERENCE REFUSAL (2026-08-28): the discarded prefix/descriptor is often the
            # WHOLE identity (PL vs SE GAINGELS FUND; ACME GLOBAL vs ACME SERVICES), so if the long-token bridge
            # fires but the difference tokens CONFLICT, refuse. MUTUAL-EXCLUSIVITY, not disjointness: refuse iff
            # each side has a difference token the other lacks. NOTE (review correction to review's stated
            # "disjoint"): disjointness never fires here because both sides share common short/stop tokens (I, A,
            # OF, GP), so disjoint would miss the very PL-vs-SE case it targets; mutual-exclusivity keys on the
            # CONFLICTING tokens (SE not in {PL...} AND PL not in {SE...}) and ignores the shared ones. It still
            # accepts a multi-registration anchor's repeat prefix: a new PL member vs a cluster that has seen
            # {PL,SE} has NO exclusive token, so no refusal. Off by default; a refusal can only LOSE recall, so
            # the WIRED recovery is measured against recall_fixture, never assumed equal to the ceiling.
            if diff_refuse and (cand_diff - adiff) and (adiff - cand_diff):
                continue
            # BRIDGE GATE. min_shared_idf_min SHIPS DISABLED (0.0) — an IDF floor was tried in TWO forms and BOTH
            # measured-and-rejected (2026-08-28); recorded here so nobody re-proposes an IDF threshold
            # for the Delaware series-LLC boilerplate defect (Class B):
            #   FORM 1, "every counted token above the floor": cost 21 recall pts. "Genuine matches share
            #     distinctive tokens by definition" is FALSE — same-company names share moderate industry words
            #     (DRAINAGE/SYSTEMS/ENVIRONMENTAL ~idf 6-8) and routinely have NO shared token above the floor.
            #   FORM 2 (the code below), ">=min_shared shared AND >=1 above floor": costs ~4 recall pts to remove
            #     ~2 FPs/1000 at floor 8, and does NOT clear the class (3 of 5 boilerplate FPs survive).
            # WHY NO IDF RULE WORKS: the surviving FPs share ANGELLIST — a genuinely rare token (clears any floor)
            # that is the fund SPONSOR/PLATFORM, shared by hundreds of UNRELATED funds. Structurally identical to
            # the GREYSTAR case with the answer INVERTED: GREYSTAR = rare token across sub-brands of ONE org
            # (should attach); ANGELLIST = rare token across MANY orgs using one platform (should not). IDF cannot
            # separate parent from vendor because the difference is what the token DENOTES, not its frequency, and
            # the frequency table does not carry that. The real fix is recognising "A SERIES OF <sponsor>" as a
            # corporate FORM (like LLC) whose sponsor name is not identity-bearing — a structural, legally-defined
            # convention, NOT the whitelist-of-evaders treadmill. DEFERRED; Class B is a known unfixed defect (~14
            # of 18 observed FPs), orthogonal to the A-vs-B lone-token decision. min_shared_idf_min=0 => has_distinctive
            # is always True => the gate is pure count + lone_ok, the shipping behaviour.
            # NAME ALONE NEVER BRIDGES (2026-08-27): a single shared token bridges only via the
            # LONE-TOKEN EXCEPTION iff lone_ok(t) — present in token_df, df>=3, high IDF (corroborated rare CORPUS
            # token; garbled floors to MAX IDF but is ABSENT, census surnames absent by construction, both refused).
            if token_idf is not None:
                has_distinctive = min_shared_idf_min <= 0.0 or any(IDF(t) >= min_shared_idf_min for t in shared)
                if not (len(shared) >= min_shared and has_distinctive):
                    if not (lone_ok is not None and len(shared) == 1 and lone_ok(next(iter(shared)))):
                        continue
            cand_mass = sum(IDF(t) for t in cand_tokens) or 1.0
            if token_idf is not None:
                # PER-TOKEN CAP (2026-08-27): each shared token contributes at most single_token_cap
                # of IDF-mass, so no LONE token can carry a bridge — "name alone never merges", expressed in the
                # scorer. THIS, not the floor, is the real protection: a census surname routed to moderate weight
                # or a garbled fragment at the floor cannot alone reach min_conf. No peak term — peak WAS the
                # single-token amplifier, the exact thing being capped. review calibrates single_token_cap on
                # the garbled-token battery (the value at which two records sharing one junk token stop bridging).
                shared_mass = sum(min(IDF(t), single_token_cap) for t in shared)
                conf = round(shared_mass / cand_mass, 3)
            else:
                shared_mass = sum(IDF(t) for t in shared)
                peak = max(IDF(t) for t in shared) / maxidf
                conf = round(0.5 * (shared_mass / cand_mass) + 0.5 * peak, 3)
            if best is None or conf > best[0]:
                best = (conf, acid, aname, sorted(shared, key=lambda t: -IDF(t)))
        if best and best[0] >= min_conf:
            conf, acid, aname, shared = best
            for i in c["members"]:
                if excluded[i]:                        # third person-safety channel: never attach a person
                    continue
                atts.append({"from_entity": acid, "to_record": records[i].get("record_id"),
                             "signal": "name_bridge", "confidence": conf,
                             "justification": {"anchor_name": aname, "candidate_name": reps[cid],
                                               "shared_distinctive_tokens": shared,
                                               "peak_token_idf": round(max(IDF(t) for t in shared), 2)}})
    return atts


def name_bridge(records: list[dict], token_idf, *, min_conf: float = 0.35, single_token_cap: float = 8.0,
                min_shared: int = 2, min_shared_idf_min: float = 0.0, lone_ok=None, diff_refuse: bool = False,
                person_pred=None, addr_freq_floor: int = 25) -> list[dict]:
    """Thin deterministic entry for knob sweeps (2026-08-27): resolve() then name_bridge_attachments
    with the GLOBAL token_idf, returning attachments — so the batteries can sweep (min_conf, single_token_cap,
    min_shared, min_shared_idf_min, lone_ok, diff_refuse) without reaching into internals. token_idf must be the make_token_idf
    callable built from the SAME token_df + census the adoption gate validates (single source:
    qa/resolution/accept_token_df). min_shared_idf_min counts only DISTINCTIVE shared tokens (closes the
    SERIES+FUNDS boilerplate defect); lone_ok (make_lone_ok) enables the corroborated-rare lone-token exception."""
    res = resolve(records, addr_freq_floor=addr_freq_floor)
    return name_bridge_attachments(records, res, min_conf=min_conf, person_pred=person_pred, token_idf=token_idf,
                                   single_token_cap=single_token_cap, min_shared=min_shared,
                                   min_shared_idf_min=min_shared_idf_min, lone_ok=lone_ok, diff_refuse=diff_refuse)


def strong_id_map(records: list[dict]) -> dict:
    """{record_id: {kind: value}} — the held-out ground truth for the recall harness."""
    out = {}
    for r in records:
        rid = r.get("record_id")
        ids = {}
        for s in strong_ids(r):
            ids[_kind(s)] = s.split(":", 1)[1] if ":" in s else s
        if rid and ids:
            out[rid] = ids
    return out


def harness_inputs(records: list[dict]) -> dict:
    """Feed review's qa/resolution/harness: T1 edges with strong ids HIDDEN from the merge pass
    (so recovery is earned, not read off the answer) + the held-out {record_id:{kind:value}} truth."""
    res = resolve(records, hide_strong=True)
    return {"edges": res["edges"], "strong_ids": strong_id_map(records),
            "rejected": res["rejected"]}


def _cluster_metrics(clusters, edges, records, n) -> dict:
    """review #1 — the axis that actually breaks: what merges COMPOSE into.
    COHESION here is COMMON-KEY COVERAGE, not edge-count: a cluster is CLEAN if every member shares
    one common key (a shared strong-id, or an identical normalized name — the thing that makes it
    plausibly ONE entity). It is BRIDGED if it is only held together transitively across different
    keys (A~B on key1, B~C on key2, A and C share nothing) — that is the mass-false-merge signature,
    so a same-key star (N permits at one address) is CLEAN, not fragile."""
    sizes = sorted((c["size"] for c in clusters), reverse=True)
    multi = [c for c in clusters if c["size"] > 1]
    bridged = []
    for c in multi:
        ms = c["members"]
        names = set(norm_name(records[i].get("entity_name")) for i in ms)
        common_sid = set.intersection(*[strong_ids(records[i]) or {None} for i in ms]) if ms else set()
        common_sid.discard(None)
        # CLEAN if all members share one normalized name OR one strong id; else transitively BRIDGED
        if len(names) > 1 and not common_sid:
            bridged.append({"cluster_id": c["cluster_id"], "size": c["size"],
                            "distinct_names": len(names),
                            "sample_names": sorted(records[i].get("entity_name") for i in ms)[:4]})
    return {"records": n, "clusters": len(clusters), "merged_records": n - len(clusters),
            "max_cluster_size": sizes[0] if sizes else 0,
            "clusters_over_1": len(multi), "size_histogram": dict(Counter(sizes)),
            "bridged_clusters": bridged[:20], "n_bridged": len(bridged)}


if __name__ == "__main__":
    import json, sys, glob, os
    fixtures = sys.argv[1:] or sorted(glob.glob(os.path.join(
        os.path.dirname(__file__), "..", "..", "scratchpad", "moat", "*_raw.json")))
    for f in fixtures:
        recs = json.load(open(f)).get("results", [])
        r = resolve(recs)
        m = r["metrics"]
        name = os.path.basename(f).replace("_raw.json", "")
        pairs = len(set((x.get("entity_name"), x.get("address")) for x in recs))
        print(f"\n=== {name}: {m['records']} records, {pairs} name+addr pairs ===")
        print(f"  clusters: {m['clusters']}  (merged {m['merged_records']} records)")
        print(f"  max_cluster_size: {m['max_cluster_size']}  clusters>1: {m['clusters_over_1']}")
        print(f"  T0 edges: {sum(1 for e in r['edges'] if e['tier']=='T0')}  "
              f"T1 edges: {sum(1 for e in r['edges'] if e['tier']=='T1')}  "
              f"rejected(strong-id conflict): {len(r['rejected'])}")
        print(f"  fragile (single-edge) clusters: {m['n_fragile']}")
        for e in r["rejected"][:3]:
            print(f"    reject: {e['why']}")
