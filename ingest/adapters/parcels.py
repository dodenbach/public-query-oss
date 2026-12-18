"""Parcel (property_assessment) adapter — geojson feature -> served parcel record.

Role: SPINE. Person-BEARING (owner fields) -> the mask hits at ingest.

CRITICAL DESIGN RULE (discovered on the ga_dekalb fixture, 2026-08-20):
  The owner goes ONLY into `entity_name`, masked with store._mask_name (which
  withholds ANY non-business name, incl. bare "LAST FIRST"). Attributes are built
  from an EXPLICIT SAFE ALLOWLIST that NEVER includes a raw owner-name field.
  Reason: store._mask_attributes (the attributes backstop) deliberately does NOT
  mask bare two-word "LAST FIRST" names — doing so would over-mask legitimate
  two-word company names ("GENERAL MOTORS"). So dumping the raw property blob into
  attributes LEAKS owner names (verified: 1,235 leaks on one ga_dekalb page). The
  fix is structural: owner -> masked entity_name; attributes -> safe allowlist only.

Mask is BYTE-IDENTICAL to the serve (imports store._mask_name / _mask_attributes),
so review's parity review holds by construction. Per-county field maps below;
add a layer's owner/parcel/address/attr keys to PARCEL_FIELDS as its schema is seen.

RESOLVED — bare-"TR"-SUFFIX LEAK (fixed 2026-08-23): _mask_owner now delegates to
store._strip_role_suffix_v2, the same function the serve classifier uses in its v2
person-override (#4). Strip + re-shape catches "SURNAME FIRST [M] TR" before the mask
sees the raw name. The local _strip_role_suffix shim is deleted — parity with serve
is byte-identical by construction.

NORMALIZE() EXTENSIONS STILL TO WIRE (maps captured, logic pending): MN assembled
situs (address_parts) + dual name fields + epoch-ms dates; LA OwnerFullName-only +
null-AIN skip + centroid + YYYYMMDD; CT mdy-ampm date string; per-layer date parsers.
"""
from __future__ import annotations
import json, re

# Per-layer field map. owner = LIST of owner-name keys (mask each); attrs = SAFE allowlist.
PARCEL_FIELDS = {
    "wa_kittitas": {"parcel": "PARCELID", "owner": ["t2_Owner"], "address": "t2_Situs",
                    "amount": "t2_ValueMrkt",
                    "attrs": ["t2_AssembledLegal", "t2_SecondaryLandUse", "t2_ValueLand", "t2_ValueImp"]},
    "ga_dekalb":   {"parcel": "PARCELID", "owner": ["OWNERNME1", "OWNERNME2"], "address": "SITEADDRESS",
                    "amount": None,
                    "attrs": ["ADDRESS_NUMBER", "FULL_STREET_NAME", "PSTLADDRESS",
                              "LEGAL_BLOCK_NUMBER", "LEGAL_LOT_NUMBER"]},

    # --- Phase-1 statewide + owner layers (review maps, verified from staged
    # features 2026-08-21). NOTE: three of these need normalize() EXTENSIONS still
    # to be wired (flagged per layer), and the OWNER handling is pending review's
    # bare-"TR"-suffix leak decision (see module docstring). Maps captured here now.
    "fl_dep_statewide": {"parcel": "PARCELNO", "owner": ["OWN_NAME"], "address": "PHY_ADDR1",
                         "amount": None,
                         "attrs": ["STATE_PAR_ID", "S_LEGAL", "PHY_CITY", "PHY_ZIPCD"]},
    "nj_statewide": {"parcel": "PAMS_PIN", "owner": ["OWNER_NAME"], "address": "PROP_LOC",
                     "amount": "NET_VALUE",   # blank OWNER_NAME is real, NOT a withhold
                     "attrs": ["MUN_NAME", "COUNTY", "PROP_CLASS", "LAND_VAL", "IMPRVT_VAL",
                               "LAST_YR_TX", "DEED_BOOK", "DEED_PAGE", "SALE_PRICE",
                               "SALES_CODE", "YR_CONSTR", "CALC_ACRE"]},
    # MN: EXTENSION NEEDED — situs assembled from anumber+st_pre_dir+st_name+st_pos_typ
    # (no single situs field); DUAL name fields owner_name + tax_name (mask BOTH);
    # sale_date is epoch-ms; lowercase keys.
    "mn_statewide": {"parcel": "state_pin", "owner": ["owner_name", "tax_name"],
                     "address_parts": ["anumber", "st_pre_dir", "st_name", "st_pos_typ"],
                     "address": None, "amount": "emv_total", "date_fmt": "epoch_ms",
                     "attrs": ["co_name", "useclass1", "homestead", "year_built",
                               "fin_sq_ft", "acres_poly", "school_dst", "total_tax"]},
    # CT: parcel id CAMA_Link (town-qualified; Parcel_ID alone not statewide-unique);
    # Sale_Date is "M/D/Y H:M:S AM" string.
    "ct_cama": {"parcel": "CAMA_Link", "owner": ["Owner", "Co_Owner"], "address": "Location",
                "amount": "Sale_Price", "date_fmt": "mdy_ampm",
                "attrs": ["Town_Name", "Property_City", "Property_Zip", "State_Use_Description",
                          "Living_Area", "Land_Acres", "FIPS", "Sale_Date"]},
    # LA: EXTENSION NEEDED — use OwnerFullName ONLY (drop the 5 component owner fields);
    # SKIP features with no AIN (fully-null rows exist); centroid CENTER_LAT/LON;
    # LastSaleDate YYYYMMDD int.
    "la_county_owners": {"parcel": "AIN", "owner": ["OwnerFullName"], "address": "SitusFullAddress",
                         "amount": "LastSaleAmount", "date_fmt": "yyyymmdd",
                         "centroid": ["CENTER_LON", "CENTER_LAT"],
                         "attrs": ["UseType", "UseCode", "YearBuilt1", "SQFTmain1",
                                   "LastSaleDate", "LegalDescription", "SitusCity", "SitusZIP"]},
    # ... 24 county layers follow the same recipe as their schemas are confirmed.
}


def _clean(v):
    if v is None:
        return None
    s = str(v).strip()
    return s if s and s.lower() != "none" else None


def _mask_owner(store, name: str) -> str:
    """FAIL-CLOSED mask: withhold if the name is an individual EITHER as written OR
    after peeling trust/role suffixes via the shared serve classifier's
    _strip_role_suffix_v2. Can only move keep->withhold, NEVER the reverse (that
    direction stays reserved to the serve's own v2 person-override #4) — so it is
    strictly safer than serve, not a fork. Property holds by construction: only ever
    overrides a KEEP to WITHHELD, never un-withholds."""
    kept, kind = store._mask_name(name)
    if kind == "individual":
        return store.WITHHELD
    stripped = store._strip_role_suffix_v2(name)
    if stripped != name and store._mask_name(stripped)[1] == "individual":
        return store.WITHHELD                           # a person hidden behind a role suffix
    return kept


def normalize(props: dict, geom: dict | None, slug: str, state: str, store):
    """store is passed in (the live serve module) so the mask is the SAME code."""
    fmap = PARCEL_FIELDS.get(slug)
    if not fmap:
        return None  # refuse to ingest a layer whose schema we haven't mapped (fail closed)
    parcel = _clean(props.get(fmap["parcel"]))
    if not parcel:
        return None
    # OWNER -> masked entity_name (each owner slot masked independently, via the
    # fail-closed _mask_owner: interim trust/role-suffix normalization on top of the
    # byte-identical serve mask, keep->withhold only).
    masked = []
    for k in fmap["owner"]:
        o = _clean(props.get(k))
        if o:
            masked.append(_mask_owner(store, o))
    entity_name = "; ".join(masked) if masked else None
    # ADDRESS: a single situs field, OR assembled from component parts (MN has no single
    # situs string — anumber + st_pre_dir + st_name + st_pos_typ). Keep only if it starts
    # with a street number (the allowlist that keeps owner-name-in-situs out).
    if fmap.get("address_parts"):
        situs = " ".join(p for p in (_clean(props.get(k)) or "" for k in fmap["address_parts"]) if p)
    else:
        situs = _clean(props.get(fmap["address"])) if fmap.get("address") else ""
    situs = situs or ""
    address = situs if re.match(r"^\s*[0-9]", situs) else ""
    # GEOMETRY: pre-computed centroid (LA: CENTER_LON/CENTER_LAT) else the feature geom.
    geometry = (geom or {}).get("type")
    if fmap.get("centroid"):
        lon, lat = (_clean(props.get(fmap["centroid"][0])), _clean(props.get(fmap["centroid"][1])))
        if lon and lat:
            try:
                geometry = f"POINT({float(lon)} {float(lat)})"
            except Exception:
                pass
    # ATTRIBUTES: SAFE allowlist ONLY (never a raw owner field) + mask_attributes backstop
    attrs = {k: props.get(k) for k in fmap["attrs"] if _clean(props.get(k))}
    return {
        "record_id": f"property_assessment:{slug}:{parcel}",
        "dataset": f"property_assessment:{state}",
        "dataset_type": "property_assessment",
        "entity_name": entity_name,
        "jurisdiction": state.upper(),
        "address": address,
        "address_base": address,
        "parcel": parcel,
        "amount": _clean(props.get(fmap["amount"])) if fmap.get("amount") else None,
        "geometry": geometry,
        "attributes": store._mask_attributes(json.dumps(attrs)),
    }
