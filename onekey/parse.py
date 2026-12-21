"""Flatten OneKey's nested search results into plain rows.

OneKey responses are deeply nested and use compound dictionary keys rather than
lists: qualifications arrive as ``{"SP,1": {...}}`` where the key is
``<listCode>,<rank>``, and addresses as ``{"P,1": {...}}`` where the key is
``<typeCode>,<rank>``. These helpers pull out the fields an integration
normally wants, leaving the raw payload untouched for anything else.
"""

from __future__ import annotations

import logging

logger = logging.getLogger(__name__)


def _rank(key, value):
    """Read a rank from the entry or its compound map key."""
    rank = value.get("rank")
    if rank is None:
        rank = str(key).replace("_", ",").partition(",")[2]
    try:
        return int(rank)
    except (TypeError, ValueError):
        return 0


def _phone_type(key, value):
    """A telephone entry's type: its typeCode, else the part of its key before the rank."""
    code = value.get("typeCode")
    if code is None:
        code = str(key).replace("_", ",").partition(",")[0]
    return str(code).strip()


def _coded_values(container):
    """Normalise a OneKey coded-value map into a list ordered by rank.

    Handles both the ``ada`` and ``qualifications`` containers, which share a
    shape. Returns entries like ``{"listCode": "SP", "rank": 1, "code": "1S",
    "label": "PKA", "corporateLabel": "..."}``.
    """
    if not isinstance(container, dict):
        return []

    entries = []
    for key, value in container.items():
        if not isinstance(value, dict):
            continue
        list_code = value.get("listCode")
        if list_code is None and "," in str(key):
            list_code = str(key).split(",", 1)[0]
        entries.append(
            {
                "listCode": list_code,
                "rank": _rank(key, value),
                "code": value.get("code"),
                "label": value.get("codeLabel") or value.get("label"),
                "corporateLabel": value.get("codeCorporateLabel"),
            }
        )
    return sorted(entries, key=lambda e: (e["listCode"] or "", e["rank"]))


def first_ada_code(entity, list_code: str) -> str | None:
    """Return the first coded value on ``entity.ada`` for ``list_code``."""
    container = (entity or {}).get("ada") or {}
    matches = [
        entry
        for entry in _coded_values(container)
        if (entry.get("listCode") or "").upper() == list_code.upper() and entry.get("code")
    ]
    if not matches:
        return None
    return matches[0]["code"]


def specialties(entity):
    """Return the ``SP`` (specialty) coded values for an individual or workplace."""
    for name in ("ada", "qualifications"):
        matches = [e for e in _coded_values(entity.get(name)) if e["listCode"] == "SP"]
        if matches:
            return matches
    return []


def specialty_slots(entity, slots: int = 5) -> dict:
    """Flatten up to ``slots`` SP codes/labels as specialtyCode1..N / specialtyLabel1..N.

    Also sets ``specialtyCode`` / ``specialtyLabel`` aliases for slot 1.
    """
    specs = specialties(entity) or []
    out = {}
    for i in range(1, slots + 1):
        sp = specs[i - 1] if i - 1 < len(specs) else {}
        out[f"specialtyCode{i}"] = sp.get("code")
        out[f"specialtyLabel{i}"] = sp.get("corporateLabel") or sp.get("label")
    out["specialtyCode"] = out.get("specialtyCode1")
    out["specialtyLabel"] = out.get("specialtyLabel1")
    return out


def _read_external_keys(entity: dict) -> tuple[dict[str, str], bool]:
    """Keep the lowest numbered nonblank value. A malformed map cannot prove removals."""
    keys = entity.get("externalKeys", {})
    if not isinstance(keys, dict):
        return {}, False
    valid = True
    chosen: dict[str, tuple[int, str]] = {}
    for slot, key in keys.items():
        if not isinstance(key, dict):
            valid = False
            continue
        slot_code, _, slot_number = str(slot).partition(",")
        code = key.get("typeCode") or slot_code
        value = key.get("value")
        if not isinstance(code, str) or not isinstance(value, str):
            valid = False
            continue
        code = code.strip().upper()
        if not code.isascii() or not code.isalnum() or code != slot_code.strip().upper():
            valid = False
            continue
        value = value.strip()
        if not value:
            valid = False
            continue
        number = key.get("number")
        rank = str(slot_number if number is None else number)
        if (not rank.isascii() or not rank.isdigit() or len(rank) > 9
                or (slot_number and rank != slot_number)):
            valid = False
            continue
        number = int(rank)
        if code not in chosen or number < chosen[code][0]:
            chosen[code] = (number, value)
    return {f"externalKey{code}": value for code, (_, value) in chosen.items()}, valid


def external_key_values(entity: dict | None) -> dict[str, str]:
    """Flatten OneKey externalKeys by type, keeping valid siblings of malformed entries."""
    return _read_external_keys(entity or {})[0]


def _external_fields(entity: dict, eid: str | None, authoritative: bool) -> dict[str, str | bool]:
    values, valid = _read_external_keys(entity)
    if not valid:
        logger.warning("Malformed externalKeys for %s, preserving missing identifiers", eid)
    # Even a by-ID response can be an ID-only stub. Search summaries never prove deletion.
    has_detail = any(entity.get(field) for field in (
        "lastName", "officialName", "usualName", "stateCode", "statusCode",
    )) or "externalKeys" in entity
    complete = bool(eid and authoritative and has_detail)
    return {**values, "externalKeysLoaded": complete and valid, "externalKeysPartial": not complete}


def _telephone_slots(entity, slots: int = 2) -> dict:
    """Flatten workplace/individual telephones as telephone1..N.

    OneKey keys are typically ``1,1`` / ``1,2`` (type,rank). Also accepts
    underscore forms used in mapping paths (``1_1``).
    """
    phones = (entity or {}).get("telephones") or {}
    out = {"telephone": None, **{f"telephone{i}": None for i in range(1, slots + 1)}}
    if not isinstance(phones, dict) or not phones:
        return out

    # Keys are "type,rank"; the map also holds faxes. telephone1/2 are the
    # phones (type 1) by rank, as entity_mapping.csv's 1_1 and 1_2 paths say.
    ordered = sorted(
        (
            (key, value)
            for key, value in phones.items()
            if isinstance(value, dict) and _phone_type(key, value) == "1"
        ),
        key=lambda item: _rank(*item),
    )
    for i, (_, entry) in enumerate(ordered[:slots], start=1):
        out[f"telephone{i}"] = (
            entry.get("callNumberForSearch")
            or entry.get("callNumber")
            or entry.get("number")
            or entry.get("callNumberForDisplay")
        )
    # Alias first phone as ``telephone`` for older mappings
    out["telephone"] = out.get("telephone1")
    return out


def _denied_accesses(entity) -> dict:
    """Flatten deniedAccesses flags used by entity_mapping (noPhone, …)."""
    denied = (entity or {}).get("deniedAccesses") or {}
    if not isinstance(denied, dict):
        denied = {}
    return {
        "noPhone": denied.get("noPhone"),
        "noEmail": denied.get("noEmail"),
        "noMail": denied.get("noMail"),
        "noFax": denied.get("noFax"),
        "noVisit": denied.get("noVisit"),
    }


_ADDRESS_FIELDS = (
    "addressEid",
    "buildingLabel",
    "postalBox",
    "street",
    "postalCode",
    "city",
    "county",
    "district",
    "country",
    "addressType",
)


def _subdivision_label(town, *type_codes):
    """Return first matching subdivision localized label (e.g. COUNTY, DISTRICT)."""
    subs = (town or {}).get("subdivisions") or {}
    if not isinstance(subs, dict):
        return None
    wanted = {c.upper() for c in type_codes}
    for entry in subs.values():
        if not isinstance(entry, dict):
            continue
        code = (entry.get("typeCode") or entry.get("subdivisionType") or "").upper()
        if code in wanted:
            label = (
                entry.get("longLocalizedLabel")
                or entry.get("longLabel")
                or entry.get("shortLocalizedLabel")
            )
            if label:
                return label
    return None


def primary_address(workplace):
    """Return the flattened primary address of a workplace.

    Prefers the address of type ``P`` (principal) at the lowest rank, falling
    back to whichever address is ranked first. Always returns the same keys,
    valued None when the entity carries no address, so that flattened rows keep
    a stable column set for CSV or dataframe export.

    UK OneKey often omits ``addressLongLabel`` and only sends
    ``addressShortLabel`` (street) plus ``buildingLabel`` on the workplace
    address entry.
    """
    addresses = (workplace or {}).get("workplaceAddresses") or {}
    if not isinstance(addresses, dict) or not addresses:
        return {field: None for field in _ADDRESS_FIELDS}

    def sort_key(item):
        key, value = item
        type_code = value.get("typeCode") or str(key).split(",", 1)[0]
        return (0 if type_code == "P" else 1, _rank(key, value))

    candidates = ((key, value) for key, value in addresses.items() if isinstance(value, dict))
    _, entry = min(candidates, key=sort_key, default=(None, {}))
    return flatten_address_entry(entry)


# Order of a workplace's addresses in Dataverse: main, mailing, secondary.
ADDRESS_TYPE_ORDER = ("P", "M", "S")


def workplace_addresses(workplace):
    """Every address of a workplace, flattened, in Dataverse address-number order.

    ``workplaceAddresses`` keys each link ``{typeCode},{rank}``: P is the
    main address, M the mailing address, S a secondary one. The list holds
    P first, then M, then S, each type by rank; any other type follows, by
    code and rank. Position 1 in the list is address number 1, and so on,
    so a missing type moves the next one up. An address linked twice (under
    two types) is kept once, at its first place, because its Dataverse key
    is ``{workplaceEid} - {addressEid}``. Links without an address id are
    left out.
    """
    addresses = (workplace or {}).get("workplaceAddresses") or {}
    if not isinstance(addresses, dict):
        return []

    def place(item):
        key, value = item
        type_code = str(value.get("typeCode") or str(key).split(",", 1)[0]).upper()
        known = (
            ADDRESS_TYPE_ORDER.index(type_code)
            if type_code in ADDRESS_TYPE_ORDER
            else len(ADDRESS_TYPE_ORDER)
        )
        return (known, type_code, _rank(key, value))

    ordered, seen = [], set()
    links = ((key, value) for key, value in addresses.items() if isinstance(value, dict))
    for key, value in sorted(links, key=place):
        entry = flatten_address_entry(value)
        entry["addressType"] = entry["addressType"] or str(key).split(",", 1)[0]
        if not entry["addressEid"] or entry["addressEid"] in seen:
            continue
        seen.add(entry["addressEid"])
        ordered.append(entry)
    return ordered


def _postal_box(label):
    """The box of a ``postalBoxLabel``, without the postcode and town OneKey appends.

    NL sends ``Postbus 10400,8000 GK,ZWOLLE``: the box, then the box's own
    postcode and town, which also arrive as the workplace's mailing address
    (M). The whole label often passes the 20 characters of Dataverse's
    ``postofficebox`` and was cut off inside the postcode.
    """
    if not label:
        return None
    return str(label).split(",", 1)[0].strip() or None


def flatten_address_entry(entry):
    """Flatten one ``workplaceAddresses`` entry into the address field set."""
    empty = {field: None for field in _ADDRESS_FIELDS}
    entry = entry or {}
    address = entry.get("address") or {}
    town = address.get("postalTownReference") or {}

    street = (
        address.get("addressLongLabel")
        or address.get("addressShortLabel")
        or address.get("extensionLabel")
    )

    return {
        **empty,
        "addressEid": address.get("addressEid"),
        "buildingLabel": entry.get("buildingLabel") or address.get("buildingLabel"),
        "postalBox": _postal_box(entry.get("postalBoxLabel") or address.get("postalBoxLabel")),
        "street": street,
        "postalCode": address.get("longPostalCode") or address.get("postalCode"),
        "city": town.get("villageLabel") or town.get("dispatchLabel"),
        "county": _subdivision_label(town, "COUNTY", "SUB.3"),
        "district": _subdivision_label(town, "DISTRICT", "SUB.5"),
        "country": town.get("country"),
        "addressType": entry.get("typeCode"),
    }


def compose_hcp_result(individual_record=None, activity_record=None, workplace_record=None):
    """Build a search-shaped ACTIVITY result from population entity rows.

    ``/pop/refreshMyOnekey`` returns WORKPLACE, INDIVIDUAL, and ACTIVITY as
    separate rows. ACTIVITY rows carry only the ``activity`` object (with
    ``individualEid`` / ``workplaceEid`` links); person and workplace detail
    live on the other entity types. Search (``/ok/search``) embeds all three.
    This helper reassembles the nested shape ``flatten_hcp`` expects.
    """
    activity_record = activity_record or {}
    individual_record = individual_record or {}
    workplace_record = workplace_record or {}
    activity = activity_record.get("activity") or {}
    individual = individual_record.get("individual") or {}
    workplace = workplace_record.get("workplace") or {}

    return {
        "onekeyEid": activity_record.get("onekeyEid") or activity.get("activityEid"),
        "entityType": "ACTIVITY",
        "country": (
            individual_record.get("country")
            or activity_record.get("country")
            or workplace_record.get("country")
        ),
        "codBase": (
            individual_record.get("codBase")
            or activity_record.get("codBase")
            or workplace_record.get("codBase")
        ),
        "isInContract": activity_record.get("isInContract"),
        "isPrivacyLaw": (
            individual_record.get("isPrivacyLaw")
            if individual_record.get("isPrivacyLaw") is not None
            else activity_record.get("isPrivacyLaw")
        ),
        "activity": activity,
        "individual": individual,
        "workplace": workplace,
    }


def flatten_hcp(result, *, authoritative: bool = False):
    """Flatten one ACTIVITY result into a healthcare-professional row.

    An activity ties an individual to a workplace, so the row carries the
    person, their role there, and that workplace's address. The same individual
    appears once per workplace they practise at, each with its own
    ``activityEid``.

    Population ACTIVITY rows may omit nested ``individual`` / ``workplace``;
    EIDs then fall back to fields on ``activity``. Only pass ``authoritative=True``
    for population records and verified full detail, never search summaries.
    """
    individual = result.get("individual") or {}
    activity = result.get("activity") or {}
    workplace = result.get("workplace") or {}
    status = individual.get("statusCode") or activity.get("statusCode")

    return {
        "onekeyEid": result.get("onekeyEid"),
        "activityEid": activity.get("activityEid"),
        "individualEid": individual.get("individualEid") or activity.get("individualEid"),
        "workplaceEid": workplace.get("workplaceEid") or activity.get("workplaceEid"),
        "firstName": individual.get("firstName"),
        "lastName": individual.get("lastName"),
        "gender": individual.get("genderLabel"),
        "genderCode": individual.get("genderCode"),
        "title": individual.get("titleCode"),
        "typeCode": individual.get("typeCode"),
        "typeLabel": individual.get("typeCorporateLabel") or individual.get("typeLabel"),
        **specialty_slots(individual),
        **_external_fields(individual, individual.get("individualEid"), authoritative),
        "statusCode": status,
        # entity_mapping.csv uses stateCode; OneKey sends statusCode
        "stateCode": individual.get("stateCode") or status,
        "preferredLanguageEID": individual.get("preferredLanguageEID"),
        "isValid": status == "3",
        "usualName": workplace.get("usualName"),
        "workplaceName": workplace.get("officialName") or workplace.get("usualName"),
        # The contact's hospital: the parent of its workplace. A row without its
        # workplace (a delta whose workplace did not change) cannot tell it.
        "hospitalWorkplaceEid": workplace.get("managerWorkplaceEid"),
        "workplaceLoaded": bool(workplace.get("workplaceEid")),
        "country": result.get("country"),
        "codBase": result.get("codBase"),
        "isInContract": result.get("isInContract"),
        "isPrivacyLaw": result.get("isPrivacyLaw"),
        **{f"address_{k}": v for k, v in primary_address(workplace).items()},
    }


def flatten_hco(result, *, authoritative: bool = False):
    """Flatten a workplace. Set authoritative only for population or verified full detail."""
    workplace = result.get("workplace") or result
    status = workplace.get("statusCode")

    return {
        "onekeyEid": result.get("onekeyEid") or workplace.get("workplaceEid"),
        "workplaceEid": workplace.get("workplaceEid"),
        "officialName": workplace.get("officialName"),
        "usualName": workplace.get("usualName"),
        "typeCode": workplace.get("typeCode"),
        "typeLabel": workplace.get("typeCorporateLabel") or workplace.get("typeLabel"),
        "activityLocationCode": workplace.get("activityLocationCode"),
        "legalCategoryCode": first_ada_code(workplace, "CAJ"),
        "structureTypeCode": workplace.get("structureTypeCode"),
        **specialty_slots(workplace),
        **_external_fields(workplace, workplace.get("workplaceEid"), authoritative),
        "statusCode": status,
        # entity_mapping.csv uses stateCode; OneKey workplace uses statusCode
        "stateCode": workplace.get("stateCode") or status,
        "isValid": status == "3",
        "parentWorkplaceEid": workplace.get("managerWorkplaceEid"),
        "parentWorkplaceName": workplace.get("managerWorkplaceOfficialName"),
        "country": result.get("country"),
        "codBase": result.get("codBase"),
        "isPrivacyLaw": (
            workplace.get("isPrivacyLaw")
            if workplace.get("isPrivacyLaw") is not None
            else result.get("isPrivacyLaw")
        ),
        **_telephone_slots(workplace),
        **_denied_accesses(workplace),
        **{f"address_{k}": v for k, v in primary_address(workplace).items()},
        # Every address, in Dataverse address-number order (address phase).
        "addresses": workplace_addresses(workplace),
    }
