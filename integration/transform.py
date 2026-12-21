"""Dynamic data transformation using CSV mapping configuration.

Applies transform rules from entity_mapping.csv to convert
OneKey records into Dataverse payloads.
"""

from __future__ import annotations

import logging
import re
from typing import TYPE_CHECKING, Any

from .hco_name import nameless_account_name
from .lookup_sync import CatalogUnavailable, odata_lookup_bind, render_external_id
from .picklist_gaps import PicklistGapCollector
from .validation import valid_identifier

if TYPE_CHECKING:
    from .dynamic_mapping import FieldMapping, MappingConfig

logger = logging.getLogger(__name__)

# Logical column → Web API navigation property. Mapping keeps the logical
# name. Dataverse rejects ``{logical}@odata.bind`` when the navigation name
# differs, which it does for every custom catalog lookup. These names are
# ReferencingEntityNavigationPropertyName on account, contact, and
# ts_affiliationrole. Polymorphic lookups already bind the navigation name
# directly (parentcustomerid_account, parentid_account, ts_FromID_*, ts_ToID).
CATALOG_NAVIGATION = {
    "ts_type_ref": "ts_Type_ref",
    "ts_specialty1_ref": "ts_Specialty1_ref",
    "ts_specialty2_ref": "ts_Specialty2_ref",
    "ts_specialty3_ref": "ts_Specialty3_ref",
    "ts_specialty4_ref": "ts_Specialty4_ref",
    "ts_specialty5_ref": "ts_Specialty5_ref",
    "ts_category_ref": "ts_Category_ref",
    "ts_legalcategory_ref": "ts_LegalCategory_ref",
    "ts_title_ref": "ts_Title_ref",
    "ts_role": "ts_Role",
}


def catalog_bind_name(logical_name: str) -> str:
    """Return the ``@odata.bind`` property for a catalog lookup column."""
    return CATALOG_NAVIGATION.get(logical_name, logical_name)


# Numbered slots flattened from a OneKey list (onekey.parse: specialty_slots,
# _telephone_slots). The flattener sets every slot of a record it read, an
# empty one to None, so an empty slot means OneKey no longer has that value.
_SLOT_FIELD = re.compile(r"^(specialtyCode|telephone)\d+$")

# National IDs flattened from OneKey externalKeys (onekey.parse.external_key_values).
_EXTERNAL_KEY_FIELD = re.compile(r"^externalKey[A-Z0-9]+$")


# Mapped account fields that are not on the flattened workplace: the sync
# derives them outside this transform (HCO-027 level in a full sync's account
# phase, HCO-028 primary contact after the activity phase).
_DERIVED_ACCOUNT_FIELDS = frozenset({"hierarchyLevel", "primaryContact"})


def affiliation_role_name(activity_eid: str, code: str) -> str:
    """``ts_name`` of a ``ts_affiliationrole`` row: ``{activityEid} - {code}``."""
    return f"{activity_eid} - {code}"[:100]


# Contact lookups to account that the sync resolves to account ids itself:
# logical column -> navigation property. Each is written only while
# entity_mapping.csv maps the column.
CONTACT_ACCOUNT_LOOKUPS = {
    "parentcustomerid": "parentcustomerid_account",
    "ts_department": "ts_Department",
    "ts_hospital": "ts_Hospital",
    "ts_hospitalgroup": "ts_HospitalGroup",
}


class TransformEngine:
    """Transforms OneKey records to Dataverse payloads using mapping config."""
    
    def __init__(self, config: "MappingConfig"):
        self.config = config
        self.picklist_gaps = PicklistGapCollector()
        self.catalog_resolver = None
        self.country_resolver = None
        self._current_entity: str = ""
        self._current_eid: str = ""
        self._ordinary: dict[str, list[FieldMapping]] = {}
        self._identifiers: dict[str, list[tuple[FieldMapping, str | None]]] = {}
        self._contact_lookups: list[FieldMapping] = []
        for entity in ("account", "contact"):
            self._ordinary[entity] = []
            self._identifiers[entity] = []
            for mapping in config.get_field_mappings(entity):
                if entity == "contact" and mapping.target_field in CONTACT_ACCOUNT_LOOKUPS:
                    self._contact_lookups.append(mapping)
                elif _EXTERNAL_KEY_FIELD.fullmatch(mapping.source_field):
                    rule = config.identifier_format(entity, mapping.target_field)
                    self._identifiers[entity].append((mapping, rule))
                else:
                    self._ordinary[entity].append(mapping)
    
    def begin_record(self, target_entity: str, source_eid: str | None = None) -> None:
        """Set context used when recording picklist gaps for the next transform."""
        self._current_entity = target_entity or ""
        self._current_eid = source_eid or ""

    def transform_hco(
        self,
        source: dict,
        parent_account_id: str = None,
        **_deprecated,
    ) -> dict:
        """Transform OneKey HCO (flattened) to Dataverse Account payload.

        Address fields go to ``customeraddress`` (never ``address1_*``).
        Parent hierarchy is normally applied in a separate phase; pass
        ``parent_account_id`` only when binding inline.
        """
        if "include_address" in _deprecated:
            logger.debug("include_address is ignored; use customeraddress phase")
        self.begin_record("account", source.get("workplaceEid"))
        payload = {}
        description_parts = []

        # Explicit clears must survive the filter that drops missing values below.
        codebase = str(source.get("codBase") or "").strip().upper()
        explicit = self._identifier_payload("account", source, codebase)
        for fm in self._ordinary["account"]:
            if not fm.applies_to(codebase) or fm.target_field.startswith("address1_"):
                continue
            if fm.target_field == "parentaccountid" or fm.source_field in _DERIVED_ACCOUNT_FIELDS:
                continue

            cleared = self._cleared_slot(fm, source)
            if cleared is not None:
                explicit.update(cleared)
                continue

            bound = self._bound_lookup(fm, source)
            if bound is not None:
                payload.update(bound)
                continue

            value = self._extract_value(source, fm.source_field)
            transformed = self._apply_transform(value, fm, source)

            if transformed is None:
                continue
            transformed = self._normalize_option_value(transformed, fm)

            if fm.target_field == "description" and fm.transform_rule.startswith("template:"):
                if transformed:
                    description_parts.append(transformed)
                continue

            if fm.max_length and isinstance(transformed, str):
                transformed = transformed[:fm.max_length]

            payload[fm.target_field] = transformed

        if description_parts:
            existing = payload.get("description", "")
            all_parts = ([existing] if existing else []) + description_parts
            payload["description"] = "\n".join(p for p in all_parts if p)

        if parent_account_id:
            payload["parentaccountid@odata.bind"] = f"/accounts({parent_account_id})"

        official = str(source.get("officialName") or "").strip()
        usual = str(source.get("usualName") or "").strip()
        if not official and not usual:
            # HCO-002's default keeps validation from rejecting a blank name.
            # The displayed name is the workplace type, postal city and code,
            # and one HCP. noname remains only when all three parts are blank.
            payload["name"] = nameless_account_name(source, limit=160)

        return {**{k: v for k, v in payload.items() if v is not None}, **explicit}

    def transform_hcp(
        self,
        source: dict,
        account_id: str = None,
        hospital_id: str = None,
        hospital_known: bool = False,
        group_id: str = None,
        **_deprecated,
    ) -> dict:
        """Transform OneKey HCP (flattened) to Dataverse Contact payload.

        Address fields go to ``customeraddress`` (never ``address1_*``).
        ``account_id`` is the account of the HCP's main workplace: its
        department (and its parentcustomerid, while that is mapped).
        ``hospital_id`` is the account of that workplace's parent, and
        ``group_id`` the account of the hospital's group. With
        ``hospital_known`` a missing hospital or group is cleared (it has no
        account in Dataverse); without ``hospital_known`` both are left as
        they are.
        """
        if "include_address" in _deprecated:
            logger.debug("include_address is ignored; use customeraddress phase")
        self.begin_record("contact", source.get("individualEid"))
        payload = {}
        description_parts = []
        jobtitle_parts = []

        # Explicit clears must survive the filter that drops missing values below.
        codebase = str(source.get("codBase") or "").strip().upper()
        explicit = self._identifier_payload("contact", source, codebase)
        for fm in self._ordinary["contact"]:
            if not fm.applies_to(codebase) or fm.target_field.startswith("address1_"):
                continue

            cleared = self._cleared_slot(fm, source)
            if cleared is not None:
                explicit.update(cleared)
                continue

            bound = self._bound_lookup(fm, source)
            if bound is not None:
                payload.update(bound)
                continue

            value = self._extract_value(source, fm.source_field)
            transformed = self._apply_transform(value, fm, source)

            if transformed is None:
                continue
            transformed = self._normalize_option_value(transformed, fm)

            if fm.target_field == "description" and fm.transform_rule.startswith("template:"):
                if transformed:
                    description_parts.append(transformed)
                continue

            if fm.target_field == "jobtitle":
                if fm.transform_rule.startswith("append:"):
                    if transformed:
                        jobtitle_parts.append(("append", transformed))
                else:
                    jobtitle_parts.insert(0, ("base", transformed))
                continue

            if fm.max_length and isinstance(transformed, str):
                transformed = transformed[:fm.max_length]

            payload[fm.target_field] = transformed

        if jobtitle_parts:
            base = next((v for t, v in jobtitle_parts if t == "base"), None)
            appendages = [v for t, v in jobtitle_parts if t == "append"]
            if base:
                jobtitle = base
                for a in appendages:
                    jobtitle = f"{jobtitle} - {a}"
                payload["jobtitle"] = jobtitle[:100]

        if description_parts:
            existing = payload.get("description", "")
            all_parts = ([existing] if existing else []) + description_parts
            payload["description"] = "\n".join(p for p in all_parts if p)


        if not payload.get("lastname"):
            fallback = source.get("individualEid") or "Unknown"
            payload["lastname"] = fallback[:50]
            logger.warning(
                "Contact %s missing lastname, using fallback: %s",
                source.get("individualEid"), fallback
            )

        payload = {**{k: v for k, v in payload.items() if v is not None}, **explicit}
        payload.update(
            self.contact_account_binds(account_id, hospital_id, hospital_known, group_id, codebase=codebase)
        )
        return payload

    def contact_account_binds(
        self,
        account_id: str = None,
        hospital_id: str = None,
        hospital_known: bool = False,
        group_id: str = None,
        *,
        codebase: str = "",
    ) -> dict:
        """Bind the contact's account lookups that entity_mapping.csv maps.

        ``account_id`` is the HCP's main workplace: the department (and
        parentcustomerid). With ``hospital_known`` a missing hospital or group
        is bound to None, which clears it (dataverse.client turns it into the
        navigation property set to null on update); without, both are left
        out.
        """
        mapped = {fm.target_field for fm in self._contact_lookups if fm.applies_to(codebase)}
        binds: dict[str, Any] = {}
        if account_id:
            for column in ("parentcustomerid", "ts_department"):
                if column in mapped:
                    binds[f"{CONTACT_ACCOUNT_LOOKUPS[column]}@odata.bind"] = f"/accounts({account_id})"
        for column, value in (("ts_hospital", hospital_id), ("ts_hospitalgroup", group_id)):
            if column in mapped and (value or hospital_known):
                binds[f"{CONTACT_ACCOUNT_LOOKUPS[column]}@odata.bind"] = (
                    f"/accounts({value})" if value else None
                )
        return binds

    def transform_w2w_affiliation(
        self,
        source: dict,
        from_account_id: str = None,
        to_account_id: str = None,
    ) -> dict:
        """Transform a normalized HCO–HCO relation row to ``ts_affiliation``.

        Expects output of :func:`integration.w2w_relations.collect_w2w_relations`
        with ``fromWorkplaceEid``, ``toWorkplaceEid``, and ``linkCode``.
        ``ts_fromid`` binds to ``from_account_id`` (the workplace that owns the
        OneKey ``relations[]`` entry) and ``ts_toid`` to ``to_account_id``.
        """
        external_id = source.get("ts_externalid")
        self.begin_record("ts_affiliation", external_id)

        payload: dict[str, Any] = {}
        key_parts: list[tuple[str, str]] = []

        codebase = str(source.get("codBase") or "").strip().upper()
        mappings = [
            fm
            for fm in self.config.get_field_mappings("ts_affiliation")
            if fm.applies_to(codebase) and fm.mapping_id.startswith("W2W-")
        ]

        for fm in mappings:
            if not fm.target_field:
                continue
            country = self._country_payload(fm, source)
            if country:
                payload.update(country)
            if fm.is_lookup:
                continue

            value = self._extract_value(source, fm.source_field)
            transformed = self._apply_transform(value, fm, source)
            if transformed is None:
                continue
            transformed = self._normalize_option_value(transformed, fm)

            if fm.target_field_type == "boolean":
                transformed = self._normalize_boolean(transformed)

            if fm.is_key:
                if fm.transform_rule.startswith("append:"):
                    if transformed:
                        key_parts.append(("append", str(transformed)))
                else:
                    key_parts.append(("base", str(transformed)))
                continue

            # W2W-002 writes the child EID and W2W-002b appends the parent's.
            if fm.target_field == "ts_compoundkey":
                self._set_compound_key(payload, fm, transformed)
                continue

            if fm.max_length and isinstance(transformed, str):
                transformed = transformed[: fm.max_length]

            payload[fm.target_field] = transformed

        if key_parts:
            base = next((v for kind, v in key_parts if kind == "base"), None)
            appendages = [v for kind, v in key_parts if kind == "append"]
            if base and appendages:
                key = base
                for part in appendages:
                    key = f"{key} - {part}"
                payload[self.config.require_key_field("ts_affiliation")] = key
            elif source.get("ts_externalid"):
                payload[self.config.require_key_field("ts_affiliation")] = source[
                    "ts_externalid"
                ]

        if from_account_id:
            payload["ts_FromID_account@odata.bind"] = f"/accounts({from_account_id})"
        if to_account_id:
            payload["ts_ToID@odata.bind"] = f"/accounts({to_account_id})"

        if not payload.get("ts_name"):
            payload["ts_name"] = (
                source.get("ts_externalid")
                or f"{source.get('fromWorkplaceEid')} → {source.get('toWorkplaceEid')}"
            )

        return {k: v for k, v in payload.items() if v is not None}

    def transform_activity_affiliation(
        self,
        source: dict,
        contact_id: str = None,
        account_id: str = None,
    ) -> dict:
        """Transform one HCP–HCO Activity row to ``ts_affiliation`` (AFF-*).

        ``source`` should be output of
        :func:`integration.activity_affiliation.flatten_activity_for_affiliation`
        (or equivalent flat keys).
        """
        external_id = source.get("activityEid")
        self.begin_record("ts_affiliation", external_id)

        payload: dict[str, Any] = {}
        key_parts: list[tuple[str, str]] = []
        role_option_values: list[str] = []

        codebase = str(source.get("codBase") or "").strip().upper()
        mappings = [
            fm
            for fm in self.config.get_field_mappings("ts_affiliation")
            if fm.applies_to(codebase) and fm.mapping_id.startswith("AFF-")
        ]

        for fm in mappings:
            if not fm.target_field:
                continue
            country = self._country_payload(fm, source)
            if country:
                payload.update(country)
            if fm.is_lookup:
                continue

            value = self._extract_value(source, fm.source_field)
            transformed = self._apply_transform(value, fm, source)
            if transformed is None:
                continue
            transformed = self._normalize_option_value(transformed, fm)

            if fm.target_field_type == "boolean":
                transformed = self._normalize_boolean(transformed)

            if fm.is_key:
                if (fm.transform_rule or "").startswith("append:"):
                    if transformed:
                        key_parts.append(("append", str(transformed)))
                else:
                    key_parts.append(("base", str(transformed)))
                continue

            # Multi-select roles: accumulate option values, join at end
            if fm.target_field == "ts_role":
                role_option_values.append(str(transformed))
                continue

            if fm.target_field == "ts_compoundkey":
                self._set_compound_key(payload, fm, transformed)
                continue

            if fm.max_length and isinstance(transformed, str):
                transformed = transformed[: fm.max_length]

            payload[fm.target_field] = transformed

        if key_parts:
            base = next((v for kind, v in key_parts if kind == "base"), None)
            appendages = [v for kind, v in key_parts if kind == "append"]
            if base and appendages:
                key = base
                for part in appendages:
                    key = f"{key} - {part}"
                payload[self.config.require_key_field("ts_affiliation")] = key
            elif base:
                payload[self.config.require_key_field("ts_affiliation")] = base
            elif external_id:
                payload[self.config.require_key_field("ts_affiliation")] = external_id
        elif external_id:
            payload[self.config.require_key_field("ts_affiliation")] = external_id

        if role_option_values:
            # Deduplicate while preserving order
            seen: set[str] = set()
            ordered: list[str] = []
            for opt in role_option_values:
                if opt not in seen:
                    seen.add(opt)
                    ordered.append(opt)
            payload["ts_role"] = ",".join(ordered)

        if contact_id:
            payload["ts_FromID_contact@odata.bind"] = f"/contacts({contact_id})"
        if account_id:
            payload["ts_ToID@odata.bind"] = f"/accounts({account_id})"

        if not payload.get("ts_name"):
            payload["ts_name"] = source.get("ts_name") or external_id

        return {k: v for k, v in payload.items() if v is not None}

    def affiliation_role_codes(self, source: dict) -> list[str]:
        """The TIH role codes ``AFF-007``..``AFF-016`` read from an activity, each once."""
        codes: list[str] = []
        codebase = str(source.get("codBase") or "").strip().upper()
        for fm in self.config.get_field_mappings("ts_affiliationrole"):
            if not fm.mapping_id.startswith("AFF-") or fm.target_field != "ts_role":
                continue
            if not fm.applies_to(codebase) or fm.source_field not in source:
                continue
            code = str(self._extract_value(source, fm.source_field) or "").strip()
            if code and code not in codes:
                codes.append(code)
        return codes

    def affiliation_role_rows(
        self,
        source: dict,
        affiliation_id: str,
        affiliation_set: str = "ts_affiliations",
    ) -> list[dict]:
        """One ``ts_affiliationrole`` payload per TIH code on an activity.

        ``AFF-007``..``AFF-016`` each map a code to ``ts_role``, which looks
        up ``ts_role_ref``. ``ts_name`` is ``{activityEid} - {code}`` so a
        rerun updates the same child row. The parent affiliation is the row
        just written. Without an activityEid there is no row: ``ts_name``
        would be the bare code, and every such activity would write the same
        child row.
        """
        activity_eid = str(source.get("activityEid") or "").strip()
        if not affiliation_id or not activity_eid:
            return []
        rows: list[dict] = []
        seen: set[str] = set()
        codebase = str(source.get("codBase") or "").strip().upper()
        for fm in self.config.get_field_mappings("ts_affiliationrole"):
            if not fm.mapping_id.startswith("AFF-") or fm.target_field != "ts_role":
                continue
            if not fm.applies_to(codebase) or fm.source_field not in source:
                continue
            catalog = self._catalog_payload(fm, source)
            if not catalog:
                continue
            code = str(self._extract_value(source, fm.source_field) or "").strip()
            if not code or code in seen:
                continue
            seen.add(code)
            rows.append(
                {
                    "ts_name": affiliation_role_name(activity_eid, code),
                    "ts_Affiliation@odata.bind": f"/{affiliation_set}({affiliation_id})",
                    # Active: a full sync deactivates a role the activity lost,
                    # and writing it again brings it back.
                    "statecode": 0,
                    **catalog,
                }
            )
        return rows

    def transform_address(
        self,
        source: dict,
        parent_account_id: str = None,
        slot: str = "P_1",
    ) -> dict | None:
        """Transform one HCO–address link to a Dataverse ``customeraddress`` payload.

        OneKey Address↔Workplace is N-N (a physical address can attach to many
        HCOs). Dataverse keeps Account→CustomerAddress as 1-n, so a shared
        OneKey address is **duplicated** once per HCO. Upsert identity is the
        composite key on the configured customeraddress key field::

            {key_field} = ``{workplaceEid} - {addressEid}``

        Args:
            source: Flattened address row (e.g. from :func:`onekey.parse.flatten_hco`)
                with ``workplaceEid`` and ``addressEid`` / ``address_addressEid``.
            parent_account_id: GUID of the parent ``account`` for ``parentid`` bind.
            slot: Which ``workplaceAddresses`` slot mappings to apply (default ``P_1``).

        Returns:
            Web API payload, or ``None`` when either OneKey id is missing.
        """
        self.begin_record("customeraddress", source.get("workplaceEid"))
        key_name = self.config.require_key_field("customeraddress")
        workplace_eid = self._address_workplace_eid(source)
        address_eid = self._address_eid(source)
        if not workplace_eid or not address_eid:
            logger.debug(
                "Skipping address transform: workplaceEid=%r addressEid=%r",
                workplace_eid,
                address_eid,
            )
            return None

        normalized = dict(source)
        normalized["workplaceEid"] = workplace_eid
        normalized["addressEid"] = address_eid
        normalized.setdefault("address_addressEid", address_eid)

        payload: dict[str, Any] = {}
        key_parts: list[tuple[str, str]] = []
        slot_token = f"workplaceAddresses.{slot}"

        codebase = str(source.get("codBase") or "").strip().upper()
        for fm in self.config.get_field_mappings("customeraddress"):
            if not fm.applies_to(codebase):
                continue
            path = fm.source_field_path or ""
            # Skip other address slots so P_2/P_3/P_4 do not overwrite P_1.
            if "workplaceAddresses." in path and slot_token not in path:
                continue

            if fm.target_field == "parentid":
                continue

            value = self._extract_value(normalized, fm.source_field)
            # Flattened HCO rows use address_* for the primary address eid.
            if value is None and fm.source_field == "addressEid":
                value = address_eid
            if value is None and fm.source_field == "workplaceEid":
                value = workplace_eid

            transformed = self._apply_transform(value, fm, normalized)
            if transformed is None:
                continue
            transformed = self._normalize_option_value(transformed, fm)

            if fm.target_field == key_name:
                kind = "append" if (fm.transform_rule or "").startswith("append:") else "base"
                # workplaceEid base rows are repeated per address slot without a
                # slot token in source_field_path — keep only the first base.
                if kind == "base" and any(k == "base" for k, _ in key_parts):
                    continue
                key_parts.append((kind, str(transformed)))
                continue

            # Non-slot target fields (name, line1, …) may also repeat across
            # ADR blocks that omitted the slot in the path; prefer first write.
            if fm.target_field in payload and "workplaceAddresses." not in path:
                continue

            if fm.max_length and isinstance(transformed, str):
                transformed = transformed[: fm.max_length]

            payload[fm.target_field] = transformed

        composed = self._compose_address_external_id_from_parts(key_parts, workplace_eid, address_eid)
        key_mapping = self.config.get_key_field("customeraddress")
        key_max = key_mapping.max_length if key_mapping and key_mapping.max_length else 100
        payload[key_name] = composed[:key_max]

        if parent_account_id:
            payload["parentid_account@odata.bind"] = f"/accounts({parent_account_id})"

        # name is required on customeraddress; prefer building, then street/city.
        if not (payload.get("name") or "").strip():
            fallback_name = (
                normalized.get("address_buildingLabel")
                or normalized.get("buildingLabel")
                or payload.get("line1")
                or payload.get("city")
                or composed
            )
            payload["name"] = str(fallback_name)[:250]

        return {k: v for k, v in payload.items() if v is not None}

    @staticmethod
    def _address_workplace_eid(source: dict) -> str | None:
        value = source.get("workplaceEid")
        if value is None or (isinstance(value, str) and not value.strip()):
            return None
        return str(value).strip()

    @staticmethod
    def _address_eid(source: dict) -> str | None:
        value = source.get("addressEid") or source.get("address_addressEid")
        if value is None or (isinstance(value, str) and not value.strip()):
            return None
        return str(value).strip()

    @staticmethod
    def _compose_address_external_id_from_parts(
        key_parts: list[tuple[str, str]],
        workplace_eid: str,
        address_eid: str,
    ) -> str:
        """Build ``{workplaceEid} - {addressEid}`` from mapping parts or fallbacks."""
        base = next((v for kind, v in key_parts if kind == "base"), None)
        appendages = [v for kind, v in key_parts if kind == "append"]
        if base and appendages:
            key = base
            for part in appendages:
                key = f"{key} - {part}"
            return key
        if base and not appendages:
            return f"{base} - {address_eid}"
        return f"{workplace_eid} - {address_eid}"

    def compose_address_external_id(self, source: dict) -> str | None:
        """Return the composite address upsert key, or None if ids are incomplete."""
        workplace_eid = self._address_workplace_eid(source)
        address_eid = self._address_eid(source)
        if not workplace_eid or not address_eid:
            return None
        return f"{workplace_eid} - {address_eid}"

    @staticmethod
    def _set_compound_key(payload: dict, fm: "FieldMapping", value: Any) -> None:
        """Set ts_compoundkey, or append `` - value`` for an ``append:`` mapping."""
        if (fm.transform_rule or "").startswith("append:"):
            existing = payload.get("ts_compoundkey")
            if existing and value:
                payload["ts_compoundkey"] = f"{existing} - {value}"
            elif value:
                payload["ts_compoundkey"] = str(value)
        else:
            payload["ts_compoundkey"] = str(value)

    @staticmethod
    def _normalize_option_value(value: Any, mapping: "FieldMapping") -> Any:
        """Dataverse choices and states use JSON integers, including CSV decodes."""
        if mapping.target_field_type in ("picklist", "state") and isinstance(value, str):
            if value.isdigit() or (value.startswith("-") and value[1:].isdigit()):
                return int(value)
        return value

    @staticmethod
    def _normalize_boolean(value: Any) -> bool:
        """Coerce config/map output to a Dataverse boolean."""
        if isinstance(value, bool):
            return value
        if isinstance(value, str):
            return value.strip().lower() in ("true", "1", "yes", "y")
        return bool(value)

    def _cleared_slot(self, mapping: "FieldMapping", source: dict) -> dict | None:
        """Clear a numbered slot OneKey left empty, or return None to transform it.

        A record that lost its first specialty moves the others up a slot;
        without clearing, the last slot would keep its old value (A, B, C
        becoming B, C, C). Only a slot the record carries is cleared.
        """
        field = mapping.source_field or ""
        if not _SLOT_FIELD.match(field) or field not in source or source[field] not in (None, ""):
            return None
        if mapping.is_lookup:
            return {f"{catalog_bind_name(mapping.target_field)}@odata.bind": None}
        return {mapping.target_field: None}

    def _identifier_payload(self, entity: str, source: dict, codebase: str) -> dict[str, str | None]:
        """Only a complete, readable entity can prove that an identifier was removed."""
        updates: dict[str, str | None] = {}
        if source.get("externalKeysPartial"):
            return updates
        for mapping, rule in self._identifiers[entity]:
            if not mapping.applies_to(codebase):
                continue
            field = mapping.source_field
            if field not in source:
                if source.get("externalKeysLoaded") is True:
                    updates[mapping.target_field] = None
                continue
            raw = source[field]
            value = raw.strip() if isinstance(raw, str) else ""
            if valid_identifier(value, rule, mapping.max_length):
                updates[mapping.target_field] = value
            else:
                logger.warning("Invalid %s for %s, keeping stored identifier", mapping.target_field, self._current_eid)
        return updates

    def _bound_lookup(self, mapping: "FieldMapping", source: dict) -> dict | None:
        """Bind a country or code-list lookup, or return None to keep the normal transform."""
        country = self._country_payload(mapping, source)
        if country is not None:
            return country
        return self._catalog_payload(mapping, source)

    def _country_payload(self, mapping: "FieldMapping", source: dict) -> dict | None:
        """Bind ``ts_country`` by row id, or by its alternate key.

        ``lookup_key_field`` is ``ts_onekeycode`` (OneKey ``codBase``, such as
        ``WDE``). With ``country_resolver`` set, the bind uses the country
        row's id so skip unchanged can compare it. Returns ``None`` when this
        mapping is not the country lookup, and ``{}`` when the code is blank.
        """
        if not mapping.is_lookup or (mapping.lookup_entity or "").lower() != "ts_country":
            return None
        value = self._extract_value(source, mapping.source_field)
        if value is None or not str(value).strip():
            return {}
        key_field = (mapping.lookup_key_field or "ts_onekeycode").strip()
        code = str(value).strip()
        if self.country_resolver is not None:
            bind = self.country_resolver(key_field, code)
        else:
            # ts_onekeycode is an alternate key, so the bind is the code itself.
            bind = odata_lookup_bind("ts_countries", key_field, code)
        return {"ts_Country@odata.bind": bind}

    def _catalog_payload(self, mapping: "FieldMapping", source: dict) -> dict | None:
        """Bind a code-list lookup using the configured external-id template.

        Returns ``None`` when the field is not a catalog lookup (caller keeps
        the normal transform). Returns ``{}`` when the code is blank or the
        key cannot be built. Otherwise returns the ``@odata.bind`` property.
        """
        if not mapping.is_lookup or not mapping.lookup_entity:
            return None
        table = self.config.get_lookup_table(mapping.lookup_entity)
        if table is None:
            return None

        value = self._extract_value(source, mapping.source_field)
        if value is None or (isinstance(value, str) and not value.strip()):
            return {}

        code = str(value).strip()
        cod_base = source.get("codBase") or source.get("codbase")
        if cod_base is None or not str(cod_base).strip():
            self.picklist_gaps.record(
                table.list_code,
                code,
                target_field=mapping.target_field,
                target_entity=self._current_entity or mapping.target_entity,
                source_eid=self._current_eid,
                transform_rule=mapping.transform_rule or "lookup_by_key",
            )
            return {}

        external = render_external_id(
            table.external_id_template,
            cod_base=str(cod_base).strip(),
            list_code=table.list_code,
            code=code,
        )
        if not external:
            self.picklist_gaps.record(
                table.list_code,
                code,
                target_field=mapping.target_field,
                target_entity=self._current_entity or mapping.target_entity,
                source_eid=self._current_eid,
                transform_rule=table.external_id_template,
            )
            return {}

        if self.catalog_resolver is not None:
            try:
                bind = self.catalog_resolver(
                    table,
                    external,
                    code,
                    str(cod_base).strip(),
                    source,
                )
            except Exception as exc:  # noqa: BLE001 — one code must not stop the codebase
                # Leave the lookup out and report the gap; the record is still
                # written and keeps whatever value it had. CatalogUnavailable
                # repeats a failure the resolver already logged.
                if not isinstance(exc, CatalogUnavailable):
                    logger.warning(
                        "Catalog row %s could not be created, lookup %s left out: %s",
                        external,
                        mapping.target_field,
                        exc,
                    )
                self.picklist_gaps.record(
                    table.list_code,
                    code,
                    target_field=mapping.target_field,
                    target_entity=self._current_entity or mapping.target_entity,
                    source_eid=self._current_eid,
                    transform_rule=table.external_id_template,
                )
                return {}
        else:
            bind = odata_lookup_bind(table.entity_set, table.key_field, external)
        return {f"{catalog_bind_name(mapping.target_field)}@odata.bind": bind}

    def _extract_value(self, source: dict, field_name: str) -> Any:
        """Extract value from source record.
        
        Handles simple field names and nested paths.
        """
        if not field_name:
            return None
        
        # Handle nested paths like "individual.firstName"
        # For now, flatten_hcp/flatten_hco already flattens these
        # So we just do direct lookup
        
        # Remove entity prefix if present (for clarity in CSV)
        clean_name = field_name
        for prefix in ["individual.", "workplace.", "activity.", "address."]:
            if clean_name.startswith(prefix):
                clean_name = clean_name[len(prefix):]
                break
        
        if clean_name in source:
            return source.get(clean_name)
        if field_name in source:
            return source.get(field_name)
        # Mapped CSV field missing from flattened source — config/code drift
        if not hasattr(self, "_missing_source_fields"):
            self._missing_source_fields = set()
        key = (self._current_entity, clean_name)
        if key not in self._missing_source_fields:
            self._missing_source_fields.add(key)
            logger.warning(
                "Mapped source field %r not present on flattened %s row — "
                "add it to flatten_hco/flatten_hcp (or fix entity_mapping.csv)",
                clean_name,
                self._current_entity or "record",
            )
        return None
    
    def _apply_transform(
        self,
        value: Any,
        mapping: "FieldMapping",
        source: dict,
    ) -> Any:
        """Apply transform rule to a value.
        
        Transform rules:
        - direct: Pass through as-is
        - coalesce:field: Use value, or fallback to another field
        - fallback_for:field: Only used if primary field is empty (skip otherwise)
        - map:A=1|B=2: Map source value to target value
        - template:{value}: Format string with {value} placeholder
        - decode:TYPE: Decode using value_mapping.csv
        - append: - {value}: Append to another field's value
        - or:field: Boolean OR with another field
        """
        rule = mapping.transform_rule or "direct"
        
        if rule == "direct":
            # A mapped default (AFF-005 isMainActivity FALSE) when OneKey leaves
            # the value out, as map: and coalesce: rules do.
            return value if value is not None else mapping.default_value
        
        if rule.startswith("coalesce:"):
            if value is not None and (not isinstance(value, str) or value.strip()):
                return value
            fallback_field = rule.split(":", 1)[1]
            fallback = self._extract_value(source, fallback_field)
            if fallback is not None and (not isinstance(fallback, str) or fallback.strip()):
                return fallback
            return mapping.default_value
        
        if rule.startswith("fallback_for:"):
            # This field is a fallback - only return if checking for the primary
            # The primary field's coalesce rule will pick this up
            return None
        
        if rule.startswith("map:"):
            if value is None:
                return mapping.default_value
            map_str = rule.split(":", 1)[1]
            value_map = {}
            for pair in map_str.split("|"):
                if "=" in pair:
                    k, v = pair.split("=", 1)
                    value_map[k] = v
            mapped = value_map.get(str(value))
            if mapped is not None:
                return mapped
            if mapping.default_value is not None:
                return mapping.default_value
            self.picklist_gaps.record(
                f"map:{mapping.target_field}",
                str(value),
                target_field=mapping.target_field,
                target_entity=self._current_entity or mapping.target_entity,
                source_eid=self._current_eid,
                transform_rule=rule,
            )
            return None
        
        if rule.startswith("template:"):
            if value is None:
                return None
            template = rule.split(":", 1)[1]
            return template.replace("{value}", str(value))
        
        if rule.startswith("decode:"):
            if value is None:
                return mapping.default_value
            decode_type = rule.split(":", 1)[1].lower().replace(" ", "")
            decoded = self.config.get_value(decode_type, str(value))
            if decoded is not None:
                return decoded
            if mapping.default_value is not None:
                return mapping.default_value
            # Quarantine: omit field; do not invent option integers at runtime.
            self.picklist_gaps.record(
                decode_type,
                str(value),
                target_field=mapping.target_field,
                target_entity=self._current_entity or mapping.target_entity,
                source_eid=self._current_eid,
                transform_rule=rule,
            )
            return None
        
        if rule.startswith("append:"):
            # Value will be appended to another field
            if value is None:
                return None
            return str(value)
        
        if rule.startswith("or:"):
            other_field = rule.split(":", 1)[1]
            other_value = self._extract_value(source, other_field)
            return bool(value) or bool(other_value)

        if rule.startswith("constant:"):
            return rule.split(":", 1)[1]

        # Lookups are resolved by DynamicSyncEngine before transform; skip here.
        if rule in ("lookup_by_key", "lookup"):
            return None
        
        # Unknown rule - pass through
        logger.warning("Unknown transform rule: %s", rule)
        return value
    
    def get_key_value(self, source: dict, target_entity: str) -> str | None:
        """Get the key field value for upsert matching.
        
        Args:
            source: Flattened source record
            target_entity: Target Dataverse entity ("account", "contact", or
                "customeraddress")
            
        Returns:
            Key value for matching, or None if not found
        """
        if target_entity.lower() == "customeraddress":
            composed = self.compose_address_external_id(source)
            if not composed:
                return None
            key_mapping = self.config.get_key_field(target_entity)
            max_length = key_mapping.max_length if key_mapping and key_mapping.max_length else 100
            return composed[:max_length]

        key_mapping = self.config.get_key_field(target_entity)
        if not key_mapping:
            logger.error("No key field defined for %s", target_entity)
            return None
        
        value = self._extract_value(source, key_mapping.source_field)
        if value and key_mapping.max_length:
            value = str(value)[:key_mapping.max_length]
        
        return value


def create_transform_engine(config: "MappingConfig") -> TransformEngine:
    """Create a transform engine with the given configuration."""
    return TransformEngine(config)
