"""Dynamic field mapping loaded from CSV configuration files.

This module replaces hardcoded mapping with CSV-driven configuration,
enabling non-developers to modify mappings without code changes.

CSV Files:
    config/entity_mapping.csv      - Field-level mapping rules
    config/relationship_mapping.csv - Entity relationship definitions
    config/entity_definition.csv   - Entity metadata for validation
    config/value_mapping.csv       - Picklist/code value transformations
    config/picklist_targets.csv    - Dataverse choice option-set targets
    config/lookup_table_mapping.csv - Code lists stored as lookup tables
    config/field_constraints.csv   - Field validation constraints
"""

from __future__ import annotations

import csv
import logging
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

logger = logging.getLogger(__name__)

# Default config directory relative to this file
CONFIG_DIR = Path(__file__).resolve().parent.parent / "config"


@dataclass
class FieldMapping:
    """Single field mapping rule from source to target."""
    mapping_id: str
    source_platform: str
    source_entity: str
    source_field: str
    source_field_path: str
    target_platform: str
    target_entity: str
    target_field: str
    target_field_type: str
    max_length: int | None
    is_required: bool
    is_key: bool
    is_lookup: bool
    lookup_entity: str | None
    lookup_key_field: str | None
    transform_rule: str
    default_value: str | None
    notes: str
    applicable_codebases: frozenset[str] = frozenset()

    def applies_to(self, codebase: str) -> bool:
        return not self.applicable_codebases or codebase in self.applicable_codebases


@dataclass
class RelationshipMapping:
    """Entity relationship definition."""
    relationship_id: str
    relationship_name: str
    source_entity: str
    source_field: str
    target_entity: str
    target_field: str
    relationship_type: str
    lookup_key_field: str
    is_required: bool
    load_order: int
    notes: str
    description: str


@dataclass
class EntityDefinition:
    """Entity metadata for validation."""
    entity_id: str
    platform: str
    entity_name: str
    entity_set: str
    primary_key: str
    alternate_key: str  # "Yes" or "No"
    alternate_key_field: str | None
    is_required: bool
    load_order: int
    parent_entity: str | None
    description: str


@dataclass
class ValueMapping:
    """Value transformation rule for picklists and codes."""
    mapping_id: str
    mapping_type: str
    source_code: str
    source_value: str
    target_value: str
    target_label: str
    notes: str


@dataclass
class FieldConstraint:
    """Field constraint for validation."""
    constraint_id: str
    platform: str
    entity: str
    field: str
    constraint_type: str  # "max_length", "required", "identifier"
    constraint_value: str
    error_action: str  # "truncate", "error", "warn"
    notes: str


@dataclass
class PicklistTarget:
    """Where to upsert choice options for a value_mapping mapping_type."""
    mapping_type: str
    kind: str  # "global" | "local"
    option_set: str | None = None
    entity: str | None = None
    attribute: str | None = None
    notes: str = ""

    def as_target_dict(self) -> dict:
        if self.kind == "global":
            return {"kind": "global", "option_set": self.option_set}
        return {
            "kind": "local",
            "entity": self.entity,
            "attribute": self.attribute,
        }


@dataclass
class LookupTableMapping:
    """One OneKey code list stored in a Dataverse lookup table.

    ``external_id_template`` builds ``ts_externalid``. Placeholders are
    ``{codBase}``, ``{list}`` (this row's ``list_code``), and ``{code}``
    (the OneKey code's local externalId). ``WUK`` + ``TET`` + ``HOS`` with
    ``{codBase}.{list}.{code}`` is ``WUK.TET.HOS``.
    """

    lookup_id: str
    list_code: str
    lookup_entity: str
    entity_set: str
    key_field: str
    name_field: str
    external_id_template: str
    label_field: str = "longLabel"
    iso_language: str = "en"
    name_max_length: int = 100
    notes: str = ""


@dataclass
class MappingConfig:
    """Complete mapping configuration loaded from CSVs."""
    field_mappings: list[FieldMapping] = field(default_factory=list)
    relationship_mappings: list[RelationshipMapping] = field(default_factory=list)
    entity_definitions: list[EntityDefinition] = field(default_factory=list)
    value_mappings: list[ValueMapping] = field(default_factory=list)
    field_constraints: list[FieldConstraint] = field(default_factory=list)
    picklist_targets: list[PicklistTarget] = field(default_factory=list)
    lookup_tables: list[LookupTableMapping] = field(default_factory=list)

    # Indexes for fast lookup
    _field_by_target: dict[str, list[FieldMapping]] = field(default_factory=dict)
    _value_map: dict[str, dict[str, str]] = field(default_factory=dict)
    _entity_by_name: dict[str, EntityDefinition] = field(default_factory=dict)
    _constraints_by_field: dict[str, list[FieldConstraint]] = field(default_factory=dict)
    _picklist_by_type: dict[str, PicklistTarget] = field(default_factory=dict)
    _lookup_by_entity: dict[str, LookupTableMapping] = field(default_factory=dict)

    def build_indexes(self):
        """Build lookup indexes after loading."""
        self._field_by_target = {}
        for fm in self.field_mappings:
            key = fm.target_entity.lower()
            self._field_by_target.setdefault(key, []).append(fm)

        self._value_map = {}
        for vm in self.value_mappings:
            type_key = (vm.mapping_type or "").lower().replace(" ", "")
            self._value_map.setdefault(type_key, {})[vm.source_code] = vm.target_value

        self._entity_by_name = {
            f"{ed.platform}:{ed.entity_name}".lower(): ed
            for ed in self.entity_definitions
        }

        self._constraints_by_field = {}
        for fc in self.field_constraints:
            key = f"{fc.entity}.{fc.field}".lower()
            self._constraints_by_field.setdefault(key, []).append(fc)

        self._picklist_by_type = {
            (pt.mapping_type or "").lower().replace(" ", ""): pt
            for pt in self.picklist_targets
        }

        self._lookup_by_entity = {}
        for table in self.lookup_tables:
            key = (table.lookup_entity or "").lower()
            if not key:
                continue
            if key in self._lookup_by_entity:
                logger.warning(
                    "Duplicate lookup table for %s; keeping %s",
                    table.lookup_entity,
                    table.lookup_id,
                )
            self._lookup_by_entity[key] = table

        logger.info(
            "Mapping indexes built: %d field mappings, %d value maps, %d entities, "
            "%d constraints, %d picklist targets, %d lookup tables",
            len(self.field_mappings),
            len(self._value_map),
            len(self._entity_by_name),
            len(self.field_constraints),
            len(self._picklist_by_type),
            len(self._lookup_by_entity),
        )

    def get_field_mappings(self, target_entity: str) -> list[FieldMapping]:
        """Get all field mappings for a target entity."""
        return self._field_by_target.get(target_entity.lower(), [])

    def get_value(self, mapping_type: str, source_value: str, default: str = None) -> str | None:
        """Lookup a value transformation."""
        type_key = (mapping_type or "").lower().replace(" ", "")
        return self._value_map.get(type_key, {}).get(str(source_value), default)

    def get_entity(self, platform: str, entity_name: str) -> EntityDefinition | None:
        """Get entity definition by platform and name."""
        return self._entity_by_name.get(f"{platform}:{entity_name}".lower())

    def get_required_fields(self, target_entity: str) -> list[FieldMapping]:
        """Get required field mappings for a target entity."""
        return [fm for fm in self.get_field_mappings(target_entity) if fm.is_required]

    def get_key_field(self, target_entity: str) -> FieldMapping | None:
        """Get the key field mapping for a target entity (is_key=true)."""
        for fm in self.get_field_mappings(target_entity):
            if fm.is_key:
                return fm
        # Fallback: entity_definition alternate_key_field
        ed = self.get_entity("Dataverse", target_entity)
        if ed and ed.alternate_key_field:
            return FieldMapping(
                mapping_id="entity_definition",
                source_platform="",
                source_entity="",
                source_field="",
                source_field_path="",
                target_platform="Dataverse",
                target_entity=target_entity,
                target_field=ed.alternate_key_field,
                target_field_type="string",
                max_length=None,
                is_required=True,
                is_key=True,
                is_lookup=False,
                lookup_entity=None,
                lookup_key_field=None,
                transform_rule="direct",
                default_value=None,
                notes="from entity_definition.csv",
            )
        return None

    def require_key_field(self, target_entity: str) -> str:
        """Return the Dataverse upsert key column name, or raise."""
        km = self.get_key_field(target_entity)
        if not km or not km.target_field:
            raise ValueError(
                f"No upsert key configured for entity {target_entity!r}. "
                "Set is_key=TRUE in entity_mapping.csv or alternate_key_field "
                "in entity_definition.csv."
            )
        return km.target_field

    def get_lookup_mappings(self, target_entity: str) -> list[FieldMapping]:
        """Get lookup field mappings for a target entity."""
        return [fm for fm in self.get_field_mappings(target_entity) if fm.is_lookup]

    def get_picklist_target(self, mapping_type: str) -> PicklistTarget | None:
        """Return picklist upsert target for a value_mapping mapping_type."""
        key = (mapping_type or "").lower().replace(" ", "")
        return self._picklist_by_type.get(key)

    def get_lookup_table(self, lookup_entity: str) -> LookupTableMapping | None:
        """Return the code-list table that backs a lookup column."""
        return self._lookup_by_entity.get((lookup_entity or "").lower())

    def picklist_target_map(self) -> dict[str, dict]:
        """mapping_type → target dict for picklist_sync."""
        return {
            pt.mapping_type: pt.as_target_dict()
            for pt in self.picklist_targets
            if pt.mapping_type
        }

    def identifier_format(self, entity: str, field: str) -> str | None:
        rules = self._constraints_by_field.get(f"{entity}.{field}".lower(), ())
        return next((rule.constraint_value for rule in rules if rule.constraint_type == "identifier"), None)

    def get_max_length(self, entity: str, field: str) -> int | None:
        """Get max length constraint for a field."""
        key = f"{entity}.{field}".lower()
        for fc in self._constraints_by_field.get(key, []):
            if fc.constraint_type == "max_length":
                try:
                    return int(fc.constraint_value)
                except ValueError:
                    pass
        return None
    
    def is_field_required(self, entity: str, field: str) -> bool:
        """Check if a field is required."""
        key = f"{entity}.{field}".lower()
        for fc in self._constraints_by_field.get(key, []):
            if fc.constraint_type == "required":
                return fc.constraint_value.lower() == "true"
        return False


def _parse_bool(value: str | None, where: str = "") -> bool:
    """Parse a boolean CSV cell: true/1/yes/y or false/0/no/n/blank, any case.

    Anything else raises, so a typo cannot silently turn a key or required
    flag off.
    """
    text = (value or "").strip().lower()
    if text in ("true", "1", "yes", "y"):
        return True
    if text in ("false", "0", "no", "n", ""):
        return False
    raise ValueError(f"{where}: {value!r} is not true or false")


def _parse_int(value: str, default: int | None = None, *, where: str = "") -> int | None:
    """Report a bad length with its CSV location. Legacy load orders allow N/A."""
    if not value or not value.strip():
        return default
    try:
        return int(value)
    except ValueError as exc:
        if where:
            raise ValueError(f"{where}: {value!r} is not an integer") from exc
        return default


def load_field_mappings(csv_path: Path) -> list[FieldMapping]:
    """Load field mappings from CSV file."""
    mappings = []
    with open(csv_path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            row = {key: value or "" for key, value in row.items() if key is not None}
            # Skip comment rows
            if row.get("mapping_id", "").startswith("#"):
                continue
            if not row.get("mapping_id"):
                continue
            
            mappings.append(FieldMapping(
                mapping_id=row["mapping_id"],
                source_platform=row["source_platform"],
                source_entity=row["source_entity"],
                source_field=row["source_field"],
                source_field_path=row["source_field_path"],
                applicable_codebases=frozenset(
                    code.strip().upper()
                    for code in row.get("applicable_codebases", "").split("|")
                    if code.strip()
                ),
                target_platform=row["target_platform"],
                target_entity=row["target_entity"],
                target_field=row["target_field"],
                target_field_type=row["target_field_type"],
                max_length=_parse_int(row.get("max_length", ""), where=f"{csv_path} line {reader.line_num} max_length"),
                is_required=_parse_bool(row.get("is_required", "false"), f"{csv_path} line {reader.line_num}"),
                is_key=_parse_bool(row.get("is_key", "false"), f"{csv_path} line {reader.line_num}"),
                is_lookup=_parse_bool(row.get("is_lookup", "false"), f"{csv_path} line {reader.line_num}"),
                lookup_entity=row.get("lookup_entity") or None,
                lookup_key_field=row.get("lookup_key_field") or None,
                transform_rule=row.get("transform_rule", "direct"),
                default_value=row.get("default_value") or None,
                notes=row.get("notes", ""),
            ))
    
    logger.info("Loaded %d field mappings from %s", len(mappings), csv_path)
    return mappings


def load_relationship_mappings(csv_path: Path) -> list[RelationshipMapping]:
    """Load relationship mappings from CSV file."""
    mappings = []
    with open(csv_path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            row = {key: value or "" for key, value in row.items() if key is not None}
            if row.get("relationship_id", "").startswith("#"):
                continue
            if not row.get("relationship_id"):
                continue
            
            mappings.append(RelationshipMapping(
                relationship_id=row["relationship_id"],
                relationship_name=row["relationship_name"],
                source_entity=row["source_entity"],
                source_field=row["source_field"],
                target_entity=row["target_entity"],
                target_field=row["target_field"],
                relationship_type=row["relationship_type"],
                lookup_key_field=row["lookup_key_field"],
                is_required=_parse_bool(row.get("is_required", "false"), f"{csv_path} line {reader.line_num}"),
                load_order=_parse_int(row.get("load_order", "0"), 0),
                notes=row.get("notes", ""),
                description=row.get("description", ""),
            ))
    
    logger.info("Loaded %d relationship mappings from %s", len(mappings), csv_path)
    return mappings


def load_entity_definitions(csv_path: Path) -> list[EntityDefinition]:
    """Load entity definitions from CSV file."""
    definitions = []
    with open(csv_path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            row = {key: value or "" for key, value in row.items() if key is not None}
            if row.get("entity_id", "").startswith("#"):
                continue
            if not row.get("entity_id"):
                continue
            
            definitions.append(EntityDefinition(
                entity_id=row["entity_id"],
                platform=row["platform"],
                entity_name=row["entity_name"],
                entity_set=row.get("entity_set", ""),
                primary_key=row.get("primary_key", ""),
                alternate_key=row.get("alternate_key", "No"),
                alternate_key_field=row.get("alternate_key_field") or None,
                is_required=_parse_bool(row.get("is_required", "false"), f"{csv_path} line {reader.line_num}"),
                load_order=_parse_int(row.get("load_order", "0"), 0),
                parent_entity=row.get("parent_entity") or None,
                description=row.get("description", ""),
            ))
    
    logger.info("Loaded %d entity definitions from %s", len(definitions), csv_path)
    return definitions


def load_value_mappings(csv_path: Path) -> list[ValueMapping]:
    """Load value mappings from CSV file."""
    mappings = []
    with open(csv_path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            row = {key: value or "" for key, value in row.items() if key is not None}
            if row.get("mapping_id", "").startswith("#"):
                continue
            if not row.get("mapping_id"):
                continue
            
            mappings.append(ValueMapping(
                mapping_id=row["mapping_id"],
                mapping_type=row["mapping_type"],
                source_code=row.get("source_code", ""),
                source_value=row.get("source_value", ""),
                target_value=row.get("target_value", ""),
                target_label=row.get("target_label", ""),
                notes=row.get("notes", ""),
            ))
    
    logger.info("Loaded %d value mappings from %s", len(mappings), csv_path)
    return mappings


def load_field_constraints(csv_path: Path) -> list[FieldConstraint]:
    """Load field constraints from CSV file."""
    constraints = []
    with open(csv_path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            row = {key: value or "" for key, value in row.items() if key is not None}
            if row.get("constraint_id", "").startswith("#"):
                continue
            if not row.get("constraint_id"):
                continue
            
            constraints.append(FieldConstraint(
                constraint_id=row["constraint_id"],
                platform=row["platform"],
                entity=row["entity"],
                field=row["field"],
                constraint_type=row["constraint_type"],
                constraint_value=row["constraint_value"],
                error_action=row.get("error_action", "warn"),
                notes=row.get("notes", ""),
            ))
    
    logger.info("Loaded %d field constraints from %s", len(constraints), csv_path)
    return constraints


def load_picklist_targets(csv_path: Path) -> list[PicklistTarget]:
    """Load Dataverse choice targets for each value_mapping mapping_type."""
    targets = []
    with open(csv_path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            row = {key: value or "" for key, value in row.items() if key is not None}
            if row.get("mapping_type", "").startswith("#"):
                continue
            mapping_type = (row.get("mapping_type") or "").strip()
            if not mapping_type:
                continue
            kind = (row.get("kind") or "").strip().lower()
            if kind not in ("global", "local"):
                logger.warning("Skip picklist target %s: invalid kind %r", mapping_type, kind)
                continue
            targets.append(
                PicklistTarget(
                    mapping_type=mapping_type,
                    kind=kind,
                    option_set=(row.get("option_set") or "").strip() or None,
                    entity=(row.get("entity") or "").strip() or None,
                    attribute=(row.get("attribute") or "").strip() or None,
                    notes=row.get("notes", "") or "",
                )
            )
    logger.info("Loaded %d picklist targets from %s", len(targets), csv_path)
    return targets


def load_lookup_tables(csv_path: Path) -> list[LookupTableMapping]:
    """Load code-list lookup tables and their external-id templates."""
    tables = []
    with open(csv_path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            row = {key: value or "" for key, value in row.items() if key is not None}
            lookup_id = (row.get("lookup_id") or "").strip()
            if not lookup_id or lookup_id.startswith("#"):
                continue
            list_code = (row.get("list_code") or "").strip()
            lookup_entity = (row.get("lookup_entity") or "").strip()
            entity_set = (row.get("entity_set") or "").strip()
            template = (row.get("external_id_template") or "").strip()
            if not (list_code and lookup_entity and entity_set and template):
                logger.warning(
                    "Skip lookup table %s: list_code, lookup_entity, entity_set, "
                    "and external_id_template are required",
                    lookup_id,
                )
                continue
            raw_max = (row.get("name_max_length") or "").strip()
            try:
                name_max = int(raw_max) if raw_max else 100
            except ValueError:
                name_max = 100
            tables.append(
                LookupTableMapping(
                    lookup_id=lookup_id,
                    list_code=list_code,
                    lookup_entity=lookup_entity,
                    entity_set=entity_set,
                    key_field=(row.get("key_field") or "ts_externalid").strip(),
                    name_field=(row.get("name_field") or "ts_name").strip(),
                    external_id_template=template,
                    label_field=(row.get("label_field") or "longLabel").strip()
                    or "longLabel",
                    iso_language=(row.get("iso_language") or "en").strip() or "en",
                    name_max_length=name_max,
                    notes=row.get("notes", "") or "",
                )
            )
    logger.info("Loaded %d lookup tables from %s", len(tables), csv_path)
    return tables


def load_mapping_config(config_dir: Path = None) -> MappingConfig:
    """Load complete mapping configuration from CSV files.
    
    Args:
        config_dir: Directory containing CSV files. Defaults to ../config.
        
    Returns:
        MappingConfig with all mappings loaded and indexed.
    """
    config_dir = config_dir or CONFIG_DIR
    config_dir = Path(config_dir)
    
    if not config_dir.exists():
        raise FileNotFoundError(f"Config directory not found: {config_dir}")
    
    config = MappingConfig()
    
    # Load each CSV file
    entity_mapping_path = config_dir / "entity_mapping.csv"
    if entity_mapping_path.exists():
        config.field_mappings = load_field_mappings(entity_mapping_path)
    else:
        logger.warning("entity_mapping.csv not found at %s", entity_mapping_path)
    
    relationship_path = config_dir / "relationship_mapping.csv"
    if relationship_path.exists():
        config.relationship_mappings = load_relationship_mappings(relationship_path)
    else:
        logger.warning("relationship_mapping.csv not found at %s", relationship_path)
    
    entity_def_path = config_dir / "entity_definition.csv"
    if entity_def_path.exists():
        config.entity_definitions = load_entity_definitions(entity_def_path)
    else:
        logger.warning("entity_definition.csv not found at %s", entity_def_path)
    
    value_mapping_path = config_dir / "value_mapping.csv"
    if value_mapping_path.exists():
        config.value_mappings = load_value_mappings(value_mapping_path)
    else:
        logger.warning("value_mapping.csv not found at %s", value_mapping_path)
    
    constraint_path = config_dir / "field_constraints.csv"
    if constraint_path.exists():
        config.field_constraints = load_field_constraints(constraint_path)
    else:
        logger.warning("field_constraints.csv not found at %s", constraint_path)

    picklist_path = config_dir / "picklist_targets.csv"
    if picklist_path.exists():
        config.picklist_targets = load_picklist_targets(picklist_path)
    else:
        logger.warning("picklist_targets.csv not found at %s", picklist_path)

    lookup_path = config_dir / "lookup_table_mapping.csv"
    if lookup_path.exists():
        config.lookup_tables = load_lookup_tables(lookup_path)
    else:
        logger.warning("lookup_table_mapping.csv not found at %s", lookup_path)

    # Build lookup indexes
    config.build_indexes()
    
    return config
