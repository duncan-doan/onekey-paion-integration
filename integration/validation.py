"""Validation module for OneKey to Dataverse migration.

Validates:
1. Required fields are present in source data
2. Required relationships can be resolved
3. Target entities and fields exist in Dataverse
4. Data types and value constraints are met
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from dataverse.exceptions import DataverseHTTPError

if TYPE_CHECKING:
    from .dynamic_mapping import MappingConfig, FieldMapping, EntityDefinition

logger = logging.getLogger(__name__)


@dataclass
class ValidationError:
    """Single validation error."""
    error_type: str
    severity: str  # "error", "warning", "info"
    entity: str
    field: str | None
    message: str
    source_value: str | None = None
    
    def __str__(self):
        field_part = f".{self.field}" if self.field else ""
        value_part = f" (value: {self.source_value})" if self.source_value else ""
        return f"[{self.severity.upper()}] {self.entity}{field_part}: {self.message}{value_part}"


@dataclass
class ValidationResult:
    """Result of validation run."""
    is_valid: bool = True
    errors: list[ValidationError] = field(default_factory=list)
    warnings: list[ValidationError] = field(default_factory=list)
    info: list[ValidationError] = field(default_factory=list)
    
    def add_error(self, error: ValidationError):
        """Add a validation error."""
        if error.severity == "error":
            self.errors.append(error)
            self.is_valid = False
        elif error.severity == "warning":
            self.warnings.append(error)
        else:
            self.info.append(error)
    
    def merge(self, other: "ValidationResult"):
        """Merge another validation result into this one."""
        self.errors.extend(other.errors)
        self.warnings.extend(other.warnings)
        self.info.extend(other.info)
        if not other.is_valid:
            self.is_valid = False
    
    def summary(self) -> str:
        """Return summary string, naming the first errors so a job row says what failed."""
        status = "VALID" if self.is_valid else "INVALID"
        text = f"{status}: {len(self.errors)} errors, {len(self.warnings)} warnings, {len(self.info)} info"
        if self.errors:
            text += " - " + "; ".join(str(error) for error in self.errors[:3])
        return text
    
    def log_all(self, log_level: int = logging.WARNING):
        """Log all validation issues."""
        for error in self.errors:
            logger.error(str(error))
        for warning in self.warnings:
            logger.warning(str(warning))
        if log_level <= logging.INFO:
            for info in self.info:
                logger.info(str(info))


def valid_identifier(value: str, rule: str | None, limit: int | None) -> bool:
    """National IDs are text. Truncation or numeric conversion would change identity."""
    if not value or (limit and len(value) > limit):
        return False
    if not rule:
        return True
    if rule == "alphanumeric":
        return value.isascii() and value.isalnum()
    return rule == f"digits:{len(value)}" and value.isascii() and value.isdigit()


class MappingValidator:
    """Validates mapping configuration and source data against it."""
    
    def __init__(self, config: "MappingConfig"):
        self.config = config
    
    def validate_mapping_config(self) -> ValidationResult:
        """Validate the mapping configuration itself.
        
        Checks:
        - All required entities are defined
        - Key fields are defined for each entity
        - Lookup references point to valid entities
        - No duplicate mappings
        """
        result = ValidationResult()
        
        # Check required entities exist
        required_entities = [
            ("Dataverse", "account"),
            ("Dataverse", "contact"),
        ]
        for platform, entity in required_entities:
            if not self.config.get_entity(platform, entity):
                result.add_error(ValidationError(
                    error_type="missing_entity",
                    severity="error",
                    entity=f"{platform}:{entity}",
                    field=None,
                    message=f"Required entity definition missing: {platform}:{entity}",
                ))
        
        # Check each entity has a key field defined
        for entity_def in self.config.entity_definitions:
            if entity_def.platform == "Dataverse" and entity_def.is_required:
                key_mapping = self.config.get_key_field(entity_def.entity_name)
                if not key_mapping:
                    # An error now, not after the OneKey extract: every write of
                    # the table needs its key (require_key_field).
                    result.add_error(ValidationError(
                        error_type="missing_key_field",
                        severity="error",
                        entity=entity_def.entity_name,
                        field=None,
                        message=f"No key field mapping defined for required entity",
                    ))
        
        # Check lookup references
        for fm in self.config.field_mappings:
            if fm.is_lookup and fm.lookup_entity:
                target_entity = self.config.get_entity("Dataverse", fm.lookup_entity)
                if not target_entity:
                    result.add_error(ValidationError(
                        error_type="invalid_lookup",
                        severity="warning",
                        entity=fm.target_entity,
                        field=fm.target_field,
                        message=f"Lookup references unknown entity: {fm.lookup_entity}",
                    ))
        
        self._validate_unique_mappings(result)
        self._validate_decode_and_picklist_targets(result)

        logger.info("Mapping config validation: %s", result.summary())
        return result

    def _validate_unique_mappings(self, result: ValidationResult) -> None:
        """Reject ambiguous CSV rows before dictionary indexing can hide conflicts."""
        def error(kind: str, location: str, message: str) -> None:
            result.add_error(ValidationError(kind, "error", location, None, message))

        ids: set[str] = set()
        for row in [*self.config.field_mappings, *self.config.value_mappings]:
            if row.mapping_id in ids:
                error("duplicate_mapping_id", row.mapping_id, "Duplicate mapping ID")
            ids.add(row.mapping_id)

        sources: dict[tuple[str, str], str] = {}
        options: dict[tuple[str, int], str] = {}
        for vm in self.config.value_mappings:
            kind = vm.mapping_type.lower().replace(" ", "")
            source = (kind, vm.source_code)
            if source in sources:
                error("duplicate_code", vm.mapping_id, f"Source code already mapped by {sources[source]}")
            sources[source] = vm.mapping_id
            if self.config.get_picklist_target(kind):
                try:
                    option = (kind, int(vm.target_value))
                except ValueError:
                    error("invalid_option", vm.mapping_id, "Choice option must be an integer")
                    continue
                label = (vm.target_label or vm.source_value or str(option[1])).strip()
                if options.setdefault(option, label) != label:
                    error("conflicting_label", vm.mapping_id, f"Conflicting labels for {option}")

        supported = set(self.config._value_map.get("codebase", {}))
        targets: dict[tuple[str, str, str], list[FieldMapping]] = {}
        for fm in self.config.field_mappings:
            unknown = fm.applicable_codebases - supported
            if unknown:
                error("unsupported_codebase", fm.mapping_id, f"Unknown codebases {sorted(unknown)}")
            if fm.max_length is not None and fm.max_length <= 0:
                error("invalid_length", fm.mapping_id, "Maximum length must be positive")
            # Address slots, roles and the two kinds of affiliation create separate rows.
            slot = ""
            if fm.target_entity == "customeraddress":
                # The CSV repeats the common parent and workplace key for each address.
                if fm.source_field == "workplaceEid" and fm.target_field in {"parentid", "ts_externalid"}:
                    continue
                slot = fm.source_field_path.partition("workplaceAddresses.")[2].partition(".")[0]
            elif fm.target_entity == "ts_affiliationrole" and fm.target_field == "ts_role":
                slot = fm.source_field
            elif fm.target_entity == "ts_affiliation":
                slot = fm.source_entity
            group = (fm.target_entity, fm.target_field, slot)
            for other in targets.setdefault(group, []):
                if (fm.applicable_codebases and other.applicable_codebases
                        and fm.applicable_codebases.isdisjoint(other.applicable_codebases)):
                    continue
                if fm.transform_rule.startswith(("append:", "fallback_for:")):
                    continue
                if fm.target_field == "description" and fm.transform_rule.startswith("template:"):
                    continue
                error("duplicate_mapping", fm.mapping_id, f"Target already mapped by {other.mapping_id}")
            targets[group].append(fm)

        seen_rules: set[tuple[str, str, str]] = set()
        for rule in self.config.field_constraints:
            key = (rule.entity, rule.field, rule.constraint_type)
            value = rule.constraint_value
            valid = (
                (rule.constraint_type == "required" and value.lower() in {"true", "false"})
                or (rule.constraint_type == "max_length" and re.fullmatch(r"[1-9][0-9]*", value))
                or (rule.constraint_type == "identifier" and re.fullmatch(r"alphanumeric|digits:[1-9][0-9]*", value))
            )
            if not valid or key in seen_rules:
                error("invalid_constraint", rule.constraint_id, f"Invalid or repeated constraint for {key}")
            seen_rules.add(key)

    def _validate_decode_and_picklist_targets(self, result: ValidationResult) -> None:
        """Ensure decode: rules line up with value_mapping + picklist_targets.

        Catches the contact.ts_type class of bugs: encoding a Label field with
        a code table, or picklist_targets pointing at a different attribute.
        """
        value_types = set(self.config._value_map.keys())
        picklist_types = set(self.config._picklist_by_type.keys())

        for fm in self.config.field_mappings:
            rule = (fm.transform_rule or "").strip()
            if not rule.startswith("decode:"):
                continue

            decode_type = rule.split(":", 1)[1].lower().replace(" ", "")
            if not decode_type:
                result.add_error(ValidationError(
                    error_type="invalid_decode_rule",
                    severity="error",
                    entity=fm.target_entity,
                    field=fm.target_field,
                    message=f"Empty decode type in transform_rule {rule!r}",
                ))
                continue

            if decode_type not in value_types:
                result.add_error(ValidationError(
                    error_type="missing_value_mapping",
                    severity="error",
                    entity=fm.target_entity,
                    field=fm.target_field,
                    message=(
                        f"decode:{decode_type} has no rows in value_mapping.csv "
                        f"(mapping_id={fm.mapping_id})"
                    ),
                ))

            target = self.config.get_picklist_target(decode_type)
            if target is None and decode_type not in ("statecode", "statuscode"):
                # state/status often use built-in options; still warn for custom types
                result.add_error(ValidationError(
                    error_type="missing_picklist_target",
                    severity="warning",
                    entity=fm.target_entity,
                    field=fm.target_field,
                    message=(
                        f"decode:{decode_type} has no picklist_targets.csv row "
                        f"(needed for Phase 0 option upsert)"
                    ),
                ))
            elif target is not None and (target.kind or "").lower() == "local":
                if (target.entity or "").lower() != (fm.target_entity or "").lower():
                    result.add_error(ValidationError(
                        error_type="picklist_target_entity_mismatch",
                        severity="error",
                        entity=fm.target_entity,
                        field=fm.target_field,
                        message=(
                            f"picklist_targets[{decode_type}].entity={target.entity!r} "
                            f"does not match mapping target_entity={fm.target_entity!r}"
                        ),
                    ))
                if target.attribute and target.attribute != fm.target_field:
                    result.add_error(ValidationError(
                        error_type="picklist_target_attribute_mismatch",
                        severity="error",
                        entity=fm.target_entity,
                        field=fm.target_field,
                        message=(
                            f"picklist_targets[{decode_type}].attribute={target.attribute!r} "
                            f"does not match mapping target_field={fm.target_field!r}"
                        ),
                    ))

            # Labels cannot be looked up in a code-keyed value_mapping table.
            src = (fm.source_field or "").lower()
            if src.endswith("label") or src.endswith("corporatelabel"):
                result.add_error(ValidationError(
                    error_type="decode_source_is_label",
                    severity="error",
                    entity=fm.target_entity,
                    field=fm.target_field,
                    message=(
                        f"decode:{decode_type} uses source_field={fm.source_field!r}; "
                        f"use the OneKey *Code* field (value_mapping keys are codes, not labels)"
                    ),
                ))

        # Orphan picklist targets (defined but never decoded/mapped)
        used_decode_types = set()
        for fm in self.config.field_mappings:
            rule = (fm.transform_rule or "").strip()
            if rule.startswith("decode:"):
                used_decode_types.add(rule.split(":", 1)[1].lower().replace(" ", ""))
        for ptype in sorted(picklist_types - used_decode_types):
            result.add_error(ValidationError(
                error_type="unused_picklist_target",
                severity="info",
                entity="picklist_targets",
                field=ptype,
                message=f"picklist_targets mapping_type={ptype!r} is not referenced by any decode: rule",
            ))
    
    def validate_source_record(
        self,
        record: dict,
        target_entity: str,
    ) -> ValidationResult:
        """Validate a source record has required data for target entity.
        
        Args:
            record: Flattened source record (output of flatten_hcp or flatten_hco)
            target_entity: Target Dataverse entity name
            
        Returns:
            ValidationResult with any issues found
        """
        result = ValidationResult()
        mappings = self.config.get_field_mappings(target_entity)
        
        codebase = str(record.get("codBase") or "").strip().upper()
        for fm in mappings:
            if not fm.is_required or not fm.applies_to(codebase):
                continue
            
            # Extract value from source using simple path
            value = self._extract_value(record, fm.source_field)
            
            if value is None or (isinstance(value, str) and not value.strip()):
                # Check for default value
                if fm.default_value:
                    result.add_error(ValidationError(
                        error_type="using_default",
                        severity="info",
                        entity=target_entity,
                        field=fm.target_field,
                        message=f"Required field missing, using default: {fm.default_value}",
                        source_value=str(value) if value else None,
                    ))
                else:
                    result.add_error(ValidationError(
                        error_type="missing_required",
                        severity="error",
                        entity=target_entity,
                        field=fm.target_field,
                        message=f"Required field is missing or empty (source: {fm.source_field})",
                        source_value=str(value) if value else None,
                    ))
            
            # Validate max length
            if fm.max_length and isinstance(value, str) and len(value) > fm.max_length:
                result.add_error(ValidationError(
                    error_type="exceeds_max_length",
                    severity="warning",
                    entity=target_entity,
                    field=fm.target_field,
                    message=f"Value exceeds max length {fm.max_length}, will be truncated",
                    source_value=value[:50] + "..." if len(value) > 50 else value,
                ))
        
        return result
    
    def validate_relationship(
        self,
        source_record: dict,
        target_entity: str,
        lookup_resolver: callable = None,
    ) -> ValidationResult:
        """Validate that relationship lookups can be resolved.
        
        Args:
            source_record: Flattened source record
            target_entity: Target Dataverse entity
            lookup_resolver: Optional function to check if lookup target exists
            
        Returns:
            ValidationResult with any lookup issues
        """
        result = ValidationResult()
        lookup_mappings = self.config.get_lookup_mappings(target_entity)
        
        codebase = str(source_record.get("codBase") or "").strip().upper()
        for fm in lookup_mappings:
            if not fm.applies_to(codebase):
                continue
            lookup_value = self._extract_value(source_record, fm.source_field)
            
            if not lookup_value:
                if fm.is_required:
                    result.add_error(ValidationError(
                        error_type="missing_lookup_key",
                        severity="error",
                        entity=target_entity,
                        field=fm.target_field,
                        message=f"Required lookup key is missing (source: {fm.source_field})",
                    ))
                continue
            
            # If resolver provided, check if target exists
            if lookup_resolver:
                exists = lookup_resolver(fm.lookup_entity, fm.lookup_key_field, lookup_value)
                if not exists:
                    result.add_error(ValidationError(
                        error_type="lookup_not_found",
                        severity="warning",
                        entity=target_entity,
                        field=fm.target_field,
                        message=f"Lookup target not found: {fm.lookup_entity}.{fm.lookup_key_field}={lookup_value}",
                        source_value=str(lookup_value),
                    ))
        
        return result
    
    def _extract_value(self, record: dict, field_name: str) -> any:
        """Extract value from record using simple field name."""
        # Handle nested paths like "individual.firstName"
        if "." in field_name and not field_name.startswith("individual.") and not field_name.startswith("workplace."):
            # Complex path - for now just use simple lookup
            pass
        return record.get(field_name)


class DataverseValidator:
    """Validates Dataverse schema availability."""
    
    def __init__(self, dataverse_client):
        self.client = dataverse_client
        self._metadata_cache = {}
    
    def validate_entity_exists(self, entity_set: str) -> bool:
        """Check if an entity set exists in Dataverse.

        False only when Dataverse says the set is missing (404) or closed to
        this user (403). Throttling, an outage or a lost connection raises, so
        the run fails as a retryable error rather than a schema problem.
        """
        try:
            # One row is enough to prove the set exists. top=0 is falsy, so
            # retrieve_multiple sent no $top and paged through the whole table.
            self.client.retrieve_multiple(entity_set, top=1, max_records=1)
            logger.debug("Entity %s exists in Dataverse", entity_set)
            return True
        except DataverseHTTPError as e:
            if e.status_code not in (403, 404):
                raise
            logger.warning("Entity %s not found or inaccessible: %s", entity_set, e)
            return False
    
    def entity_columns(self, logical_name: str) -> set[str] | None:
        """The column logical names of a table; an empty set when it does not exist.

        None when they cannot be read (no metadata access, an outage, a
        client without ``request``). The column check is then skipped and
        the writes report what is missing, as before it existed.
        """
        if logical_name in self._metadata_cache:
            return self._metadata_cache[logical_name]
        request = getattr(self.client, "request", None)
        if request is None:
            return None
        try:
            body = request(
                "GET",
                f"EntityDefinitions(LogicalName='{logical_name}')"
                "?$select=LogicalName&$expand=Attributes($select=LogicalName)",
            ).json()
        except DataverseHTTPError as e:
            if e.status_code != 404:
                logger.warning("Could not read the columns of %s: %s", logical_name, e)
                return None
            columns: set[str] = set()
        except Exception as e:  # noqa: BLE001 — the check is best effort
            logger.warning("Could not read the columns of %s: %s", logical_name, e)
            return None
        else:
            attributes = body.get("Attributes") if isinstance(body, dict) else None
            if not isinstance(attributes, list):
                return None
            columns = {
                str(attribute["LogicalName"])
                for attribute in attributes
                if isinstance(attribute, dict) and attribute.get("LogicalName")
            }
        self._metadata_cache[logical_name] = columns
        return columns

    def validate_field_exists(self, entity_name: str, field_name: str) -> bool:
        """Check that a column exists on a table, both by logical name.

        True when the columns cannot be read (entity_columns), so a schema
        that cannot be read does not stop a sync.
        """
        columns = self.entity_columns(entity_name)
        return columns is None or field_name in columns

    def validate_schema(self, config: "MappingConfig", codebases: list[str] | None = None) -> ValidationResult:
        """Validate that required Dataverse entities and fields exist.
        
        Args:
            config: Mapping configuration to validate against
            
        Returns:
            ValidationResult with schema validation issues
        """
        result = ValidationResult()
        
        # Validate each required Dataverse entity exists
        for entity_def in config.entity_definitions:
            if entity_def.platform != "Dataverse":
                continue
            if not entity_def.is_required:
                continue
            
            if not self.validate_entity_exists(entity_def.entity_set):
                result.add_error(ValidationError(
                    error_type="entity_not_found",
                    severity="error",
                    entity=entity_def.entity_name,
                    field=None,
                    message=f"Required entity set not found in Dataverse: {entity_def.entity_set}",
                ))
            else:
                result.add_error(ValidationError(
                    error_type="entity_validated",
                    severity="info",
                    entity=entity_def.entity_name,
                    field=None,
                    message=f"Entity set validated: {entity_def.entity_set}",
                ))

        self._validate_columns(config, result, {c.strip().upper() for c in codebases or []})

        logger.info("Dataverse schema validation: %s", result.summary())
        return result

    def _validate_columns(
        self, config: "MappingConfig", result: ValidationResult, codebases: set[str]
    ) -> None:
        """Report the mapped columns a table lacks, one entry per table.

        Dataverse rejects every record that carries a missing column. On a
        required table that is every record, so it is an error and the sync
        stops here with the list; on another table it is a warning, and that
        table's phase records the failures.
        """
        for entity_def in config.entity_definitions:
            if entity_def.platform != "Dataverse":
                continue
            fields = sorted(
                {
                    fm.target_field
                    for fm in config.get_field_mappings(entity_def.entity_name)
                    if fm.target_field and (not codebases or any(fm.applies_to(c) for c in codebases))
                }
            )
            if not fields:
                continue
            columns = self.entity_columns(entity_def.entity_name)
            if columns is None:
                continue
            if not columns:
                # A required table's absence is reported by validate_entity_exists.
                if not entity_def.is_required:
                    result.add_error(ValidationError(
                        error_type="entity_not_found",
                        severity="warning",
                        entity=entity_def.entity_name,
                        field=None,
                        message=f"Table not found in Dataverse; its rows will fail: {entity_def.entity_set}",
                    ))
                continue
            missing = [name for name in fields if name not in columns]
            if missing:
                result.add_error(ValidationError(
                    error_type="field_not_found",
                    severity="error" if entity_def.is_required else "warning",
                    entity=entity_def.entity_name,
                    field=None,
                    message=f"Mapped columns not found in Dataverse: {', '.join(missing)}",
                ))

    def check_alternate_key_exists(self, entity_set: str, key_field: str) -> bool:
        """Check if an alternate key is defined on the entity.
        
        Note: This requires EntityDefinitions API access. For now, we log a warning
        and rely on upsert_by_field which works without alternate keys.
        """
        logger.info(
            "Alternate key check for %s.%s - using fallback upsert pattern",
            entity_set, key_field
        )
        return False  # Assume not available; sync module handles this
