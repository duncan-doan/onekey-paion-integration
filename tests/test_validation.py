"""Offline tests for the pre-sync Dataverse schema check."""

from dataclasses import replace

import pytest

from dataverse.exceptions import DataverseHTTPError
from integration.dynamic_mapping import load_mapping_config
from integration.validation import DataverseValidator, MappingValidator


class Client:
    def __init__(self, fail=False):
        self.fail = fail
        self.queries = []

    def retrieve_multiple(self, entity_set, **kwargs):
        self.queries.append((entity_set, kwargs))
        if self.fail is not False:
            raise DataverseHTTPError("Resource not found for the segment 'nope'", status_code=self.fail)
        return [{"accountid": "a-1"}]


def test_entity_check_reads_one_row_not_the_whole_table():
    client = Client()
    assert DataverseValidator(client).validate_entity_exists("accounts") is True
    # top=0 is falsy, so it used to send no $top and page through every row.
    assert client.queries == [("accounts", {"top": 1, "max_records": 1})]


@pytest.mark.parametrize("status", [403, 404])
def test_missing_entity_set_fails_the_check(status):
    assert DataverseValidator(Client(fail=status)).validate_entity_exists("nope") is False


@pytest.mark.parametrize("status", [429, 503, None])
def test_an_outage_is_not_reported_as_a_missing_entity(status):
    # A schema error is not retried; a throttled or failed read must be.
    with pytest.raises(DataverseHTTPError):
        DataverseValidator(Client(fail=status)).validate_entity_exists("accounts")


class SchemaClient(Client):
    """Tables hold every mapped column except ``drop``; ``metadata`` fails a read."""

    def __init__(self, config, drop=None, metadata=None, missing_tables=()):
        super().__init__()
        self.columns = {
            name: {fm.target_field for fm in config.get_field_mappings(name)}
            for name in {fm.target_entity for fm in config.field_mappings}
        }
        for table, column in (drop or {}).items():
            self.columns[table].discard(column)
        self.metadata = metadata
        self.missing_tables = set(missing_tables)
        self.paths = []

    def request(self, method, path, **kwargs):
        assert method == "GET"
        self.paths.append(path)
        table = path.split("'")[1]
        if self.metadata or table in self.missing_tables:
            raise DataverseHTTPError("no", status_code=self.metadata or 404)
        body = {"Attributes": [{"LogicalName": name} for name in self.columns.get(table, ())]}
        return type("Response", (), {"json": lambda self: body})()


def _messages(result):
    return [str(issue) for issue in result.errors + result.warnings]


def test_the_mapped_columns_all_present_pass():
    config = load_mapping_config()
    result = DataverseValidator(SchemaClient(config)).validate_schema(config)
    assert result.is_valid
    assert result.warnings == []


@pytest.mark.parametrize("table,column", [
    ("account", "ts_substatus"), ("account", "ts_finess"), ("account", "ts_finesslegal"),
    ("account", "ts_siret"), ("account", "ts_cipcode"), ("contact", "ts_rpps"),
])
def test_a_missing_column_on_a_required_table_stops_the_sync(table, column):
    # Dataverse rejects every record that carries the column, so the sync
    # used to start and fail on each record instead.
    config = load_mapping_config()
    client = SchemaClient(config, drop={table: column})
    result = DataverseValidator(client).validate_schema(config)
    assert not result.is_valid
    assert any(table in m and column in m for m in _messages(result))
    assert column in result.summary()  # the job row says what failed


def test_a_missing_column_or_table_elsewhere_is_a_warning():
    config = load_mapping_config()
    client = SchemaClient(
        config, drop={"ts_affiliation": "ts_substatus"}, missing_tables={"ts_affiliationrole"}
    )
    result = DataverseValidator(client).validate_schema(config)
    assert result.is_valid
    warnings = " ".join(str(w) for w in result.warnings)
    assert "ts_substatus" in warnings
    assert "ts_affiliationroles" in warnings


@pytest.mark.parametrize("status", [403, 503])
def test_columns_that_cannot_be_read_do_not_stop_the_sync(status):
    config = load_mapping_config()
    result = DataverseValidator(SchemaClient(config, metadata=status)).validate_schema(config)
    assert result.is_valid


def test_each_table_is_read_once():
    config = load_mapping_config()
    client = SchemaClient(config)
    validator = DataverseValidator(client)
    validator.validate_schema(config)
    validator.validate_schema(config)
    assert len(client.paths) == len(set(client.paths))


def test_a_short_csv_row_reads_as_blank_and_a_padded_boolean_still_counts(tmp_path):
    from integration.dynamic_mapping import load_field_mappings
    header = ("mapping_id,source_platform,source_entity,source_field,source_field_path,target_platform,"
              "target_entity,target_field,target_field_type,max_length,is_required,is_key,is_lookup\n")
    path = tmp_path / "entity_mapping.csv"
    path.write_text(header + "HCO-001,OneKey,Workplace,workplaceEid,w,Dataverse,account,ts_externalid,string,50, TRUE ,TRUE \n"
                    "HCO-002,OneKey,Workplace\n", encoding="utf-8")
    first, short = load_field_mappings(path)
    assert first.is_required and first.is_key and not first.is_lookup
    assert (short.target_entity, short.is_key) == ("", False)


def test_a_boolean_typo_names_its_row(tmp_path):
    from integration.dynamic_mapping import load_field_mappings
    path = tmp_path / "entity_mapping.csv"
    path.write_text("mapping_id,source_platform,source_entity,source_field,source_field_path,target_platform,"
                    "target_entity,target_field,target_field_type,max_length,is_required,is_key,is_lookup\n"
                    "HCO-001,OneKey,Workplace,workplaceEid,w,Dataverse,account,ts_externalid,string,50,TRUE,TURE,FALSE\n",
                    encoding="utf-8")
    with pytest.raises(ValueError, match="line 2: 'TURE' is not true or false"):
        load_field_mappings(path)


@pytest.mark.parametrize("codes,valid", [
    (["WUK"], True), (["WIT", "WES"], True), (["WFR"], False), (["WIT", "wfr"], False)
])
def test_preflight_only_requires_french_columns_when_syncing_france(codes, valid):
    config = load_mapping_config()
    client = SchemaClient(config, drop={"account": "ts_finess", "contact": "ts_rpps"})
    result = DataverseValidator(client).validate_schema(config, codes)
    assert result.is_valid == valid
    if not valid:
        assert "ts_finess" in result.summary() and "ts_rpps" in result.summary()


@pytest.mark.parametrize("error", [
    "duplicate_mapping_id", "duplicate_mapping", "duplicate_code", "conflicting_label",
    "unsupported_codebase", "invalid_constraint", "invalid_length", "invalid_option",
])
def test_ambiguous_or_invalid_csv_content_is_reported_before_sync(error):
    config = load_mapping_config()
    assert MappingValidator(config).validate_mapping_config().is_valid
    mapping = next(f for f in config.field_mappings if f.target_field == "ts_finess")
    choice = next(v for v in config.value_mappings if config.get_picklist_target(v.mapping_type))
    if error == "duplicate_mapping_id":
        config.field_mappings.append(replace(mapping, target_field="new_field"))
    elif error == "duplicate_mapping":
        config.field_mappings.append(replace(mapping, mapping_id="NEW"))
    elif error == "duplicate_code":
        config.value_mappings.append(replace(choice, mapping_id="NEW"))
    elif error == "conflicting_label":
        config.value_mappings.append(replace(choice, mapping_id="NEW", source_code="NEW", target_label="Other"))
    elif error == "unsupported_codebase":
        mapping.applicable_codebases = frozenset({"WZZ"})
    elif error == "invalid_constraint":
        config.field_constraints[-1].constraint_value = "digits:0"
    elif error == "invalid_length":
        mapping.max_length = -1
    elif error == "invalid_option":
        choice.target_value = "bad"
    result = MappingValidator(config).validate_mapping_config()
    assert error in {issue.error_type for issue in result.errors}


def test_invalid_length_names_its_csv_location(tmp_path):
    from integration.dynamic_mapping import load_field_mappings
    path = tmp_path / "entity_mapping.csv"
    path.write_text("mapping_id,source_platform,source_entity,source_field,source_field_path,target_platform,"
                    "target_entity,target_field,target_field_type,max_length\n"
                    "HCO-001,OneKey,Workplace,workplaceEid,w,Dataverse,account,ts_externalid,string,two\n",
                    encoding="utf-8")
    with pytest.raises(ValueError, match="line 2 max_length"):
        load_field_mappings(path)


def test_disjoint_country_mappings_can_share_a_column():
    config = load_mapping_config()
    mapping = next(f for f in config.field_mappings if f.target_field == "ts_finess")
    config.field_mappings.append(replace(mapping, mapping_id="NEW", applicable_codebases=frozenset({"WES"})))
    assert MappingValidator(config).validate_mapping_config().is_valid
