"""National IDs from OneKey externalKeys (France: FINESS, SIRET, CIP, RPPS) on account and contact."""

import json
import logging

import pytest

from integration import create_transform_engine, load_mapping_config
from onekey.parse import compose_hcp_result, flatten_hco, flatten_hcp

ACCOUNT_ID_COLUMNS = ("ts_finess", "ts_finesslegal", "ts_siret", "ts_cipcode")


@pytest.fixture(scope="module")
def engine():
    return create_transform_engine(load_mapping_config())


def _keys(**values):
    return {f"{code},1": {"number": 1, "typeCode": code, "value": value} for code, value in values.items()}


def _workplace(**keys):
    workplace = {"workplaceEid": "WFRH1", "officialName": "Clinique Une", "statusCode": "3"}
    if keys:
        workplace["externalKeys"] = _keys(**keys)
    return flatten_hco({"codBase": "WFR", "workplace": workplace}, authoritative=True)


def _individual(**keys):
    individual = {"individualEid": "WFRA1", "lastName": "Martin", "statusCode": "3"}
    if keys:
        individual["externalKeys"] = _keys(**keys)
    return flatten_hcp(compose_hcp_result({"codBase": "WFR", "individual": individual}), authoritative=True)


def test_a_french_workplace_writes_each_national_id(engine):
    payload = engine.transform_hco(_workplace(E4="750100125", EF="750712184", E1="26750045200011", E3="2900001"))
    assert {column: payload[column] for column in ACCOUNT_ID_COLUMNS} == {
        "ts_finess": "750100125",
        "ts_finesslegal": "750712184",
        "ts_siret": "26750045200011",
        "ts_cipcode": "2900001",
    }


def test_an_id_onekey_no_longer_sends_is_cleared(engine):
    payload = engine.transform_hco(_workplace(EF="750712184"))
    assert payload["ts_finesslegal"] == "750712184"
    assert [payload[column] for column in ("ts_finess", "ts_siret", "ts_cipcode")] == [None, None, None]


def test_an_individual_writes_its_rpps_and_clears_one_removed(engine):
    assert engine.transform_hcp(_individual(I8="10001234567"))["ts_rpps"] == "10001234567"
    payload = engine.transform_hcp(_individual())
    assert "ts_rpps" in payload and payload["ts_rpps"] is None


def test_a_row_without_the_individual_keeps_the_rpps(engine):
    # Only a row flattened from the whole individual can say the RPPS was removed.
    payload = engine.transform_hcp({"individualEid": "WFRA1", "lastName": "Martin", "codBase": "WFR"})
    assert "ts_rpps" not in payload


@pytest.mark.parametrize("value", ["1" * 25, "123", "1234567890123A", 12345678901234, True, ["bad"]])
def test_invalid_siret_preserves_the_stored_value_and_valid_siblings(engine, value, caplog):
    payload = engine.transform_hco(_workplace(E1=value, E4="010000001"))
    assert "ts_siret" not in payload
    assert payload["ts_finess"] == "010000001"
    assert "WFRH1" in caplog.text
    assert str(value) not in caplog.text


@pytest.mark.parametrize("value", ["A", "0" * 20, "A023bc"])
def test_finess_and_cip_allow_alphanumeric_strings_up_to_twenty(engine, value):
    payload = engine.transform_hco(_workplace(E4=value, EF=value, E3=value))
    assert payload["ts_finess"] == payload["ts_finesslegal"] == payload["ts_cipcode"] == value


@pytest.mark.parametrize("value", ["0" * 21, "A-1", "one two", "", "  "])
def test_invalid_finess_and_cip_are_never_truncated_or_cleared(engine, value):
    payload = engine.transform_hco(_workplace(E4=value, EF=value, E3=value))
    assert not {"ts_finess", "ts_finesslegal", "ts_cipcode"}.intersection(payload)


@pytest.mark.parametrize("keys", [None, [], "bad", {"I8,1": None}, {"I8,1": {"value": {}}}])
def test_malformed_keys_preserve_rpps(engine, keys):
    row = flatten_hcp({"codBase": "WFR", "individual": {
        "individualEid": "WFRI1", "lastName": "Sample", "externalKeys": keys}}, authoritative=True)
    assert "ts_rpps" not in engine.transform_hcp(row)


@pytest.mark.parametrize("value", ["", " ", "1" * 10, "1" * 12, "0" * 10 + "A", 12345678901, "１" * 11])
def test_invalid_rpps_never_replaces_or_clears_a_contact_identifier(engine, value):
    assert "ts_rpps" not in engine.transform_hcp(_individual(I8=value))


@pytest.mark.parametrize("defect", [
    {"value": "123456789", "typeCode": "EF"},
    {"value": "123456789", "number": 2},
    {"value": "123456789", "number": "first"},
    {"value": " "},
])
def test_malformed_entries_cannot_prove_a_removal(engine, defect):
    row = flatten_hco({"codBase": "WFR", "workplace": {
        "workplaceEid": "WFRH1", "externalKeys": {"E4,1": defect, **_keys(E3="001")}}}, authoritative=True)
    payload = engine.transform_hco(row)
    assert payload["ts_cipcode"] == "001"
    assert not {"ts_finess", "ts_finesslegal", "ts_siret"}.intersection(payload)


def test_id_only_detail_cannot_clear_any_identifier(engine):
    row = flatten_hco({"codBase": "WFR", "workplace": {"workplaceEid": "WFRH1"}}, authoritative=True)
    assert not set(ACCOUNT_ID_COLUMNS).intersection(engine.transform_hco(row))


def test_a_thin_search_result_cannot_replace_or_clear_ids(engine):
    row = flatten_hco({"codBase": "WFR", "workplace": {
        "workplaceEid": "WFRH1", "externalKeys": _keys(E4="123456789")}})
    assert not set(ACCOUNT_ID_COLUMNS).intersection(engine.transform_hco(row))


@pytest.mark.parametrize("base", ["WUK", "WDE", "WNL", "WDK", "WNO", "WSE", "WFI", "WIT", "WES", ""])
def test_other_countries_leave_french_columns_untouched(engine, base):
    account = engine.transform_hco({**_workplace(E4="010000001"), "codBase": base})
    assert not set(ACCOUNT_ID_COLUMNS).intersection(account)
    assert "ts_rpps" not in engine.transform_hcp({**_individual(I8="01234567890"), "codBase": base})
    assert "ts_rpps" not in engine.transform_hcp({**_individual(), "codBase": base})


def test_a_record_without_ids_logs_no_missing_field_warning(caplog):
    # A fresh engine: each one warns about a missing field only once.
    fresh = create_transform_engine(load_mapping_config())
    with caplog.at_level(logging.WARNING, logger="integration.transform"):
        fresh.transform_hco(_workplace())
        fresh.transform_hcp(_individual())
    assert "externalKey" not in caplog.text


@pytest.mark.parametrize("codebase", ["WFR", "WIT"])
def test_cached_population_export_applies_country_scope_and_preserves_leading_zeros(tmp_path, codebase):
    from scripts.export_dv_csv import RAW_FILE, build, read_csv

    site, person = codebase + "H1", codebase + "I1"
    records = [
        {"entityType": "WORKPLACE", "workplace": {
            "workplaceEid": site, "officialName": "Site", "externalKeys": _keys(E4="0012A")}},
        {"entityType": "INDIVIDUAL", "individual": {
            "individualEid": person, "lastName": "Sample", "externalKeys": _keys(I8="01234567890")}},
        {"entityType": "ACTIVITY", "activity": {
            "activityEid": codebase + "A1", "workplaceEid": site, "individualEid": person,
            "isMainActivity": True}},
    ]
    path = tmp_path / codebase
    path.mkdir()
    (path / RAW_FILE).write_text(
        "\n".join(json.dumps({**record, "codBase": codebase}) for record in records), encoding="utf-8"
    )
    build(codebase, tmp_path)
    [account] = read_csv(path / "account.csv")
    [contact] = read_csv(path / "contact.csv")
    assert account["ts_finess"] == ("0012A" if codebase == "WFR" else "")
    assert contact["ts_rpps"] == ("01234567890" if codebase == "WFR" else "")


def test_missing_and_nameless_workplace_imports_keep_french_ids(engine):
    from scripts.import_missing_hcos import extract_workplaces
    from scripts.insert_hco_nameless import iter_workplaces
    from test_dynamic_sync import PopulationOneKey

    client = PopulationOneKey([{"codBase": "WFR", "entityType": "WORKPLACE", "workplace": {
        "workplaceEid": "WFRH1", "externalKeys": _keys(E4="001A")}}])
    for read in (extract_workplaces, iter_workplaces):
        [site] = read(client, "WFR")
        assert engine.transform_hco(site)["ts_finess"] == "001A"
