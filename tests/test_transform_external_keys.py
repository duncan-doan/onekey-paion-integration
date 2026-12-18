"""National IDs from OneKey externalKeys (France: FINESS, SIRET, CIP, RPPS) on account and contact."""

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
    return flatten_hco({"codBase": "WFR", "workplace": workplace})


def _individual(**keys):
    individual = {"individualEid": "WFRA1", "lastName": "Martin", "statusCode": "3"}
    if keys:
        individual["externalKeys"] = _keys(**keys)
    return flatten_hcp(compose_hcp_result({"codBase": "WFR", "individual": individual}))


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


def test_an_id_longer_than_its_column_is_cut_to_the_column(engine):
    assert engine.transform_hco(_workplace(E1="1" * 25))["ts_siret"] == "1" * 20


def test_a_record_without_ids_logs_no_missing_field_warning(caplog):
    # A fresh engine: each one warns about a missing field only once.
    fresh = create_transform_engine(load_mapping_config())
    with caplog.at_level(logging.WARNING, logger="integration.transform"):
        fresh.transform_hco(_workplace())
        fresh.transform_hcp(_individual())
    assert "externalKey" not in caplog.text
