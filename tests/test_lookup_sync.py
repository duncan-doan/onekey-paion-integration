"""Lookup-table external ids come from lookup_table_mapping.csv."""

import json

import pytest

from dataverse.exceptions import DataverseHTTPError
from integration import lookup_sync
from integration.dynamic_mapping import LookupTableMapping, load_mapping_config
from integration.lookup_sync import (
    CatalogResolver,
    lookup_row,
    render_external_id,
    sync_lookup_tables,
)
from integration.transform import create_transform_engine
from onekey.parse import flatten_hco


def test_template_builds_full_code():
    assert (
        render_external_id(
            "{codBase}.{list}.{code}",
            cod_base="WUK",
            list_code="TET",
            code="HOS",
        )
        == "WUK.TET.HOS"
    )


def test_lookup_row_ignores_onekey_uid():
    table = LookupTableMapping(
        lookup_id="LK-TET",
        list_code="TET",
        lookup_entity="ts_hcotype_ref",
        entity_set="ts_hcotype_refs",
        key_field="ts_externalid",
        name_field="ts_name",
        external_id_template="{code}|{list}|{codBase}",
        label_field="longLabel",
    )
    row = lookup_row(
        table,
        {
            "uid": "WUK.TET.HOS",
            "externalId": "HOS",
            "longLabel": "Hospital",
        },
        "WUK",
    )
    assert row["ts_externalid"] == "HOS|TET|WUK"
    assert row["ts_longlabel"] == "Hospital"
    assert row["ts_codbase"] == "WUK"
    assert "ts_name" not in row


def test_configured_template_is_codbase_list_code():
    config = load_mapping_config()
    table = config.get_lookup_table("ts_specialty_ref")
    assert table is not None
    assert table.list_code == "SP"
    assert table.external_id_template == "{codBase}.{list}.{code}"
    assert (
        render_external_id(
            table.external_id_template,
            cod_base="WDE",
            list_code=table.list_code,
            code="01",
        )
        == "WDE.SP.01"
    )


def test_wde_row_stores_german_label_and_country_key():
    config = load_mapping_config()
    table = config.get_lookup_table("ts_specialty_ref")
    row = lookup_row(
        table,
        {
            "uid": "WDE.SP.01",
            "externalId": "01",
            "longLabel": "General Medicine",
            "longLocalizedLabel": "Allgemeinmedizin",
        },
        "WDE",
    )
    assert row["ts_externalid"] == "WDE.SP.01"
    assert row["ts_longlabel"] == "General Medicine"
    assert row["ts_longlocalizedlabel"] == "Allgemeinmedizin"
    assert row["ts_codbase"] == "WDE"


@pytest.mark.parametrize("base,language,label", [
    ("WDE", "de", "Abteilung"),
    ("WIT", "it", "Reparto"),
    ("WES", "es", "Departamento"),
    ("WFR", "fr", "Service"),
])
def test_lookup_sync_requests_the_local_language(base, language, label):
    class FakeOneKey:
        def get_code_list(self, cod_base, list_external_id, iso_language="en"):
            assert cod_base == base
            assert list_external_id == "TET"
            assert iso_language == language
            return [
                {
                    "externalId": "ABT",
                    "longLabel": "Department",
                    "longLocalizedLabel": label,
                }
            ]

    summaries = sync_lookup_tables(
        None,
        FakeOneKey(),
        load_mapping_config(),
        [base],
        dry_run=True,
        tables=["LK-TET"],
    )
    assert summaries[0]["errors"] == 0
    assert summaries[0]["csv"] == 1
    assert summaries[0]["insert"] == 1


def test_requested_lists_bundle_supplies_german_codes(tmp_path, monkeypatch):
    from onekey.exceptions import OneKeyNotFoundError

    bundle = {
        "codBase": "WDE",
        "isoLanguage": "de",
        "lists": {
            "SP": {
                "codes": [
                    {
                        "externalId": "01",
                        "longLabel": "General Medicine",
                        "longLocalizedLabel": "Allgemeinmedizin",
                    }
                ]
            }
        },
    }
    (tmp_path / "WDE_requested_lists.json").write_text(
        json.dumps(bundle), encoding="utf-8"
    )
    monkeypatch.setenv("ONEKEY_CODE_DIR", str(tmp_path))

    class MissingApi:
        def get_code_list(self, cod_base, list_external_id, iso_language="en"):
            raise OneKeyNotFoundError("missing", status_code=404)

    from integration.lookup_sync import lookup_row as build_row
    from integration.lookup_sync import sync_lookup_tables as sync_tables

    summaries = sync_tables(
        None,
        MissingApi(),
        load_mapping_config(),
        ["WDE"],
        dry_run=True,
        tables=["LK-SP"],
    )
    assert summaries[0]["errors"] == 0
    assert summaries[0]["csv"] == 1
    table = load_mapping_config().get_lookup_table("ts_specialty_ref")
    row = build_row(
        table,
        bundle["lists"]["SP"]["codes"][0],
        "WDE",
    )
    assert row["ts_longlabel"] == "General Medicine"
    assert row["ts_longlocalizedlabel"] == "Allgemeinmedizin"
    assert row["ts_externalid"] == "WDE.SP.01"


def test_missing_code_api_uses_export(tmp_path, monkeypatch):
    from onekey.exceptions import OneKeyNotFoundError

    export = tmp_path / "WDE_TIT.json"
    export.write_text(
        json.dumps(
            {
                "codes": [
                    {
                        "externalId": "03",
                        "longLabel": "Dr. med.",
                        "longLocalizedLabel": "Dr. med.",
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("ONEKEY_CODE_DIR", str(tmp_path))

    class MissingApi:
        def get_code_list(self, cod_base, list_external_id, iso_language="en"):
            raise OneKeyNotFoundError("missing", status_code=404)

    summaries = sync_lookup_tables(
        None,
        MissingApi(),
        load_mapping_config(),
        ["WDE"],
        dry_run=True,
        tables=["LK-TIT"],
    )
    assert summaries[0]["errors"] == 0
    assert summaries[0]["csv"] == 1


def test_sync_dry_run_uses_template_counts():
    class FakeOneKey:
        def get_code_list(self, cod_base, list_external_id, iso_language="en"):
            assert list_external_id == "TIT"
            assert cod_base == "WUK"
            return [
                {
                    "uid": "NOT-USED",
                    "externalId": "DR",
                    "longLabel": "Doctor",
                }
            ]

    summaries = sync_lookup_tables(
        None,
        FakeOneKey(),
        load_mapping_config(),
        ["WUK"],
        dry_run=True,
        tables=["LK-TIT"],
    )
    assert len(summaries) == 1
    assert summaries[0]["mapping_type"] == "LK-TIT"
    assert summaries[0]["target"] == "ts_title_refs"
    assert summaries[0]["insert"] == 1
    assert summaries[0]["errors"] == 0


def test_contact_title_bind():
    engine = create_transform_engine(load_mapping_config())
    payload = engine.transform_hcp(
        {
            "individualEid": "WUKI1",
            "lastName": "Smith",
            "codBase": "WUK",
            "title": "DR",
        }
    )
    assert (
        payload["ts_Title_ref@odata.bind"]
        == "/ts_title_refs(ts_externalid='WUK.TIT.DR')"
    )


def test_flatten_hco_legal_category():
    row = flatten_hco(
        {
            "codBase": "WUK",
            "workplace": {
                "workplaceEid": "WUKH1",
                "officialName": "Practice",
                "ada": {"CAJ,1": {"listCode": "CAJ", "rank": 1, "code": "PRV"}},
            },
        }
    )
    assert row["legalCategoryCode"] == "PRV"
    assert row["codBase"] == "WUK"


def test_missing_code_is_inserted_then_bound():
    class FakeDataverse:
        def __init__(self):
            self.written = []

        def retrieve_multiple(self, entity_set, select=None, **kwargs):
            return [
                {
                    "ts_externalid": "WDE.TET.ABT",
                    "ts_hcotype_refid": "existing-guid",
                }
            ]

        def upsert_by_field(self, entity_set, match_field, match_value, data):
            self.written.append(data)
            return "new-guid", True

    dv = FakeDataverse()
    resolver = CatalogResolver(dv)
    resolver.preload(load_mapping_config().lookup_tables)
    engine = create_transform_engine(load_mapping_config())
    engine.catalog_resolver = resolver.ensure

    known = engine.transform_hco(
        {
            "workplaceEid": "WDEH1",
            "officialName": "Klinik",
            "codBase": "WDE",
            "typeCode": "ABT",
        }
    )
    assert known["ts_Type_ref@odata.bind"] == "/ts_hcotype_refs(existing-guid)"
    assert dv.written == []

    created = engine.transform_hco(
        {
            "workplaceEid": "WDEH2",
            "officialName": "Praxis",
            "codBase": "WDE",
            "typeCode": "ZZZ",
        }
    )
    assert created["ts_Type_ref@odata.bind"] == "/ts_hcotype_refs(new-guid)"
    assert dv.written[0]["ts_externalid"] == "WDE.TET.ZZZ"
    assert dv.written[0]["ts_longlabel"] == "ZZZ"
    assert dv.written[0]["ts_codbase"] == "WDE"
    assert "ts_name" not in dv.written[0]


def test_a_code_the_preload_missed_keeps_its_label():
    # The stub row's label is the raw code; writing it over an existing row
    # would replace "Hospital" with "HOS".
    class FakeDataverse:
        def __init__(self):
            self.written = []
            self.filters = []

        def retrieve_multiple(self, entity_set, select=None, **kwargs):
            return []  # the preload read nothing

        def find_one(self, entity_set, filter, select=None):
            self.filters.append(filter)
            return {"ts_hcotype_refid": "stored-guid"}

        def upsert_by_field(self, entity_set, match_field, match_value, data):
            self.written.append(data)
            return "new-guid", True

    dv = FakeDataverse()
    resolver = CatalogResolver(dv)
    resolver.preload(load_mapping_config().lookup_tables)
    engine = create_transform_engine(load_mapping_config())
    engine.catalog_resolver = resolver.ensure
    payload = engine.transform_hco(
        {"workplaceEid": "WDEH1", "officialName": "Klinik", "codBase": "WDE", "typeCode": "HOS"}
    )
    assert payload["ts_Type_ref@odata.bind"] == "/ts_hcotype_refs(stored-guid)"
    assert dv.written == []
    assert dv.filters == ["ts_externalid eq 'WDE.TET.HOS'"]



class CatalogDataverse:
    """Catalog tables that fail as told; counts every request."""

    def __init__(self, preload=404, find=None, upsert=None):
        self.preload_status = preload
        self.find_status = find
        self.upsert_status = upsert
        self.requests = []

    def retrieve_multiple(self, entity_set, select=None, **kwargs):
        self.requests.append(("read", entity_set))
        if self.preload_status:
            raise DataverseHTTPError("preload failed", status_code=self.preload_status)
        return []

    def find_one(self, entity_set, filter, select=None):
        self.requests.append(("find", filter))
        if self.find_status:
            raise DataverseHTTPError("find failed", status_code=self.find_status)
        return None

    def upsert_by_field(self, entity_set, match_field, match_value, data):
        self.requests.append(("write", match_value))
        status = self.upsert_status(match_value) if callable(self.upsert_status) else self.upsert_status
        if status:
            raise DataverseHTTPError("write failed", status_code=status)
        return f"guid-{match_value}", True


def _engine_on(dv):
    resolver = CatalogResolver(dv)
    resolver.preload(load_mapping_config().lookup_tables)
    engine = create_transform_engine(load_mapping_config())
    engine.catalog_resolver = resolver.ensure
    return engine


def _hco(n, type_code="HOS"):
    return {"workplaceEid": f"WDEH{n}", "officialName": "Klinik", "codBase": "WDE", "typeCode": type_code}


def test_a_missing_catalog_table_costs_one_request_not_one_per_record():
    # Each record used to ask again: 1,000 accounts made 4,000 failing requests.
    dv = CatalogDataverse(preload=404)
    engine = _engine_on(dv)
    preload = len(dv.requests)
    payloads = [engine.transform_hco(_hco(n)) for n in range(50)]
    assert len(dv.requests) == preload
    assert all("ts_Type_ref@odata.bind" not in payload for payload in payloads)
    assert payloads[0]["name"] == "Klinik"  # the record itself is still written


def test_a_table_the_preload_read_fails_once_then_is_left_alone():
    dv = CatalogDataverse(preload=None, find=404)
    engine = _engine_on(dv)
    preload = len(dv.requests)
    for n in range(20):
        engine.transform_hco(_hco(n))
    assert len(dv.requests) == preload + 1


def test_a_rejected_code_is_not_tried_again_and_other_codes_go_on():
    dv = CatalogDataverse(preload=None, upsert=lambda value: 400 if value.endswith(".BAD") else None)
    engine = _engine_on(dv)
    for type_code in ("BAD", "BAD", "BAD", "NEW"):
        engine.transform_hco(_hco(1, type_code))
    writes = [value for kind, value in dv.requests if kind == "write"]
    assert writes == ["WDE.TET.BAD", "WDE.TET.NEW"]


def test_a_throttled_table_is_tried_again_after_a_pause(monkeypatch):
    now = [1000.0]
    monkeypatch.setattr(lookup_sync.time, "monotonic", lambda: now[0])
    dv = CatalogDataverse(preload=None, upsert=503)
    engine = _engine_on(dv)

    def writes():
        return sum(1 for kind, _ in dv.requests if kind == "write")

    engine.transform_hco(_hco(1, "AAA"))
    engine.transform_hco(_hco(2, "BBB"))
    assert writes() == 1
    now[0] += CatalogResolver.RETRY_AFTER_SECONDS + 1
    engine.transform_hco(_hco(3, "CCC"))
    assert writes() == 2
