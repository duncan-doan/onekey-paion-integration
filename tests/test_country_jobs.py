"""CLI jobs use one Dataverse trace and one sync window per country."""

import sys
from types import SimpleNamespace

import pytest

from integration.dynamic_sync import DynamicSyncEngine
from integration.job_trace import JOB_FULL, JOBS
from integration.sync_logger import SyncLogger
from scripts import run_dynamic_sync as dynamic, run_scheduled_sync as scheduled
from scripts._country_jobs import run_country_jobs
from test_dynamic_sync import KnownDataverse, PopulationOneKey


CODES = "wit, WES, WFR, WIT"


@pytest.mark.parametrize("mode", ["--delta", "", "--affiliations-only"])
def test_dynamic_cli_records_countries_separately(monkeypatch, tmp_path, mode, capsys):
    starts = {"WIT": "01", "WES": "02", "WFR": "03"}

    class History(KnownDataverse):
        def whoami(self):
            return {}

        def retrieve_multiple(self, entity_set, **kwargs):
            if entity_set == JOBS and "ts_watermarkto" in kwargs.get("select", []):
                [day] = [d for code, d in starts.items() if f"ts_codebase eq '{code}'" in kwargs["filter"]]
                return [{"ts_jobtype": JOB_FULL, "ts_startedon": f"2026-12-{day}T12:00:00Z"}]
            return []

    db = History()
    client = PopulationOneKey([])
    env = SimpleNamespace(base_url="example", connector_id="1", environment_url="example")
    args = ["run", "--codbase", CODES, "--skip-picklists"]
    if mode:
        args.append(mode)
    if mode == "--delta":
        args.extend(["--date-to", "2026-12-10"])
    monkeypatch.setattr(sys, "argv", args)
    monkeypatch.setattr(dynamic, "setup_logging", lambda **kw: None)
    monkeypatch.setattr(dynamic, "load_env", lambda: None)
    for name in ("OneKeyConfig", "DataverseConfig"):
        monkeypatch.setattr(dynamic, name, SimpleNamespace(from_env=lambda: env))
    monkeypatch.setattr(dynamic, "OneKeySession", lambda cfg: cfg)
    monkeypatch.setattr(dynamic, "OneKeyClient", lambda session: client)
    monkeypatch.setattr(dynamic, "DataverseClient", lambda cfg: db)
    monkeypatch.setattr(dynamic, "DynamicSyncEngine", lambda *args, **kw:
                        DynamicSyncEngine(*args, **kw, sync_logger=SyncLogger(log_dir=tmp_path)))

    assert dynamic.main() == 0
    jobs = [job for table, job in db.created if table == JOBS]
    assert [job["ts_codebase"] for job in jobs] == list(starts)
    assert len({job["ts_jobid"] for job in jobs}) == 3
    assert len(list(tmp_path.glob("sync_*_summary.json"))) == 3
    if mode == "--delta":
        assert [job["ts_watermarkfrom"] for job in jobs] == [
            f"2026-12-{day}T06:00:00Z" for day in starts.values()
        ]
    report = capsys.readouterr().out
    for job in jobs:
        assert job["ts_jobid"] in report


@pytest.mark.parametrize("raises", [False, True])
def test_scheduled_cli_reports_failure_and_continues_to_next_country(monkeypatch, raises, capsys):
    calls = []

    def run(**kwargs):
        calls.append(kwargs["codebases"])
        assert kwargs["retry_limit"] == 7 and kwargs["dry_run"]
        if kwargs["codebases"] == ["WES"] and raises:
            raise RuntimeError("failed to start")
        return {"success": kwargs["codebases"] != ["WES"]}

    monkeypatch.setattr(scheduled, "run_from_env", run)
    monkeypatch.setattr(scheduled, "setup_logging", lambda **kw: None)
    monkeypatch.setattr(sys, "argv", ["run", "--codbase", CODES, "--dry-run", "--retry-limit", "7"])
    assert scheduled.main() == 1
    assert calls == [["WIT"], ["WES"], ["WFR"]]
    assert "SCHEDULED SYNC WFR" in capsys.readouterr().out


@pytest.mark.parametrize("countries,expected", [(" , ", []), ("WFR,abcd", ["WFR"])])
def test_invalid_country_input_cannot_start_a_malformed_job(countries, expected):
    seen = []
    assert run_country_jobs(countries, lambda code: seen.append(code) or 0) == 1
    assert seen == expected
