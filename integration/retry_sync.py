"""Retry OneKey records listed on ``ts_integrationfailure``.

The scheduled sync runs this before the delta pull. Delta only returns records
that changed inside the watermark window, so an ID that failed and then stays
unchanged is stored here and replayed through the normal transform and upsert
path.

Each original failure row stays the queue item. A retry does not insert a
second queue row. The row is marked Retried while it is in progress, then
Resolved, Pending, or Ignored.
"""

from __future__ import annotations

import logging
import re
from collections import defaultdict
from datetime import datetime, timedelta, timezone

from dataverse.client import chunked, escape_odata
from integration.job_trace import (
    ENTITY_ACCOUNT,
    ENTITY_ADDRESS,
    ENTITY_AFFILIATION,
    ENTITY_CONTACT,
    FAILURES,
    JOB_ADDRESSES,
    JOB_AFFILIATIONS,
    JOB_FULL,
    JOB_HCO,
    JOB_HCP,
    JOB_HIERARCHY,
    MAX_RETRY_ATTEMPTS,
    PHASE_ADDRESSES,
    PHASE_HCO,
    PHASE_HCP,
    PHASE_HCP_ACTIVITY,
    PHASE_HIERARCHY,
    RETRY_IGNORED,
    RETRY_PENDING,
    RETRY_RESOLVED,
    RETRY_RETRIED,
    STATUS_RUNNING,
    TRIGGER_MANUAL,
    classify_failure,
    clip,
)
from integration.dynamic_sync import main_activity_by_individual
from onekey import ACTIVITY, EXACT, WORKPLACE, OneKeyHTTPError, search_field
from onekey.exceptions import OneKeyAPIResponseError
from onekey.parse import compose_hcp_result, flatten_hco

logger = logging.getLogger(__name__)

# Above this many upserted IDs, resolve by reading the pending rows once.
_RESOLVE_SCAN_AT = 1000

# A parent job still Running with no heartbeat for this long was killed (timeout,
# crash) and will never finish. A live job refreshes its heartbeat at least every
# HEARTBEAT_EVERY_SECONDS (5 min) while it sends requests, so an hour is ample.
STALE_JOB_AFTER = timedelta(hours=1)

# A row left Retried this long was claimed by a run that stopped (killed,
# timed out) before recording the outcome; the next run takes it back.
CLAIM_EXPIRES_AFTER = timedelta(hours=2)

# OneKey IDs start with their codebase: WUKE00001259, WDEH02963729, WFRH00453901.
_CODEBASE_PREFIX = re.compile(r"W[A-Z]{2}")

# Marks a cache miss, since a OneKey record that was not found is cached as None.
_NOT_FETCHED = object()

# Account, address, hierarchy, HCO affiliation, contact, then activity affiliation.
PHASE_STEPS = (
    ("accounts", PHASE_HCO, ENTITY_ACCOUNT),
    ("addresses", PHASE_ADDRESSES, ENTITY_ADDRESS),
    ("hierarchy", PHASE_HIERARCHY, ENTITY_ACCOUNT),
    ("affiliations", PHASE_HCO, ENTITY_AFFILIATION),
    ("contacts", PHASE_HCP, ENTITY_CONTACT),
    ("activity_affiliations", PHASE_HCP_ACTIVITY, ENTITY_AFFILIATION),
)


def pending_filter(
    *,
    codebase: str | None = None,
    job_id: str | None = None,
    source_ids: list[str] | None = None,
    steps: list[str] | None = None,
    max_attempts: int = MAX_RETRY_ATTEMPTS,
    now: datetime | None = None,
) -> str:
    """OData filter for retryable failures whose parent job is not running.

    ``steps`` keeps only the rows of those PHASE_STEPS names (``contacts``,
    ``hierarchy``…), so a limit counts rows of those steps alone.

    A killed job is marked Abandoned only when its own run takes over (see
    scheduled_sync), so a parent stuck at Running with a heartbeat older
    than STALE_JOB_AFTER counts as finished; otherwise its failures would
    never be retried. Likewise a row left Retried for
    CLAIM_EXPIRES_AFTER belongs to a retry run that stopped, and is selected
    again.
    """
    now = now or datetime.now(timezone.utc)
    stale = now - STALE_JOB_AFTER
    expired = now - CLAIM_EXPIRES_AFTER
    parts = [
        f"(ts_retrystatus eq {RETRY_PENDING} or (ts_retrystatus eq {RETRY_RETRIED}"
        f" and modifiedon lt {expired.strftime('%Y-%m-%dT%H:%M:%SZ')}))",
        "ts_isretryable eq true",
        f"ts_attemptcount lt {int(max_attempts)}",
        f"(ts_IntegrationJob/ts_status ne {STATUS_RUNNING}"
        f" or ts_IntegrationJob/ts_lastheartbeat lt {stale.strftime('%Y-%m-%dT%H:%M:%SZ')})",
    ]
    if codebase:
        # The OneKey ID carries the country (WDEH…); the job's ts_codebase only
        # decides for an ID without one, since an older multi-country job
        # stored "WUK,WDE" or just the first code. Matching a job's codebase
        # alone would hand WUK the WDE rows of such a job, and those oldest
        # rows could fill the whole $top page every night.
        code = escape_odata(codebase.strip().upper())
        parts.append(
            f"(startswith(ts_sourceid,'{code}')"
            f" or (ts_IntegrationJob/ts_codebase eq '{code}'"
            " and not startswith(ts_sourceid,'W')))"
        )
    if job_id:
        parts.append(f"ts_IntegrationJob/ts_jobid eq '{escape_odata(job_id)}'")
    if source_ids:
        quoted = " or ".join(
            f"ts_sourceid eq '{escape_odata(source_id)}'"
            for source_id in source_ids
            if source_id
        )
        if quoted:
            parts.append(f"({quoted})")
    if steps:
        pairs = " or ".join(
            f"(ts_phase eq {phase} and ts_entitytype eq {entity})"
            for name, phase, entity in PHASE_STEPS
            if name in steps
        )
        # An unknown step name matches nothing rather than everything.
        parts.append(f"({pairs})" if pairs else "ts_phase eq -1")
    return " and ".join(parts)


def fetch_pending_failures(
    dataverse,
    *,
    codebase: str | None = None,
    job_id: str | None = None,
    source_ids: list[str] | None = None,
    steps: list[str] | None = None,
    limit: int = 100,
) -> list[dict]:
    """Return normalized pending failure rows, oldest first (``steps``: see pending_filter)."""
    rows = dataverse.retrieve_multiple(
        FAILURES,
        select=[
            "ts_integrationfailureid",
            "ts_sourceid",
            "ts_externalid",
            "ts_phase",
            "ts_entitytype",
            "ts_attemptcount",
            "ts_errormessage",
            "ts_isretryable",
            "ts_retrystatus",
        ],
        filter=pending_filter(
            codebase=codebase, job_id=job_id, source_ids=source_ids, steps=steps
        ),
        order_by="ts_occurredon asc",
        expand=(
            "ts_IntegrationJob($select=ts_integrationjobid,ts_jobid,"
            "ts_codebase,ts_status)"
        ),
        # Without $top the first page holds up to 5,000 expanded rows.
        top=limit,
        max_records=limit,
    )
    normalized = [_normalize_failure(row) for row in rows if row.get("ts_sourceid")]
    if codebase:
        # A WDE ID under a "WUK" job matches the filter twice; it is WDE's.
        wanted = codebase.strip().upper()
        normalized = [row for row in normalized if row["codebase"] == wanted]
    return normalized


def retry_pending_failures(
    engine,
    *,
    codebase: str | None = None,
    job_id: str | None = None,
    source_ids: list[str] | None = None,
    limit: int = 100,
    dry_run: bool = False,
    trigger: int = TRIGGER_MANUAL,
    rows: list[dict] | None = None,
) -> dict:
    """Claim pending failures, replay them, and update each queue row.

    ``rows`` skips the Dataverse query. Tests pass already-normalized rows.
    """
    pending = rows if rows is not None else fetch_pending_failures(
        engine.dataverse,
        codebase=codebase,
        job_id=job_id,
        source_ids=source_ids,
        limit=limit,
    )
    summary = {
        "success": True,
        "selected": len(pending),
        "resolved": 0,
        "pending": 0,
        "ignored": 0,
        "jobs": [],
        "errors": [],
    }
    # A row still Retried was claimed by a run that stopped before recording
    # the outcome. Count that run as an attempt, so a record that keeps
    # stopping the worker ends up Ignored instead of being reclaimed forever.
    expired = [row for row in pending if row.get("claim_expired")]
    for row in expired:
        row["attempt"] += 1
    exhausted = [row for row in expired if row["attempt"] >= MAX_RETRY_ATTEMPTS]
    if expired:
        logger.warning(
            "Recovered %d expired retry claim(s); %d reached the attempt limit",
            len(expired),
            len(exhausted),
        )
    if exhausted:
        if not dry_run:
            written = _update_failures(
                engine.dataverse,
                [
                    (
                        row["id"],
                        _failure_payload(
                            RETRY_IGNORED,
                            attempt=row["attempt"],
                            message="Retry run stopped before recording the outcome "
                            f"{MAX_RETRY_ATTEMPTS} times",
                        ),
                    )
                    for row in exhausted
                ],
            )
            summary["ignored"] += len(written)
        exhausted_ids = {row["id"] for row in exhausted}
        pending = [row for row in pending if row["id"] not in exhausted_ids]

    if not pending:
        logger.info("No pending retryable integration failures")
        return summary

    grouped: dict[tuple[str, str], list[dict]] = defaultdict(list)
    for row in pending:
        grouped[(row["parent_job_id"], row["codebase"])].append(row)

    # Retry steps widen the engine's contracted allowlists and change tracer
    # settings. Restore both, so a sync that reuses this engine (the delta after
    # the retry) is not filtered by the handful of retried IDs.
    tracer = engine.tracer
    saved_tracer = (tracer.persist_failures, tracer.trigger, tracer.retry_of_job_id)
    saved_workplaces = set(engine._contracted_workplace_eids)
    saved_individuals = set(engine._contracted_individual_eids)
    tracer.persist_failures = False
    engine._retry_onekey_cache = {}
    try:
        for (parent_job_id, group_code), group_rows in grouped.items():
            job_summary = _retry_group(
                engine,
                parent_job_id=parent_job_id,
                codebase=group_code,
                rows=group_rows,
                dry_run=dry_run,
                trigger=trigger,
            )
            summary["resolved"] += job_summary["resolved"]
            summary["pending"] += job_summary["pending"]
            summary["ignored"] += job_summary["ignored"]
            if job_summary.get("job_id"):
                summary["jobs"].append(job_summary["job_id"])
            summary["errors"].extend(job_summary.get("errors") or [])
            if not job_summary["success"]:
                summary["success"] = False
    finally:
        tracer.persist_failures, tracer.trigger, tracer.retry_of_job_id = saved_tracer
        engine._contracted_workplace_eids.clear()
        engine._contracted_workplace_eids.update(saved_workplaces)
        engine._contracted_individual_eids.clear()
        engine._contracted_individual_eids.update(saved_individuals)
        engine._retry_onekey_cache = None
    return summary


def resolve_pending_for_ids(
    dataverse,
    source_ids: set[str] | list[str],
    exclude_job_guid: str | None = None,
    *,
    succeeded_records: set[tuple[int, int, str, str]] | None = None,
    failed_records: list[dict] | None = None,
) -> int:
    """Mark pending failures Resolved when a later sync upserts those IDs.

    ``exclude_job_guid`` is the job that produced ``source_ids``. Its own failure
    rows share source IDs with its successes (a workplace's account upserts
    while its address or parent link fails), so they stay Pending.

    A delta's IDs are looked up 20 at a time. A full sync upserts far more IDs
    than there are pending rows, so above _RESOLVE_SCAN_AT the pending rows
    are read once and matched here.

    Scheduled jobs supply ``succeeded_records`` so only the same phase,
    entity, source and external key can resolve a failure. A successful
    account write cannot resolve an address or affiliation failure.
    """
    ids = sorted({str(source_id) for source_id in source_ids if source_id})
    if not ids:
        return 0
    select = ["ts_integrationfailureid", "ts_sourceid", "_ts_integrationjob_value"]
    if succeeded_records is not None:
        select.extend(["ts_phase", "ts_entitytype", "ts_externalid"])
    if len(ids) > _RESOLVE_SCAN_AT:
        wanted = set(ids)
        # Only the codebases these IDs belong to: every OneKey ID starts with
        # its codebase, and other countries' pending rows are not needed.
        prefixes = " or ".join(
            f"startswith(ts_sourceid,'{escape_odata(prefix)}')" for prefix in sorted({i[:3] for i in ids})
        )
        rows = [
            row
            for row in dataverse.retrieve_multiple(
                FAILURES, select=select, filter=f"ts_retrystatus eq {RETRY_PENDING} and ({prefixes})"
            )
            if row.get("ts_sourceid") in wanted
        ]
    else:
        rows = []
        for start in range(0, len(ids), 20):
            chunk = ids[start:start + 20]
            quoted = " or ".join(
                f"ts_sourceid eq '{escape_odata(source_id)}'" for source_id in chunk
            )
            # No $top: one source ID can have several pending rows.
            rows.extend(
                dataverse.retrieve_multiple(
                    FAILURES,
                    select=select,
                    filter=f"ts_retrystatus eq {RETRY_PENDING} and ({quoted})",
                )
            )
    if exclude_job_guid:
        current = exclude_job_guid.lower()
        rows = [
            row
            for row in rows
            if str(row.get("_ts_integrationjob_value") or "").lower() != current
        ]
    if succeeded_records is not None:
        successes = defaultdict(set)
        failures = defaultdict(set)
        for phase, entity, source, external in succeeded_records:
            successes[(phase, entity, source)].add(external)
        for failure in failed_records or []:
            failures[(failure.get("phase"), failure.get("entity"), failure.get("source_id"))].add(
                failure.get("external_id") or ""
            )

        def resolved_by_record(row):
            key = (row.get("ts_phase"), row.get("ts_entitytype"), row.get("ts_sourceid"))
            external = row.get("ts_externalid") or ""
            matched = successes.get(key, set())
            failed = failures.get(key, set())
            if failed and (not external or "" in failed or external in failed):
                return False
            return bool(matched) and (not external or external in matched)

        rows = [row for row in rows if resolved_by_record(row)]
    # A row that cannot be updated stays Pending for the next retry run.
    resolved = len(
        _update_failures(
            dataverse,
            [(row["ts_integrationfailureid"], _failure_payload(RETRY_RESOLVED)) for row in rows],
        )
    )
    if resolved:
        logger.info("Resolved %d pending failure(s) from the sync upsert", resolved)
    return resolved


def _retry_group(
    engine,
    *,
    parent_job_id: str,
    codebase: str,
    rows: list[dict],
    dry_run: bool,
    trigger: int,
) -> dict:
    present = {
        name
        for name, phase, entity in PHASE_STEPS
        if any(row["phase"] == phase and row["entity"] == entity for row in rows)
    }
    result = _empty_retry_result(codebase)
    handled = {(phase, entity) for _, phase, entity in PHASE_STEPS}
    unhandled = [row for row in rows if (row["phase"], row["entity"]) not in handled]
    if unhandled:
        # No step replays these. Left Pending they would be selected again on
        # every run, oldest first, and could fill the codebase's daily limit.
        logger.warning(
            "%s %d failure row(s) for job %s with no retry handler",
            "Would ignore" if dry_run else "Ignoring",
            len(unhandled),
            parent_job_id,
        )
        if not dry_run:
            result["ignored"] += len(
                _update_failures(
                    engine.dataverse,
                    [(row["id"], _failure_payload(RETRY_IGNORED)) for row in unhandled],
                )
            )
    if not present:
        return result
    if dry_run:
        logger.info(
            "DRY RUN retry %d failure(s) for job %s (%s): %s",
            len(rows),
            parent_job_id,
            codebase,
            ", ".join(sorted(present)),
        )
        return result

    engine.tracer.trigger = trigger
    engine.tracer.retry_of_job_id = parent_job_id or None
    engine.tracer.retry = True
    engine._begin_job(_job_type(present), [codebase], dry_run=False)
    aborted = False
    try:
        for name, phase, entity in PHASE_STEPS:
            matched = [
                row for row in rows
                if row["phase"] == phase and row["entity"] == entity
            ]
            if not matched:
                continue
            _retry_step(engine, name, codebase, matched, result)
        # A row that failed again stays Pending for the next retry, or is
        # Ignored after its last attempt: an outcome, not a failed run. Only an
        # error that stopped a step fails the run, and its queue message.
        if result["errors"]:
            result["success"] = False
        if result["pending"] or result["ignored"]:
            logger.info(
                "Retry of job %s: resolved=%d pending=%d ignored=%d",
                parent_job_id,
                result["resolved"],
                result["pending"],
                result["ignored"],
            )
        engine._checkpoint(result)
    except Exception as exc:
        result["success"] = False
        result["errors"].append(str(exc))
        logger.exception("Retry failed for parent job %s", parent_job_id)
    except BaseException:
        # Ctrl-C or SystemExit: the retry did not finish.
        aborted = True
        result["success"] = False
        raise
    finally:
        engine._finish_job(result, aborted=aborted)
        engine.tracer.retry = False
        result["job_id"] = engine.tracer.job_id
    return result


def _retry_step(engine, name: str, codebase: str, rows: list[dict], result: dict) -> None:
    dataverse = engine.dataverse
    claimed: list[dict] = []
    finalized: set[str] = set()
    started = False
    try:
        # Claim every row (Retried) before replaying; if any row cannot be
        # claimed, release the others and skip the replay.
        # An expired claim's lost attempt is saved now, in case this run stops too.
        claimed_ids = _update_failures(
            dataverse,
            [
                (
                    row["id"],
                    _failure_payload(
                        RETRY_RETRIED,
                        attempt=row["attempt"] if row.get("claim_expired") else None,
                    ),
                )
                for row in rows
            ],
        )
        claimed = [row for row in rows if row["id"] in claimed_ids]
        if len(claimed) < len(rows):
            raise _BookkeepingError(
                f"could not claim {len(rows) - len(claimed)} of {len(rows)} failure row(s)"
            )
        engine.tracer.recent_failures.clear()
        engine._last_step_stats = None
        started = True
        issues = _execute_step(engine, name, codebase, rows)
        _apply_step_stats(engine, name, result)
        failed = [*engine.tracer.recent_failures, *issues]
        if name == "contacts":
            confirmed = {
                source for phase, entity, source, _ in engine.succeeded_records
                if phase == PHASE_HCP and entity == ENTITY_CONTACT
            }
            for row in claimed:
                if row["source_id"] not in confirmed and not _matching_failure(row, failed):
                    failed.append(_retry_issue(row["source_id"], "Contact update was not confirmed"))
        outcomes = [(row, _outcome(row, _matching_failure(row, failed))) for row in claimed]
        written = _update_failures(
            dataverse,
            [
                (
                    row["id"],
                    _failure_payload(
                        outcome["status"],
                        attempt=outcome["attempt"],
                        message=outcome["message"],
                    ),
                )
                for row, outcome in outcomes
            ],
        )
        for row, outcome in outcomes:
            if row["id"] in written:
                finalized.add(row["id"])
                result[outcome["bucket"]] += 1
        if len(finalized) < len(outcomes):
            raise _BookkeepingError(
                f"could not record the outcome of {len(outcomes) - len(finalized)} failure row(s)"
            )
    except Exception as exc:
        result["errors"].append(f"{name}: {exc}")
        result["success"] = False
        logger.exception("Retry step %s failed for %s", name, codebase)
        # Rows not finalized: release the claim if the replay never started or
        # the step stopped on an outage (OneKey or Dataverse unavailable, the
        # outcome not recorded); otherwise count a failed attempt. An outage
        # used to spend attempts until good rows were Ignored.
        transient = _transient(exc)
        updates: list[tuple[str, dict]] = []
        buckets: dict[str, str] = {}
        for row in claimed:
            if row["id"] in finalized:
                continue
            if not started or transient:
                updates.append(
                    (row["id"], _failure_payload(RETRY_PENDING, attempt=row["attempt"]))
                )
                if started:
                    buckets[row["id"]] = "pending"
                continue
            attempt = row["attempt"] + 1
            status = RETRY_IGNORED if attempt >= MAX_RETRY_ATTEMPTS else RETRY_PENDING
            updates.append(
                (row["id"], _failure_payload(status, attempt=attempt, message=str(exc)))
            )
            buckets[row["id"]] = "ignored" if status == RETRY_IGNORED else "pending"
        for record_id in _update_failures(dataverse, updates):
            if record_id in buckets:
                result[buckets[record_id]] += 1


class _BookkeepingError(RuntimeError):
    """Failure rows could not be claimed or updated: Dataverse, not the rows."""


def _transient(exc: BaseException) -> bool:
    """True for an outage rather than something the rows did."""
    if isinstance(exc, _BookkeepingError):
        return True
    if isinstance(exc, OneKeyHTTPError):
        return exc.status_code is None or exc.status_code == 429 or exc.status_code >= 500
    return classify_failure(exc, None, None)[1]


def _retry_issue(source_id: str, message: str, *, retryable: bool = True) -> dict:
    """Outcome for a single source that cannot safely be replayed in this batch."""
    return {"source_id": source_id, "message": message, "retryable": retryable}


def _not_found(source_id: str) -> dict:
    return _retry_issue(source_id, "OneKey record was not found", retryable=False)


def _execute_step(engine, name: str, codebase: str, rows: list[dict]) -> list[dict]:
    if name == "accounts":
        flats, issues = _workplaces(engine, codebase, rows)
        if flats:
            stats, _, _ = engine._sync_hcos(codebase, flattened=flats)
            engine._last_step_stats = ("accounts", stats)
        return issues
    if name == "addresses":
        flats, issues = _workplaces(engine, codebase, rows)
        if flats:
            engine._last_step_stats = (
                "addresses",
                engine._sync_addresses(flats),
            )
        return issues
    if name == "hierarchy":
        flats, issues = _workplaces(engine, codebase, rows)
        if flats:
            allow = set()
            for flat in flats:
                if flat.get("workplaceEid"):
                    allow.add(str(flat["workplaceEid"]))
                if flat.get("parentWorkplaceEid"):
                    allow.add(str(flat["parentWorkplaceEid"]))
            # Keep a parent missing from Dataverse: the phase reports it, and
            # dropping it here would let the row be marked Resolved unlinked.
            allow -= engine._retired_account_eids
            engine._last_step_stats = (
                "hierarchy",
                engine._sync_hierarchy(flats, allowed_workplace_eids=allow),
            )
        return issues
    if name == "affiliations":
        raws, issues = _raw_workplaces(engine, codebase, rows)
        if raws:
            # As for hierarchy: only retirement removes an end, so a missing
            # account is still reported as not found.
            allow = _relation_allow_set(raws) - engine._retired_account_eids
            engine._contracted_workplace_eids |= allow
            engine._last_step_stats = (
                "affiliations",
                engine._sync_hco_relations(raws, allowed_workplace_eids=allow),
            )
        return issues
    if name == "contacts":
        composed, issues, update_only = _composed_hcps(engine, codebase, rows)
        if composed:
            engine._last_step_stats = (
                "contacts",
                engine._sync_hcps(codebase, composed=composed, update_only=update_only),
            )
        return issues
    if name == "activity_affiliations":
        packets, issues = _activities(engine, codebase, rows)
        if packets:
            engine._last_step_stats = (
                "activity_affiliations",
                engine._sync_activity_affiliations(packets),
            )
        return issues
    return []


def _apply_step_stats(engine, name: str, result: dict) -> None:
    stored = getattr(engine, "_last_step_stats", None)
    engine._last_step_stats = None
    if not stored or stored[0] != name:
        return
    key, stats = stored
    if not isinstance(stats, dict):
        return
    if key == "hierarchy":
        for field, value in stats.items():
            if field in result["hierarchy"]:
                result["hierarchy"][field] += int(value or 0)
        return
    if key in result:
        for field in ("processed", "created", "updated", "failed"):
            result[key][field] += int(stats.get(field) or 0)


def _get_by_id(engine, eid: str, entity_type: str, codebase: str) -> dict | None:
    """OneKey record by ID, fetched at most once per retry run.

    By-ID reads count against the OneKey subscription, and one failed workplace
    is often retried in several steps (account, address, hierarchy, relations),
    while many HCPs share a main workplace.
    """
    cache = getattr(engine, "_retry_onekey_cache", None)
    key = (entity_type, eid, codebase)
    if cache is not None:
        cached = cache.get(key, _NOT_FETCHED)
        if cached is not _NOT_FETCHED:
            return cached
    record = engine.onekey.get_by_id(eid, entity_type, cod_base=codebase)
    if cache is not None:
        cache[key] = record
    return record


def _detail(record: dict | None, codebase: str, entity: str) -> dict:
    """Reject inconsistent country or contract information, including on nested entities."""
    if not isinstance(record, dict):
        return {}
    detail = record.get(entity)
    if not isinstance(detail, dict):
        return {}
    for part in (record, detail):
        if part.get("isInContract") is False or (part.get("codBase") or codebase) != codebase:
            return {}
    return detail


def _workplaces(engine, codebase: str, rows: list[dict]) -> tuple[list[dict], list[dict]]:
    raws, issues = _raw_workplaces(engine, codebase, rows)
    return [flatten_hco(raw, authoritative=True) for raw in raws], issues


def _raw_workplaces(engine, codebase: str, rows: list[dict]) -> tuple[list[dict], list[dict]]:
    raws = []
    issues = []
    ids = list(dict.fromkeys(row["source_id"] for row in rows))
    engine._lookup_accounts_bulk(ids)
    for source_id in ids:
        if source_id in engine._retired_account_eids:
            issues.append(_retry_issue(source_id, "Account was retired from the contract", retryable=False))
            continue
        raw = _get_by_id(engine, source_id, WORKPLACE, codebase)
        if not raw:
            issues.append(_not_found(source_id))
        elif _detail(raw, codebase, "workplace").get("workplaceEid") != source_id:
            issues.append(_retry_issue(source_id, "Missing or inconsistent workplace detail"))
        else:
            raws.append(raw)
    return raws, issues


def _no_contact_to_update(engine, eid: str, matches: list[dict]) -> dict:
    """Retry only while one of the workplaces could still become an account."""
    workplaces = {match["activity"].get("workplaceEid") for match in matches}
    if workplaces <= engine._retired_account_eids:
        return _retry_issue(
            eid, "No contact to update: its workplaces were retired from the contract", retryable=False
        )
    return _retry_issue(eid, "No contact to update until its workplace account exists")


def _relation_allow_set(raws: list[dict]) -> set[str]:
    """Both ends of each relation already present on the workplace packet."""
    allow = set()
    for raw in raws:
        workplace = raw.get("workplace") or {}
        owner = workplace.get("workplaceEid") or raw.get("onekeyEid")
        if owner:
            allow.add(str(owner))
        for relation in workplace.get("relations") or []:
            related = relation.get("onekeyEid")
            if related:
                allow.add(str(related))
    return allow


def _composed_hcps(engine, codebase: str, rows: list[dict]) -> tuple[list[dict], list[dict], set[str]]:
    """Read contacts via their activities. Check workplace membership once for the batch."""
    ids = list(dict.fromkeys(row["source_id"] for row in rows))
    existing = engine._lookup_contacts_bulk(ids)
    candidates: dict[str, list[dict]] = {}
    issues: list[dict] = []
    workplaces: set[str] = set()
    for eid in ids:
        if eid in engine._retired_contact_eids:
            issues.append(_retry_issue(eid, "Contact was retired from the contract", retryable=False))
            continue
        try:
            matches = engine.onekey.search(
                ACTIVITY, [search_field("activity.individualEid", eid, EXACT)],
                cod_base=codebase, result_size=20, is_in_contract=True, require_complete=True,
            )
        except OneKeyAPIResponseError as exc:
            if exc.status != "TRUNCATED":
                raise
            issues.append(_retry_issue(eid, "Incomplete activity search"))
            continue
        if not matches:
            issues.append(_not_found(eid))
            continue
        valid = []
        for match in matches:
            activity = _detail(match, codebase, "activity")
            workplace = activity.get("workplaceEid")
            if (activity.get("individualEid") == eid and isinstance(workplace, str) and workplace
                    and isinstance(activity.get("activityEid"), str) and activity["activityEid"]):
                valid.append(match)
                workplaces.add(workplace)
        if not valid:
            issues.append(_retry_issue(eid, "No matching activity in the contract"))
            continue
        candidates[eid] = valid

    contracted = engine._eligible_accounts(workplaces) if workplaces else set()
    composed = []
    update_only: set[str] = set()
    for eid, matches in candidates.items():
        eligible = [m for m in matches if m["activity"].get("workplaceEid") in contracted]
        placing = main_activity_by_individual(eligible, active=engine._active_activity).get(eid)
        if not eligible and eid not in existing:
            # Update only, and no contact to update: the sync would skip it.
            issues.append(_no_contact_to_update(engine, eid, matches))
            continue
        chosen = placing or main_activity_by_individual(matches)[eid]
        activity = chosen["activity"]
        activity_eid = activity["activityEid"]
        workplace_eid = activity["workplaceEid"]
        record = _get_by_id(engine, activity_eid, ACTIVITY, codebase)
        individual = _detail(record, codebase, "individual")
        full = _detail(record, codebase, "activity")
        surname = individual.get("lastName")
        if (
            full.get("activityEid") != activity_eid
            or full.get("individualEid") != eid or individual.get("individualEid") != eid
            or full.get("workplaceEid") != workplace_eid
            or not isinstance(surname, str) or not surname.strip()
            or engine._active_activity(activity) != engine._active_activity(full)
        ):
            issues.append(_retry_issue(eid, "Missing or inconsistent activity detail"))
            continue

        person = {
            "individual": individual,
            "codBase": codebase,
            "country": record.get("country"),
            "isPrivacyLaw": (individual["isPrivacyLaw"] if individual.get("isPrivacyLaw") is not None
                             else record.get("isPrivacyLaw")),
        }
        if not eligible:
            update_only.add(eid)
        if not placing:
            composed.append(compose_hcp_result(person))
            continue
        workplace = _get_by_id(engine, workplace_eid, WORKPLACE, codebase)
        if _detail(workplace, codebase, "workplace").get("workplaceEid") != workplace_eid:
            issues.append(_retry_issue(eid, "Missing or inconsistent workplace detail"))
            continue
        composed.append(compose_hcp_result(person, record, workplace))
    return composed, issues, update_only


def _activities(engine, codebase: str, rows: list[dict]) -> tuple[list[dict], list[dict]]:
    packets = []
    issues = []
    for source_id in dict.fromkeys(row["source_id"] for row in rows):
        raw = _get_by_id(engine, source_id, ACTIVITY, codebase)
        activity = _detail(raw, codebase, "activity")
        if not raw:
            issues.append(_not_found(source_id))
        elif (activity.get("activityEid") != source_id
              or not isinstance(activity.get("workplaceEid"), str)
              or not isinstance(activity.get("individualEid"), str)):
            issues.append(_retry_issue(source_id, "Missing or inconsistent activity detail"))
        else:
            packets.append(raw)
    workplaces = engine._eligible_accounts({p["activity"].get("workplaceEid") for p in packets})
    contacts = engine._eligible_contacts({p["activity"].get("individualEid") for p in packets})
    engine._contracted_workplace_eids.update(workplaces)
    engine._contracted_individual_eids.update(contacts)
    eligible = []
    for packet in packets:
        activity = packet["activity"]
        if activity.get("workplaceEid") in workplaces and activity.get("individualEid") in contacts:
            eligible.append(packet)
        else:
            retired = (activity["workplaceEid"] in engine._retired_account_eids
                       or activity["individualEid"] in engine._retired_contact_eids)
            reason = "Activity endpoint retired from contract" if retired else "Account or contact not found"
            issues.append(_retry_issue(activity["activityEid"], reason, retryable=not retired))
    return eligible, issues


def _matching_failure(row: dict, failures: list[dict]) -> dict | None:
    source_id = row["source_id"]
    for failure in failures:
        if failure.get("source_id") == source_id:
            return failure
        external = failure.get("external_id") or ""
        if source_id and source_id in {part.strip() for part in external.split("-")}:
            return failure
    return None


def _outcome(row: dict, failure: dict | None) -> dict:
    if failure is None:
        return {
            "status": RETRY_RESOLVED,
            "attempt": row["attempt"],
            "message": None,
            "bucket": "resolved",
        }
    attempt = row["attempt"] + 1
    if failure.get("retryable") and attempt < MAX_RETRY_ATTEMPTS:
        status = RETRY_PENDING
        bucket = "pending"
    else:
        status = RETRY_IGNORED
        bucket = "ignored"
    return {
        "status": status,
        "attempt": attempt,
        "message": failure.get("message"),
        "bucket": bucket,
    }


def _failure_payload(
    status: int,
    attempt: int | None = None,
    message: str | None = None,
) -> dict:
    payload = {"ts_retrystatus": int(status)}
    if attempt is not None:
        payload["ts_attemptcount"] = int(attempt)
    if message:
        payload["ts_errormessage"] = clip(message, 2000)
    return payload


def _update_failures(dataverse, updates: list[tuple[str, dict]]) -> set[str]:
    """Write per-row payloads to ts_integrationfailure; return the ids written.

    One UpdateMultiple per batch, each row keeping its own values. UpdateMultiple
    is all-or-nothing, so a rejected batch is retried row by row. A row that
    still fails is logged and left unchanged; like the other trace writes, this
    never raises into the sync.
    """
    update_multiple = getattr(dataverse, "update_multiple", None)
    batch_size = getattr(getattr(dataverse, "config", None), "bulk_batch_size", None) or 100
    written: set[str] = set()
    for batch in chunked(updates, batch_size):
        if update_multiple is not None:
            try:
                update_multiple(
                    FAILURES,
                    [
                        {"ts_integrationfailureid": record_id, **payload}
                        for record_id, payload in batch
                    ],
                    logical_name="ts_integrationfailure",
                )
                written.update(record_id for record_id, _ in batch)
                continue
            except Exception as exc:
                if getattr(exc, "status_code", None) in {401, 403, 429, 500, 502, 503, 504}:
                    logger.warning("Could not update failure rows; stopping after service error: %s", exc)
                    return written
                logger.warning(
                    "UpdateMultiple failed for %d failure row(s) (%s); updating one by one",
                    len(batch),
                    exc,
                )
        for record_id, payload in batch:
            try:
                dataverse.update(FAILURES, record_id, payload)
                written.add(record_id)
            except Exception:
                logger.warning(
                    "Could not update integration failure %s", record_id, exc_info=True
                )
    return written


def _normalize_failure(row: dict) -> dict:
    parent = row.get("ts_IntegrationJob") or {}
    source_id = str(row.get("ts_sourceid") or "")
    # Prefer the codebase in the OneKey ID: a job over several codebases stores
    # them all ("WUK,WDE"), or only the first when they do not fit.
    prefix = source_id[:3].upper()
    codes = [
        code.strip().upper()
        for code in str(parent.get("ts_codebase") or "").split(",")
        if code.strip()
    ]
    codebase = prefix if _CODEBASE_PREFIX.fullmatch(prefix) else (codes[0] if codes else prefix)
    return {
        "id": row.get("ts_integrationfailureid"),
        "source_id": source_id,
        "external_id": row.get("ts_externalid") or "",
        "phase": row.get("ts_phase"),
        "entity": row.get("ts_entitytype"),
        "attempt": int(row.get("ts_attemptcount") or 1),
        "parent_job_id": parent.get("ts_jobid") or "",
        "parent_guid": parent.get("ts_integrationjobid")
        or row.get("_ts_integrationjob_value"),
        "codebase": codebase,
        # Still Retried: the run that claimed it stopped before the outcome.
        "claim_expired": row.get("ts_retrystatus") == RETRY_RETRIED,
    }


def _job_type(steps: set[str]) -> int:
    if steps == {"accounts"}:
        return JOB_HCO
    if steps == {"addresses"}:
        return JOB_ADDRESSES
    if steps == {"hierarchy"}:
        return JOB_HIERARCHY
    if steps == {"contacts"}:
        return JOB_HCP
    if steps and steps <= {"affiliations", "activity_affiliations"}:
        return JOB_AFFILIATIONS
    return JOB_FULL


def _empty_retry_result(codebase: str) -> dict:
    return {
        "success": True,
        "resolved": 0,
        "pending": 0,
        "ignored": 0,
        "job_id": None,
        "codebases": [codebase],
        "mode": "retry",
        "errors": [],
        "accounts": {"processed": 0, "created": 0, "updated": 0, "failed": 0},
        "addresses": {"processed": 0, "created": 0, "updated": 0, "failed": 0},
        "hierarchy": {
            "edges": 0,
            "linked": 0,
            "failed": 0,
            "already_linked": 0,
            "missing_child": 0,
            "missing_parent": 0,
            "unlinked": 0,
        },
        "affiliations": {"processed": 0, "created": 0, "updated": 0, "failed": 0},
        "contacts": {"processed": 0, "created": 0, "updated": 0, "failed": 0},
        "activity_affiliations": {
            "processed": 0,
            "created": 0,
            "updated": 0,
            "failed": 0,
        },
    }
