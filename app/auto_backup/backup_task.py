"""
Backup task module.

Two public functions are registered as APScheduler jobs:

    trigger_backup_runs(time_slot)
        Called by CronTrigger at each configured backup_time.
        Creates BackupRun + BackupJobDetails rows, then returns immediately.
        The heartbeat picks up the polling from here.

    poll_pending_runs()
        Called by a 1-minute CronTrigger heartbeat.
        Finds all BackupRuns where status IN ('pending','running')
        AND next_poll_at <= NOW().
        SSHes into each server, runs curl 127.0.0.1, updates records.

Crash recovery:
    next_poll_at lives in the DB, not in APScheduler memory.
    On process restart, the heartbeat queries for overdue runs and
    resumes them automatically — no manual intervention needed.

SSH + curl model:
    orchestrator  →  SSH into server.address
                  →  curl 127.0.0.1:{port}/api/backup/register  (on the VM)
                  ←  JSON via stdout
"""

from __future__ import annotations

import json
import logging
import shlex
from datetime import datetime, timedelta
from typing import Optional

from app import utils
from app import backup_crud
from app.config import config as app_config
from app.database import background_db_session
from app.models import BackupRun, BackupSchedule, Server
from app.notifier import discord_notifier
from app.provision_policy.baremetal_provisioning.utils.ssh import (
    create_ssh_connection,
    execute_ssh_command,
)

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Terminal status constants
# ---------------------------------------------------------------------------

# Terminal statuses from the Odoo API response per-DB
_TERMINAL_DB_STATUSES = {"done", "failed"}

# FIX #2: "running" is NOT terminal; "partial_failure" was missing
_TERMINAL_RUN_STATUSES = {"completed", "partial_failure", "failed"}


# ---------------------------------------------------------------------------
# Private helpers
# ---------------------------------------------------------------------------


def _make_job_id(server_id: int, time_slot: str, now: datetime) -> str:
    """
    Unique Odoo API job_id per server per scheduled run.
    Format: S{server_id}_{HHMM}_{YYYYMMDD_HHMMSS}
    Example: S3_1500_20260312_150000
    """
    ts = now.strftime("%Y%m%d_%H%M%S")
    slot = time_slot.replace(":", "")
    return f"S{server_id}_{slot}_{ts}"


def _extract_region(endpoint: str) -> str:
    """Best-effort S3 region extraction from endpoint URL."""
    try:
        host = endpoint.replace("https://", "").replace("http://", "").split("/")[0]
        if "digitaloceanspaces.com" in host:
            return host.split(".")[0]
        parts = host.split(".")
        if "amazonaws" in host and len(parts) >= 3 and parts[1] != "amazonaws":
            return parts[1]
    except Exception:
        pass
    return "us-east-1"


def _build_api_payload(
    job_id: str,
    db_names: list[str],
    s3_access_key: str,
    s3_secret_key: str,
    s3_bucket: str,
    s3_endpoint: str,
) -> dict:
    return {
        "job_id": job_id,
        "dbs": db_names,
        "parallel_workers": app_config.backup_parallel_workers,
        "worker_timeout_hours": app_config.backup_worker_timeout_hours,
        "db_user": app_config.odoo_pg_user,
        "db_password": app_config.odoo_pg_password,
        "s3_config": {
            "access_key": s3_access_key,
            "secret_key": s3_secret_key,
            "bucket": s3_bucket,
            "endpoint": s3_endpoint,
            "region": _extract_region(s3_endpoint),
        },
    }


def _call_backup_api_via_ssh(server: Server, payload: dict) -> dict:
    """
    SSH into server.address, execute curl 127.0.0.1 on that VM, return
    the parsed 'result' dict from the Odoo JSON-RPC response.

    Raises RuntimeError on SSH failure, non-zero exit code, or bad JSON.
    """
    ssh_user: str = str(app_config.odoo_pilot_user)
    ssh_key_path: str = str(app_config.ssh_key_path)

    # shlex.quote protects the JSON body from shell interpretation
    json_body = shlex.quote(json.dumps(payload))

    curl_cmd = (
        f"curl -s -X POST http://127.0.0.1:{app_config.odoo_backend_running_port}/api/backup/register "
        f"-H 'Content-Type: application/json' "
        f"-H 'X-TZK-DB: {app_config.backup_orchestrator_db}' "
        f"-d {json_body}"
    )

    logger.debug(
        "=> _call_backup_api_via_ssh: server='%s' job_id='%s'",
        server.name,
        payload.get("job_id"),
    )

    # FIX #6: guard against NameError if create_ssh_connection raises
    ssh = None
    try:
        ssh = create_ssh_connection(server.address, ssh_user, ssh_key_path)
        exit_code, stdout, stderr = execute_ssh_command(ssh, curl_cmd, timeout=30)
    finally:
        if ssh is not None:
            try:
                ssh.close()
            except Exception:
                pass

    if exit_code != 0:
        raise RuntimeError(
            f"SSH curl exited {exit_code} on server '{server.name}': {stderr or stdout}"
        )

    if not stdout.strip():
        raise RuntimeError(f"Empty response from backup API on server '{server.name}'")

    try:
        data = json.loads(stdout)
    except json.JSONDecodeError as exc:
        raise RuntimeError(
            f"Non-JSON response on server '{server.name}': {stdout[:300]}"
        ) from exc

    if "result" not in data:
        raise RuntimeError(
            f"Missing 'result' in API response on server '{server.name}': {data}"
        )

    return data["result"]


def _determine_run_final_status(details) -> str:
    """
    Decide BackupRun terminal status from its BackupJobDetails list.

    all done            → completed
    some done, some not → partial_failure
    all failed          → failed
    """
    statuses = {d.status for d in details}
    if statuses == {"done"}:
        return "completed"
    if "done" in statuses:
        return "partial_failure"
    return "failed"


# ---------------------------------------------------------------------------
# Job 1 — CronTrigger: create BackupRun records
# ---------------------------------------------------------------------------


def trigger_backup_runs(time_slot: str) -> None:
    """
    Entry point for the CronTrigger at each configured backup_time.

    For every active server that has S3 credentials:
      1. Locate the BackupSchedule for this time_slot.
      2. Idempotency check — skip if a run already exists for today.
      3. Find RUNNING UserSetups on the server (these are the DBs to back up).
      4. Create BackupRun (status=pending) + BackupJobDetails rows.
      5. Set next_poll_at = NOW() so heartbeat picks it up in < 1 minute.

    No SSH/curl here. The heartbeat (poll_pending_runs) does all the polling.
    """
    now = datetime.now(app_config.app_zone_info)
    logger.info(
        "=> trigger_backup_runs | time_slot=%s | now=%s", time_slot, now.isoformat()
    )

    with background_db_session() as db:
        try:
            # 1. Find the schedule row for this time_slot
            schedule: Optional[BackupSchedule] = (
                db.query(BackupSchedule)
                .filter(BackupSchedule.backup_time == time_slot)
                .first()
            )
            if not schedule:
                logger.error(
                    "=> trigger_backup_runs: No BackupSchedule for time_slot=%s",
                    time_slot,
                )
                return

            servers = backup_crud.get_active_servers_with_s3(db)
            if not servers:
                logger.warning(
                    "=> trigger_backup_runs: No eligible servers — nothing to do."
                )
                return

            for server in servers:
                # 2. Idempotency: one run per server per schedule per calendar day
                existing = backup_crud.find_existing_run_today(
                    db, schedule.id, server.id, now
                )
                if existing:
                    if existing.status not in _TERMINAL_RUN_STATUSES:
                        logger.warning(
                            "=> trigger_backup_runs: Run already exists and active "
                            "(id=%s status=%s) for server='%s' today — heartbeat will resume it.",
                            existing.id,
                            existing.status,
                            server.name,
                        )
                    else:
                        logger.info(
                            "=> trigger_backup_runs: Run already finished "
                            "(id=%s status=%s) for server='%s' today — skipping.",
                            existing.id,
                            existing.status,
                            server.name,
                        )
                    continue

                # 3. Get RUNNING setups (= databases to back up)
                setups = backup_crud.get_running_setups_for_server(db, server.id)
                if not setups:
                    logger.info(
                        "=> trigger_backup_runs: server='%s' has no RUNNING setups — skipping.",
                        server.name,
                    )
                    continue

                job_id = _make_job_id(server.id, time_slot, now)

                # 4. Create BackupRun
                run = backup_crud.create_backup_run(
                    db=db,
                    backup_schedule_id=schedule.id,
                    server_id=server.id,
                    job_id=job_id,
                    max_polls=schedule.max_polls,
                    poll_interval_mins=schedule.poll_interval_mins,
                    next_poll_at=now,  # immediate — heartbeat picks up < 1 min
                    trigger_source="cron",
                )

                # 5. Create per-DB detail rows
                for setup in setups:
                    backup_crud.create_backup_job_detail(
                        db=db,
                        backup_run_id=run.id,
                        user_setup_id=setup.id,
                        db_name=setup.company_name,
                    )

                db.commit()
                logger.info(
                    "=> BackupRun created: id=%s job_id='%s' server='%s' dbs=%s",
                    run.id,
                    job_id,
                    server.name,
                    [s.company_name for s in setups],
                )

        except Exception:
            logger.exception(
                "=> trigger_backup_runs: Unexpected error for time_slot=%s", time_slot
            )
            db.rollback()


# ---------------------------------------------------------------------------
# Manual trigger — called directly by the API, not by APScheduler
# ---------------------------------------------------------------------------


def trigger_backup_now(
    server_ids: Optional[list[int]],
    max_polls: int,
    poll_interval_mins: int,
    label: str = "manual",
) -> list[dict]:
    """
    Immediately create BackupRun(s) for one or more servers.
    Called by POST /backup/trigger — no BackupSchedule row required.

    Args:
        server_ids:         List of Server.id to target.
                            Pass None or [] to target ALL eligible servers.
        max_polls:          Poll budget for these runs.
        poll_interval_mins: Minutes between polls.
        label:              Free-text label embedded in the job_id for traceability.
                            Defaults to 'manual'; callers can pass e.g. 'admin-john'.

    Returns:
        List of dicts describing each created (or skipped) run, one per server.
        Suitable for returning directly as an API response.
    """
    now = datetime.now(app_config.app_zone_info)
    logger.info(
        "=> trigger_backup_now | server_ids=%s | max_polls=%d | interval=%dmin | label=%s",
        server_ids,
        max_polls,
        poll_interval_mins,
        label,
    )

    results = []

    with background_db_session() as db:
        try:
            all_servers = backup_crud.get_active_servers_with_s3(db)
            if not all_servers:
                logger.warning("=> trigger_backup_now: No eligible servers found.")
                return []

            # Filter to requested server_ids if provided
            if server_ids:
                servers = [s for s in all_servers if s.id in server_ids]
                missing_ids = set(server_ids) - {s.id for s in servers}
                for mid in missing_ids:
                    results.append(
                        {
                            "server_id": mid,
                            "status": "skipped",
                            "reason": "Server not found or not eligible (inactive / missing S3 config)",
                        }
                    )
            else:
                servers = all_servers

            for server in servers:
                # Check for an already-running manual run on this server to avoid
                # hammering the Odoo VM with concurrent backup jobs
                active_run = (
                    db.query(BackupRun)
                    .filter(
                        BackupRun.server_id == server.id,
                        BackupRun.status.in_(["pending", "running"]),
                    )
                    .first()
                )
                if active_run:
                    logger.warning(
                        "=> trigger_backup_now: server='%s' already has an active run "
                        "(id=%s status=%s) — skipping to avoid overlap.",
                        server.name,
                        active_run.id,
                        active_run.status,
                    )
                    results.append(
                        {
                            "server_id": server.id,
                            "server_name": server.name,
                            "status": "skipped",
                            "reason": f"Active run already exists (id={active_run.id} status={active_run.status})",
                            "existing_run_id": active_run.id,
                        }
                    )
                    continue

                setups = backup_crud.get_running_setups_for_server(db, server.id)
                if not setups:
                    logger.info(
                        "=> trigger_backup_now: server='%s' has no RUNNING setups — skipping.",
                        server.name,
                    )
                    results.append(
                        {
                            "server_id": server.id,
                            "server_name": server.name,
                            "status": "skipped",
                            "reason": "No RUNNING setups on this server",
                        }
                    )
                    continue

                # job_id embeds the label so it's visible in logs and the Odoo API
                ts = now.strftime("%Y%m%d_%H%M%S")
                job_id = f"S{server.id}_manual_{label}_{ts}"

                run = backup_crud.create_backup_run(
                    db=db,
                    backup_schedule_id=None,  # no schedule — this is manual
                    server_id=server.id,
                    job_id=job_id,
                    max_polls=max_polls,
                    poll_interval_mins=poll_interval_mins,
                    next_poll_at=now,  # heartbeat picks up within 1 min
                    trigger_source="manual",
                )

                for setup in setups:
                    backup_crud.create_backup_job_detail(
                        db=db,
                        backup_run_id=run.id,
                        user_setup_id=setup.id,
                        db_name=setup.company_name,
                    )

                db.commit()
                logger.info(
                    "=> Manual BackupRun created: id=%s job_id='%s' server='%s' dbs=%s",
                    run.id,
                    job_id,
                    server.name,
                    [s.company_name for s in setups],
                )
                results.append(
                    {
                        "server_id": server.id,
                        "server_name": server.name,
                        "status": "created",
                        "run_id": run.id,
                        "job_id": job_id,
                        "db_count": len(setups),
                        "dbs": [s.company_name for s in setups],
                        "max_polls": max_polls,
                        "poll_interval_mins": poll_interval_mins,
                    }
                )

        except Exception:
            logger.exception("=> trigger_backup_now: Unexpected error")
            db.rollback()
            raise

    return results


# ---------------------------------------------------------------------------
# Job 2 — Heartbeat: poll all due BackupRuns
# ---------------------------------------------------------------------------


def poll_pending_runs() -> None:
    """
    Heartbeat entry point — runs every minute via CronTrigger.

    Two responsibilities every tick:

    1. Missed-run recovery (cron fault tolerance)
       Checks every BackupSchedule whose time has passed today.
       If a scheduled slot has no BackupRun for a given server — because
       the cron job thread died, the process was down, or any other fault —
       and we are still within that schedule's missed_run_recovery_mins
       window, the run is created here. This makes crash/freeze recovery
       fully automatic: no manual intervention needed.

    2. Poll due runs
       Queries BackupRuns with:
           status IN ('pending', 'running') AND next_poll_at <= NOW()
       Processes each one (SSH → curl → update DB).
       'pending' runs created by step 1 are immediately picked up here
       in the same tick (next_poll_at = NOW()).
    """
    now = datetime.now(app_config.app_zone_info)
    today = now.date()

    with background_db_session() as db:
        try:
            # ── Step 1: Recover any missed cron runs ──────────────────────────
            _recover_missed_runs(db, now, today)

            # ── Step 2: Poll all due runs ─────────────────────────────────────
            due_runs = (
                db.query(BackupRun)
                .filter(
                    BackupRun.status.in_(["pending", "running"]),
                    BackupRun.next_poll_at <= now,
                )
                .all()
            )

            if due_runs:
                logger.info("=> Heartbeat: %d run(s) due for polling.", len(due_runs))
                for run in due_runs:
                    try:
                        _process_single_run(db, run, now)
                    except Exception:
                        logger.exception(
                            "=> poll_pending_runs: Unhandled error on run id=%s — will reschedule.",
                            run.id,
                        )
                        _reschedule_or_close(db, run, now, force_reschedule=True)

        except Exception:
            logger.exception("=> poll_pending_runs: Fatal error in heartbeat")
            try:
                db.rollback()
            except Exception:
                pass


def _recover_missed_runs(db, now: datetime, today) -> None:
    """
    Detect and create BackupRuns for scheduled slots that were missed.

    Called at the top of every heartbeat tick.  Designed to be fast and
    idempotent — if the run was already created by the cron job, nothing
    happens.  If it is missing (cron froze, process was down, thread died),
    it is created here with trigger_source='cron' and next_poll_at=NOW()
    so the same heartbeat tick immediately picks it up for polling.

    Per-server granularity: if server A already has a run but server B does
    not, only server B gets a run created.
    """
    missing = backup_crud.get_schedules_missing_run_today(db, now, today)

    if not missing:
        return

    for schedule, server_ids in missing:
        for server_id in server_ids:
            server = db.query(Server).filter(Server.id == server_id).first()
            if not server:
                continue

            setups = backup_crud.get_running_setups_for_server(db, server_id)
            if not setups:
                logger.debug(
                    "=> _recover_missed_runs: server_id=%s has no RUNNING setups — skipping.",
                    server_id,
                )
                continue

            ts = now.strftime("%Y%m%d_%H%M%S")
            slot = schedule.backup_time.replace(":", "")
            job_id = f"S{server_id}_{slot}_recovery_{ts}"

            try:
                run = backup_crud.create_backup_run(
                    db=db,
                    backup_schedule_id=schedule.id,
                    server_id=server_id,
                    job_id=job_id,
                    max_polls=schedule.max_polls,
                    poll_interval_mins=schedule.poll_interval_mins,
                    next_poll_at=now,  # picked up in same heartbeat tick
                    trigger_source="cron",  # logically this IS a scheduled run
                )

                for setup in setups:
                    backup_crud.create_backup_job_detail(
                        db=db,
                        backup_run_id=run.id,
                        user_setup_id=setup.id,
                        db_name=setup.company_name,
                    )

                db.commit()
                logger.warning(
                    "=> RECOVERED missed BackupRun: id=%s job_id='%s' "
                    "schedule=%s server='%s' — cron job was likely missed or app was down.",
                    run.id,
                    job_id,
                    schedule.backup_time,
                    server.name,
                )
                h, m = map(int, schedule.backup_time.split(":"))
                expected_slot = now.replace(hour=h, minute=m, second=0, microsecond=0)
                recovery_delay_mins = (now - expected_slot).total_seconds() / 60
                db_names = [setup.company_name for setup in setups]
                discord_notifier.notify_missed_run_recovered(
                    server_name=server.name,
                    schedule_time=schedule.backup_time,
                    run_id=run.id,
                    job_id=job_id,
                    db_count=len(setups),
                    db_names=db_names,
                    recovery_delay_mins=recovery_delay_mins,
                    at=now,
                )
            except Exception:
                logger.exception(
                    "=> _recover_missed_runs: Failed to create recovery run for "
                    "schedule=%s server_id=%s",
                    schedule.backup_time,
                    server_id,
                )
                try:
                    db.expunge_all()
                except Exception:
                    pass


def _process_single_run(db, run: BackupRun, now: datetime) -> None:
    """
    One full poll cycle for a single BackupRun.

      1. Promote pending → running.
      2. Fetch Server, decrypt S3 creds.
      3. SSH → curl → parse API response.
      4. Update BackupJobDetails (append attempt log, set status).
      5. Reschedule or close the run.
    """
    logger.info(
        "=> Poll run id=%s job_id='%s' server_id=%s attempt=%d/%d",
        run.id,
        run.job_id,
        run.server_id,
        run.polls_done + 1,
        run.max_polls,
    )

    # Step 1: Promote pending → running
    if run.status == "pending":
        run.status = "running"
        db.add(run)

    # Step 2: Load server record
    server: Optional[Server] = (
        db.query(Server).filter(Server.id == run.server_id).first()
    )
    if not server:
        logger.error(
            "=> run id=%s: Server id=%s not found — closing as failed.",
            run.id,
            run.server_id,
        )
        backup_crud.close_run(db, run, "failed", now)
        db.commit()
        return

    # Step 3: Decrypt S3 credentials
    try:
        s3_access_key = utils.decrypt_v1(server.s3_access_key)
        s3_secret_key = utils.decrypt_v1(server.s3_secret_key)
    except Exception as exc:
        logger.error("=> run id=%s: S3 credential decryption failed: %s", run.id, exc)
        _reschedule_or_close(db, run, now)
        return

    # Step 4: Identify non-terminal DBs
    details = backup_crud.get_job_details_for_run(db, run.id)
    if not details:
        logger.error(
            "=> run id=%s: No BackupJobDetails found — closing as failed.", run.id
        )
        backup_crud.close_run(db, run, "failed", now)
        db.commit()
        return

    active_db_names = [
        d.db_name for d in details if d.status not in _TERMINAL_DB_STATUSES
    ]

    if not active_db_names:
        # Every DB already terminal — close immediately
        final_status = _determine_run_final_status(details)
        backup_crud.close_run(db, run, final_status, now)
        db.commit()
        logger.info(
            "=> run id=%s: All DBs terminal on entry → %s", run.id, final_status
        )
        return

    # Step 5: Build payload and call API via SSH
    payload = _build_api_payload(
        job_id=run.job_id,
        db_names=active_db_names,
        s3_access_key=s3_access_key,
        s3_secret_key=s3_secret_key,
        s3_bucket=server.s3_bucket,
        s3_endpoint=server.s3_endpoint,
    )

    attempt_number = run.polls_done + 1

    try:
        result = _call_backup_api_via_ssh(server, payload)
    except RuntimeError as exc:
        logger.error(
            "=> run id=%s attempt=%d: SSH/API error: %s", run.id, attempt_number, exc
        )
        # Record the failure against every still-active DB
        for detail in details:
            if detail.status not in _TERMINAL_DB_STATUSES:
                backup_crud.append_attempt_log(
                    db,
                    detail,
                    attempt_number=attempt_number,
                    api_status="failed",
                    error=str(exc),
                    object_name=None,
                    file_size_mb=None,
                    at=now,
                )
        _reschedule_or_close(db, run, now)
        return

    # Step 6: Parse and store per-DB results
    dbs_result: dict = result.get("dbs", {})
    job_state: str = result.get("job_state", "unknown")
    logger.info("=> run id=%s job_state='%s'", run.id, job_state)

    detail_by_name = {d.db_name: d for d in details}

    for db_name in active_db_names:
        db_info = dbs_result.get(db_name, {})
        api_status: str = db_info.get("status", "working")  # working | done | failed
        error_msg: Optional[str] = db_info.get("error")
        object_name: Optional[str] = db_info.get("object_name")
        file_size_mb: Optional[float] = db_info.get("file_size_mb")

        detail = detail_by_name.get(db_name)
        if not detail:
            logger.warning(
                "=> run id=%s: No detail row for db='%s' — skipping.", run.id, db_name
            )
            continue

        backup_crud.append_attempt_log(
            db,
            detail,
            attempt_number=attempt_number,
            api_status=api_status,
            error=error_msg,
            object_name=object_name,
            file_size_mb=file_size_mb,
            at=now,
        )

        if api_status == "done":
            logger.info(
                "=> run=%s db='%s' DONE (attempt %d)", run.id, db_name, attempt_number
            )
            discord_notifier.notify_db_done(
                server_name=server.name,
                db_name=db_name,
                run_id=run.id,
                job_id=run.job_id,
                attempt=attempt_number,
                object_name=object_name,
                file_size_mb=file_size_mb,
                at=now,
            )
        elif api_status == "failed":
            # is_final=True only if we are on the last poll — no more retries coming
            is_final = attempt_number >= run.max_polls
            logger.warning(
                "=> run=%s db='%s' FAILED (attempt %d, final=%s): %s",
                run.id,
                db_name,
                attempt_number,
                is_final,
                error_msg,
            )
            discord_notifier.notify_db_failed(
                server_name=server.name,
                db_name=db_name,
                run_id=run.id,
                job_id=run.job_id,
                attempt=attempt_number,
                error=error_msg,
                is_final=is_final,
                at=now,
            )
        # "working" → no notification, just continue polling

    # Step 7: Decide next state for this run
    # FIX #3: pass server_name so _reschedule_or_close can forward it to
    # _notify_run_closed without opening a new DB session
    _reschedule_or_close(db, run, now, server_name=server.name)


def _reschedule_or_close(
    db,
    run: BackupRun,
    now: datetime,
    force_reschedule: bool = False,
    server_name: Optional[str] = None,
) -> None:
    """
    After a poll cycle, decide whether the run continues or terminates.

    Rules (evaluated in order):
      1. All DBs terminal AND not force_reschedule → close with final status.
      2. polls_done + 1 >= max_polls              → force-fail remaining, close.
      3. Otherwise                                → advance counter, reschedule.

    force_reschedule=True is used when an unexpected exception occurred so we
    still advance and reschedule rather than potentially looping forever.

    server_name is forwarded to _notify_run_closed to avoid an extra DB query.
    When not supplied (e.g. called before server is loaded), it falls back to
    a safe placeholder.
    """
    next_poll_count = run.polls_done + 1

    # Reload details to get latest statuses written in this call
    details = backup_crud.get_job_details_for_run(db, run.id)
    all_terminal = all(d.status in _TERMINAL_DB_STATUSES for d in details)

    if force_reschedule:
        all_terminal = False

    # Case 1: All done/failed
    if all_terminal:
        final_status = _determine_run_final_status(details)
        # FIX #4: increment polls_done before closing so DB matches notification count
        backup_crud.advance_run_poll(db, run, next_poll_at=None)
        backup_crud.close_run(db, run, final_status, now)
        db.commit()
        logger.info(
            "=> run id=%s CLOSED | status=%s | polls=%d/%d",
            run.id,
            final_status,
            next_poll_count,
            run.max_polls,
        )
        _notify_run_closed(
            run, details, final_status, next_poll_count, now, server_name
        )
        return

    # Case 2: Poll budget exhausted
    if next_poll_count >= run.max_polls:
        logger.error(
            "=> run id=%s max polls (%d) exhausted — force-failing remaining DBs.",
            run.id,
            run.max_polls,
        )
        for detail in details:
            if detail.status not in _TERMINAL_DB_STATUSES:
                backup_crud.append_attempt_log(
                    db,
                    detail,
                    attempt_number=next_poll_count,
                    api_status="failed",
                    error=f"Max polls ({run.max_polls}) exhausted without success",
                    object_name=None,
                    file_size_mb=None,
                    at=now,
                )
        # Reload after force-fail writes
        details = backup_crud.get_job_details_for_run(db, run.id)
        final_status = _determine_run_final_status(details)
        backup_crud.advance_run_poll(db, run, next_poll_at=None)
        backup_crud.close_run(db, run, final_status, now)
        db.commit()
        logger.info("=> run id=%s CLOSED (exhausted) | status=%s", run.id, final_status)
        _notify_run_closed(
            run, details, final_status, next_poll_count, now, server_name
        )
        return

    # Case 3: Reschedule next poll
    next_poll_at = now + timedelta(minutes=run.poll_interval_mins)
    backup_crud.advance_run_poll(db, run, next_poll_at)
    db.commit()
    logger.info(
        "=> run id=%s rescheduled | poll %d/%d | next=%s",
        run.id,
        next_poll_count,
        run.max_polls,
        next_poll_at.strftime("%H:%M:%S"),
    )


def _notify_run_closed(
    run: BackupRun,
    details: list,
    final_status: str,
    polls_used: int,
    now: datetime,
    server_name: Optional[str] = None,  # FIX #3: no extra DB session needed
) -> None:
    """
    Emit a run-level summary notification after a BackupRun is closed.
    Failures are logged and swallowed — must never raise.
    """
    try:
        # FIX #3: use the server_name passed in from _process_single_run
        # instead of opening a new DB session just to fetch it
        resolved_name = server_name or f"server_id={run.server_id}"

        succeeded = sum(1 for d in details if d.status == "done")
        failed = sum(1 for d in details if d.status == "failed")
        total = len(details)

        discord_notifier.notify_run_closed(
            server_name=resolved_name,
            run_id=run.id,
            job_id=run.job_id,
            final_status=final_status,
            total_dbs=total,
            succeeded=succeeded,
            failed=failed,
            polls_used=polls_used,
            max_polls=run.max_polls,
            at=now,
        )
    except Exception:
        logger.exception(
            "=> _notify_run_closed: failed to send Discord notification for run id=%s",
            run.id,
        )
