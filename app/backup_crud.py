"""
CRUD helpers for the backup subsystem.

Kept separate from the main crud.py to avoid merge conflicts.
Import and call these from backup_task.py and the API layer.
"""

from __future__ import annotations

import logging
from datetime import datetime, date
from typing import Optional

from sqlalchemy.orm import Session

from app.models import BackupJobDetails, BackupRun, BackupSchedule, Server, UserSetup
from app.enums import Status

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# BackupSchedule
# ---------------------------------------------------------------------------


def get_schedule_by_id(db: Session, schedule_id: int) -> Optional[BackupSchedule]:
    return db.query(BackupSchedule).filter(BackupSchedule.id == schedule_id).first()


def get_all_schedules(db: Session) -> list[BackupSchedule]:
    return db.query(BackupSchedule).order_by(BackupSchedule.backup_time).all()


# ---------------------------------------------------------------------------
# BackupRun
# ---------------------------------------------------------------------------


def get_active_servers_with_s3(db: Session) -> list[Server]:
    """Return all active servers that have a complete S3 configuration."""
    return (
        db.query(Server)
        .filter(
            Server.is_active.is_(True),
            Server.s3_access_key.isnot(None),
            Server.s3_secret_key.isnot(None),
            Server.s3_bucket.isnot(None),
            Server.s3_endpoint.isnot(None),
        )
        .all()
    )


def get_running_setups_for_server(db: Session, server_id: int) -> list[UserSetup]:
    """Return all RUNNING UserSetups on a given server."""
    return (
        db.query(UserSetup)
        .filter(
            UserSetup.server_id == server_id,
            UserSetup.status == Status.RUNNING.value,
        )
        .all()
    )


def find_existing_run_today(
    db: Session,
    backup_schedule_id: int,
    server_id: int,
    now: datetime,  # ← was `today: date` — now accepts tz-aware datetime
) -> Optional[BackupRun]:
    """
    Check whether a BackupRun already exists for this schedule + server today.
    `now` must be timezone-aware so start-of-day is computed in the app timezone,
    not UTC — otherwise runs created before midnight UTC (but after midnight local)
    are invisible to this query.
    """
    start_of_day = now.replace(
        hour=0, minute=0, second=0, microsecond=0
    )  # tz preserved
    return (
        db.query(BackupRun)
        .filter(
            BackupRun.backup_schedule_id == backup_schedule_id,
            BackupRun.server_id == server_id,
            BackupRun.created_at >= start_of_day,
        )
        .first()
    )


def create_backup_run(
    db: Session,
    server_id: int,
    job_id: str,
    max_polls: int,
    poll_interval_mins: int,
    next_poll_at: datetime,
    backup_schedule_id: Optional[int] = None,
    trigger_source: str = "cron",
) -> BackupRun:
    """Create a new BackupRun row (status=pending).

    backup_schedule_id is None for manually triggered runs.
    trigger_source is 'cron' or 'manual'.
    """
    run = BackupRun(
        backup_schedule_id=backup_schedule_id,
        server_id=server_id,
        job_id=job_id,
        status="pending",
        trigger_source=trigger_source,
        max_polls=max_polls,
        poll_interval_mins=poll_interval_mins,
        polls_done=0,
        next_poll_at=next_poll_at,
    )
    db.add(run)
    db.flush()  # get run.id without committing
    return run


def create_backup_job_detail(
    db: Session,
    backup_run_id: int,
    user_setup_id: int,
    db_name: str,
) -> BackupJobDetails:
    """Create a per-DB detail row for a BackupRun."""
    detail = BackupJobDetails(
        backup_run_id=backup_run_id,
        user_setup_id=user_setup_id,
        db_name=db_name,
        status="working",
        attempt_logs=[],
    )
    db.add(detail)
    db.flush()
    return detail


def get_due_running_runs(db: Session, now: datetime) -> list[BackupRun]:
    """
    Heartbeat query: all BackupRuns that are running and due for a poll.
    This is the crash-recovery entry point — any run whose next_poll_at
    is in the past (because the process died) will appear here on restart.
    """
    return (
        db.query(BackupRun)
        .filter(
            BackupRun.status == "running",
            BackupRun.next_poll_at <= now,
        )
        .all()
    )


def get_job_details_for_run(db: Session, backup_run_id: int) -> list[BackupJobDetails]:
    return (
        db.query(BackupJobDetails)
        .filter(BackupJobDetails.backup_run_id == backup_run_id)
        .all()
    )


def mark_run_started(db: Session, run: BackupRun, next_poll_at: datetime) -> None:
    """Transition pending → running, set next poll time."""
    run.status = "running"
    run.next_poll_at = next_poll_at
    db.add(run)


def advance_run_poll(
    db: Session,
    run: BackupRun,
    next_poll_at: Optional[datetime],
) -> None:
    """
    Increment polls_done and set next_poll_at.
    If next_poll_at is None the run is terminal — caller sets final status.
    """
    run.polls_done += 1
    run.next_poll_at = next_poll_at
    db.add(run)


def close_run(
    db: Session,
    run: BackupRun,
    status: str,
    completed_at: datetime,
) -> None:
    """Mark a BackupRun as terminal."""
    run.status = status
    run.completed_at = completed_at
    run.next_poll_at = None
    db.add(run)


def append_attempt_log(
    db: Session,
    detail: BackupJobDetails,
    attempt_number: int,
    api_status: str,
    error: Optional[str],
    object_name: Optional[str],
    file_size_mb: Optional[float],
    at: datetime,
) -> None:
    """
    Append one entry to detail.attempt_logs and update denormalized fields.
    SQLAlchemy does not detect in-place list mutation; we reassign the list.
    """
    logs = list(detail.attempt_logs or [])
    logs.append(
        {
            "attempt": attempt_number,
            "status": api_status,
            "error": error,
            "object_name": object_name,
            "file_size_mb": file_size_mb,
            "at": at.isoformat(),
        }
    )
    detail.attempt_logs = logs  # reassign so SQLAlchemy marks it dirty
    detail.status = api_status

    if api_status == "done":
        detail.final_object_name = object_name
        detail.file_size_mb = file_size_mb
        detail.completed_at = at

    db.add(detail)


# ---------------------------------------------------------------------------
# Missed-run detection — used by heartbeat recovery
# ---------------------------------------------------------------------------


def get_schedules_missing_run_today(
    db: Session,
    now: datetime,
    today: date,
) -> list[tuple[BackupSchedule, list[int]]]:
    """
    Find BackupSchedules whose scheduled time has passed today but that are
    missing a BackupRun for one or more active servers.

    For each schedule:
      1. Parse backup_time → compute expected_slot (today at HH:MM, tz-aware).
      2. If expected_slot > now: not due yet — skip.
      3. If (now - expected_slot) > missed_run_recovery_mins: too stale — skip.
      4. For each active+S3 server, check if a BackupRun already exists today.
         Collect server IDs that have NO run yet.

    Returns a list of (schedule, [server_id, ...]) pairs where the list
    contains only the servers that are missing a run.  Schedules where every
    server already has a run are excluded entirely.
    """
    schedules = db.query(BackupSchedule).all()
    results = []

    # tz-aware start-of-day in the app timezone — used for all "today" queries.
    # Using now.replace() preserves tzinfo; datetime.combine(today, time.min)
    # would produce a naive datetime, causing Postgres to interpret it as UTC
    # and silently missing runs created after midnight local time.
    start_of_day = now.replace(hour=0, minute=0, second=0, microsecond=0)

    for schedule in schedules:
        # Build a tz-aware datetime for the scheduled slot today
        h, m = map(int, schedule.backup_time.split(":"))
        expected_slot = now.replace(hour=h, minute=m, second=0, microsecond=0)

        # Not due yet
        if expected_slot > now:
            continue

        elapsed_mins = (now - expected_slot).total_seconds() / 60

        # Grace window: give the cron job time to create the BackupRun before
        # the heartbeat steps in. The cron and heartbeat fire at the same second,
        # so without this the heartbeat always beats the cron job and incorrectly
        # creates a "recovery" run at elapsed=0.0 min for every single backup.
        # 2 minutes is conservative — trigger_backup_runs completes in < 1 second.
        _CRON_GRACE_MINS = 2
        if elapsed_mins < _CRON_GRACE_MINS:
            continue

        # Outside recovery window — too stale to bother
        if elapsed_mins > schedule.missed_run_recovery_mins:
            continue

        # Find eligible servers
        servers = (
            db.query(Server)
            .filter(
                Server.is_active.is_(True),
                Server.s3_access_key.isnot(None),
                Server.s3_secret_key.isnot(None),
                Server.s3_bucket.isnot(None),
                Server.s3_endpoint.isnot(None),
            )
            .all()
        )

        missing_server_ids = []
        for server in servers:
            existing = (
                db.query(BackupRun)
                .filter(
                    BackupRun.backup_schedule_id == schedule.id,
                    BackupRun.server_id == server.id,
                    BackupRun.created_at >= start_of_day,  # tz-aware
                )
                .first()
            )
            if not existing:
                missing_server_ids.append(server.id)

        if missing_server_ids:
            results.append((schedule, missing_server_ids))

    return results
