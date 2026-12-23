"""
APScheduler management for the backup subsystem.

Registers two types of jobs on a single shared BackgroundScheduler:

  Job type 1 — CronTrigger "backup_cron_{HHMM}"
      One per BackupSchedule row.
      Calls trigger_backup_runs(time_slot) at the configured time.
      Creates BackupRun + BackupJobDetails rows, then exits.

  Job type 2 — CronTrigger "backup_heartbeat"
      Runs every minute.
      Calls poll_pending_runs() which queries the DB for due runs and
      processes them.  Handles crash recovery automatically.

Why one-minute heartbeat instead of DateTrigger one-shot jobs?
    State lives in the DB (next_poll_at), not APScheduler memory.
    If the process restarts, the first heartbeat tick will find all
    overdue runs and resume them — zero manual intervention.

Non-overlap guarantee:
    max_instances=1 on the scheduler ensures no two heartbeat invocations
    run concurrently even if one takes longer than a minute.
"""

import logging
from typing import Optional

from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger

from app.auto_backup.backup_task import trigger_backup_runs, poll_pending_runs
from app.config import config as app_config
from app.database import get_background_db
from app.models import BackupSchedule

logger = logging.getLogger(__name__)

_scheduler: Optional[BackgroundScheduler] = None

_BACKUP_CRON_PREFIX = "backup_cron_"
_HEARTBEAT_JOB_ID = "backup_heartbeat"


# ---------------------------------------------------------------------------
# Scheduler lifecycle
# ---------------------------------------------------------------------------


def get_scheduler() -> BackgroundScheduler:
    global _scheduler
    if _scheduler is None:
        _scheduler = BackgroundScheduler(
            job_defaults={
                "coalesce": True,  # merge misfired ticks into one
                "max_instances": 1,  # never run two of the same job at once
                "misfire_grace_time": 120,  # 2-minute grace window
            }
        )
    return _scheduler


def start_scheduler() -> None:
    sched = get_scheduler()
    if not sched.running:
        sched.start()
        _register_heartbeat()
        reschedule_backup_jobs()
        logger.info("✅  Backup scheduler started.")


def stop_scheduler() -> None:
    sched = get_scheduler()
    if sched.running:
        sched.shutdown(wait=False)
        logger.info("🛑  Backup scheduler stopped.")


# ---------------------------------------------------------------------------
# Heartbeat registration (done once at startup)
# ---------------------------------------------------------------------------


def _register_heartbeat() -> None:
    """
    Register the 1-minute heartbeat CronTrigger job.
    Idempotent — replace_existing=True means calling this twice is safe.
    """
    scheduler = get_scheduler()
    scheduler.add_job(
        func=poll_pending_runs,
        trigger=CronTrigger(minute="*", timezone=app_config.app_zone_info),
        id=_HEARTBEAT_JOB_ID,
        name="Backup heartbeat (poll due runs every minute)",
        replace_existing=True,
    )
    logger.info("💓  Heartbeat job registered (every minute).")


# ---------------------------------------------------------------------------
# CronTrigger management for backup_time slots
# ---------------------------------------------------------------------------


def _load_backup_schedules() -> list[BackupSchedule]:
    db = get_background_db()
    try:
        return db.query(BackupSchedule).order_by(BackupSchedule.backup_time).all()
    finally:
        db.close()


def reschedule_backup_jobs() -> None:
    """
    Drop all existing backup CronTrigger jobs and re-register from the DB.

    Called at startup and after any CRUD change to BackupSchedule
    (create / update / delete via the API).

    The heartbeat job is intentionally untouched — it runs forever.
    """
    scheduler = get_scheduler()

    # Remove only the backup_cron_* jobs, not the heartbeat
    for job in scheduler.get_jobs():
        if job.id.startswith(_BACKUP_CRON_PREFIX):
            scheduler.remove_job(job.id)
            logger.debug("Removed stale cron job: %s", job.id)

    schedules = _load_backup_schedules()
    logger.info(
        "Registering %d backup cron job(s): %s",
        len(schedules),
        [s.backup_time for s in schedules],
    )

    for schedule in schedules:
        time_str = schedule.backup_time
        try:
            h, m = map(int, time_str.split(":"))
            job_id = f"{_BACKUP_CRON_PREFIX}{time_str.replace(':', '')}"

            scheduler.add_job(
                func=trigger_backup_runs,
                trigger=CronTrigger(
                    hour=h,
                    minute=m,
                    second=0,
                    timezone=app_config.app_zone_info,
                ),
                args=[time_str],
                id=job_id,
                name=f"Backup trigger at {time_str} ({app_config.app_zone_info.key})",
                replace_existing=True,
            )
            logger.info(
                "✅  Cron job registered: %s | max_polls=%d | interval=%dmin",
                time_str,
                schedule.max_polls,
                schedule.poll_interval_mins,
            )
        except Exception:
            logger.exception(
                "❌  Failed to register cron job for time_str=%s", time_str
            )
