"""
Dedicated FastAPI app for backup schedule management.
Runs the backup scheduler — no conflict with the main app.

Changes from previous version:
  - BackupSchedule create/update now accept max_polls + poll_interval_mins
  - GET /backup/schedules returns those fields too
  - Added GET /backup/runs for observability (list recent BackupRuns)
  - Added GET /backup/runs/{run_id} for per-run detail
"""

import logging
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
import re
from typing import Optional

from fastapi import Depends, FastAPI, HTTPException, Query
from sqlalchemy.orm import Session

from app import crud, database, models, schemas, utils
from app.auto_backup.backup_scheduler import (
    get_scheduler,
    start_scheduler,
    stop_scheduler,
    reschedule_backup_jobs,
)
from app.auto_backup.backup_task import trigger_backup_now
from app.enums import TXNSource
from app.jwt_config import verify_jwt
from app.logging_config import set_txn_id, setup_logging
from app.config import config as app_config

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Lifespan
# ---------------------------------------------------------------------------


@asynccontextmanager
async def lifespan(app: FastAPI):
    setup_logging(app_config.backup_log_directory)
    start_scheduler()
    yield
    stop_scheduler()


app = FastAPI(
    title="Odoo Pilot Backup Admin API",
    description="Manage backup schedules and monitor backup runs. Internal use only.",
    lifespan=lifespan,
)


# ---------------------------------------------------------------------------
# Health
# ---------------------------------------------------------------------------


@app.get("/health")
def health():
    sched = get_scheduler()
    return {
        "status": "ok",
        "scheduler_running": sched.running,
        "job_count": len(sched.get_jobs()),
        "jobs": [
            {"id": j.id, "name": j.name, "next_run": str(j.next_run_time)}
            for j in sched.get_jobs()
        ],
    }


# ---------------------------------------------------------------------------
# S3 Config
# ---------------------------------------------------------------------------


@app.post("/backup/config", status_code=200, summary="Configure S3 backup for a server")
def configure_backup_config(
    payload: schemas.BackupConfigPayload,
    db: Session = Depends(database.get_db),
    _: dict = Depends(verify_jwt),
):
    set_txn_id(TXNSource.API)
    server_id = payload.server_id
    logger.info("Backup config requested for server_id=%s", server_id)

    server = crud.get_server_by_id(db, server_id)
    if not server:
        raise HTTPException(status_code=404, detail="Server not found")

    required_fields = ["s3_access_key", "s3_secret_key", "s3_bucket", "s3_endpoint"]
    missing, invalid = [], []

    for field in required_fields:
        raw_value = getattr(payload, field, None)
        trimmed = raw_value.strip() if isinstance(raw_value, str) else raw_value
        if not trimmed:
            missing.append(field)
        else:
            if field == "s3_bucket":
                if not re.match(r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$", trimmed):
                    invalid.append(f"s3_bucket (invalid format: '{trimmed}')")
            elif field == "s3_endpoint":
                if not trimmed.startswith(("http://", "https://")):
                    invalid.append(f"s3_endpoint (must be a URL: '{trimmed}')")

    if missing:
        raise HTTPException(
            400, detail=f"Missing or empty required fields: {', '.join(missing)}"
        )
    if invalid:
        raise HTTPException(400, detail=f"Invalid field values: {', '.join(invalid)}")

    try:
        crud.update_server_backup_config(
            db,
            server_id=server_id,
            s3_access_key_enc=utils.encrypt_v1(payload.s3_access_key),
            s3_secret_key_enc=utils.encrypt_v1(payload.s3_secret_key),
            s3_bucket=payload.s3_bucket,
            s3_endpoint=payload.s3_endpoint,
        )
        logger.info("Backup config updated for server_id=%s", server_id)
        return {
            "status": "success",
            "message": f"Backup configuration updated for server '{server.name}'",
            "server_id": server_id,
            "bucket": payload.s3_bucket,
        }
    except ValueError as e:
        raise HTTPException(400, detail=str(e))
    except Exception:
        logger.exception(
            "Unexpected error updating backup config for server_id=%s", server_id
        )
        raise HTTPException(500, detail="Internal server error")


# ---------------------------------------------------------------------------
# Backup Schedule CRUD
# ---------------------------------------------------------------------------


@app.post(
    "/backup/schedules", status_code=201, response_model=schemas.BackupScheduleResponse
)
def create_backup_schedule(
    schedule: schemas.BackupScheduleCreate,
    db: Session = Depends(database.get_db),
    _: dict = Depends(verify_jwt),
):
    set_txn_id(TXNSource.API)

    existing = (
        db.query(models.BackupSchedule)
        .filter(models.BackupSchedule.backup_time == schedule.backup_time)
        .first()
    )
    if existing:
        raise HTTPException(409, f"Backup time '{schedule.backup_time}' already exists")

    db_schedule = models.BackupSchedule(
        backup_time=schedule.backup_time,
        max_polls=schedule.max_polls,
        poll_interval_mins=schedule.poll_interval_mins,
        missed_run_recovery_mins=schedule.missed_run_recovery_mins,
    )
    db.add(db_schedule)
    try:
        db.commit()
        db.refresh(db_schedule)
        reschedule_backup_jobs()
        logger.info(
            "✅ Created schedule: %s | max_polls=%d | interval=%dmin",
            schedule.backup_time,
            schedule.max_polls,
            schedule.poll_interval_mins,
        )
    except Exception:
        db.rollback()
        raise HTTPException(500, "Failed to save schedule")
    finally:
        db.close()
    return db_schedule


@app.get("/backup/schedules", response_model=list[schemas.BackupScheduleResponse])
def get_backup_schedules(
    db: Session = Depends(database.get_db),
    _: dict = Depends(verify_jwt),
):
    set_txn_id(TXNSource.API)
    try:
        return (
            db.query(models.BackupSchedule)
            .order_by(models.BackupSchedule.backup_time)
            .all()
        )
    finally:
        db.close()


@app.put(
    "/backup/schedules/{schedule_id}", response_model=schemas.BackupScheduleResponse
)
def update_backup_schedule(
    schedule_id: int,
    schedule: schemas.BackupScheduleUpdate,
    db: Session = Depends(database.get_db),
    _: dict = Depends(verify_jwt),
):
    set_txn_id(TXNSource.API)
    try:
        db_schedule = db.query(models.BackupSchedule).get(schedule_id)
        if not db_schedule:
            raise HTTPException(404, "Schedule not found")

        if schedule.backup_time is not None:
            # Check uniqueness if time is changing
            conflict = (
                db.query(models.BackupSchedule)
                .filter(
                    models.BackupSchedule.backup_time == schedule.backup_time,
                    models.BackupSchedule.id != schedule_id,
                )
                .first()
            )
            if conflict:
                raise HTTPException(
                    409, f"Backup time '{schedule.backup_time}' already exists"
                )
            db_schedule.backup_time = schedule.backup_time

        if schedule.max_polls is not None:
            db_schedule.max_polls = schedule.max_polls
        if schedule.poll_interval_mins is not None:
            db_schedule.poll_interval_mins = schedule.poll_interval_mins
        if schedule.missed_run_recovery_mins is not None:
            db_schedule.missed_run_recovery_mins = schedule.missed_run_recovery_mins

        db.commit()
        db.refresh(db_schedule)
        reschedule_backup_jobs()
        logger.info("Updated schedule id=%s", schedule_id)
        return db_schedule
    except HTTPException:
        raise
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()


@app.delete("/backup/schedules/{schedule_id}", status_code=204)
def delete_backup_schedule(
    schedule_id: int,
    db: Session = Depends(database.get_db),
    _: dict = Depends(verify_jwt),
):
    set_txn_id(TXNSource.API)
    try:
        db_schedule = db.query(models.BackupSchedule).get(schedule_id)
        if not db_schedule:
            raise HTTPException(404, "Schedule not found")
        db.delete(db_schedule)
        db.commit()
        reschedule_backup_jobs()
        logger.info("Deleted schedule id=%s", schedule_id)
    except HTTPException:
        raise
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()


# ---------------------------------------------------------------------------
# Manual backup trigger
# ---------------------------------------------------------------------------


@app.post(
    "/backup/trigger",
    status_code=202,
    summary="Immediately trigger a backup run (manual, outside schedule)",
)
def manual_trigger_backup(
    payload: schemas.ManualTriggerRequest,
    db: Session = Depends(database.get_db),
    _: dict = Depends(verify_jwt),
):
    """
    Trigger a backup immediately for one or more servers, bypassing any schedule.

    Each targeted server gets its own `BackupRun` (trigger_source='manual').
    The heartbeat picks it up within 1 minute and starts polling.

    **Overlap protection**: if a server already has an active (pending/running)
    BackupRun, it is skipped — two concurrent backups on the same server
    would conflict at the Odoo level.

    Returns a list with one entry per server indicating created or skipped.

    Example request:
    ```json
    {
        "server_ids": [1, 3],
        "max_polls": 6,
        "poll_interval_mins": 10,
        "label": "admin-hotfix"
    }
    ```
    """
    set_txn_id(TXNSource.API)
    logger.info(
        "Manual backup trigger requested | server_ids=%s | label=%s",
        payload.server_ids,
        payload.label,
    )

    try:
        results = trigger_backup_now(
            server_ids=payload.server_ids,
            max_polls=payload.max_polls,
            poll_interval_mins=payload.poll_interval_mins,
            label=payload.label,
        )
    except Exception:
        logger.exception("Manual trigger failed")
        raise HTTPException(500, "Failed to trigger backup runs")

    created = [r for r in results if r["status"] == "created"]
    skipped = [r for r in results if r["status"] == "skipped"]

    return {
        "status": "accepted",
        "message": f"{len(created)} run(s) created, {len(skipped)} server(s) skipped.",
        "runs_created": created,
        "runs_skipped": skipped,
    }


# ---------------------------------------------------------------------------
# BackupRun observability endpoints
# ---------------------------------------------------------------------------


@app.get(
    "/backup/runs",
    response_model=list[schemas.BackupRunResponse],
    summary="List recent backup runs",
)
def list_backup_runs(
    status: Optional[str] = Query(
        None,
        description="Filter by status: pending|running|completed|partial_failure|failed",
    ),
    server_id: Optional[int] = Query(None),
    schedule_id: Optional[int] = Query(None),
    since_hours: int = Query(
        24, ge=1, le=168, description="Look back N hours (default 24)"
    ),
    db: Session = Depends(database.get_db),
    _: dict = Depends(verify_jwt),
):
    """
    List BackupRuns from the last N hours.
    Optionally filter by status, server_id, or schedule_id.
    """
    set_txn_id(TXNSource.API)
    try:
        since = datetime.now(app_config.app_zone_info) - timedelta(hours=since_hours)
        q = db.query(models.BackupRun).filter(models.BackupRun.created_at >= since)

        if status:
            q = q.filter(models.BackupRun.status == status)
        if server_id:
            q = q.filter(models.BackupRun.server_id == server_id)
        if schedule_id:
            q = q.filter(models.BackupRun.backup_schedule_id == schedule_id)

        runs = q.order_by(models.BackupRun.created_at.desc()).all()

        # Attach detail rows
        result = []
        for run in runs:
            details = (
                db.query(models.BackupJobDetails)
                .filter(models.BackupJobDetails.backup_run_id == run.id)
                .all()
            )
            run_dict = schemas.BackupRunResponse.model_validate(run)
            run_dict.details = [
                schemas.BackupJobDetailResponse.model_validate(d) for d in details
            ]
            result.append(run_dict)

        return result
    finally:
        db.close()


@app.get(
    "/backup/runs/{run_id}",
    response_model=schemas.BackupRunResponse,
    summary="Get a specific backup run",
)
def get_backup_run(
    run_id: int,
    db: Session = Depends(database.get_db),
    _: dict = Depends(verify_jwt),
):
    set_txn_id(TXNSource.API)
    try:
        run = db.query(models.BackupRun).filter(models.BackupRun.id == run_id).first()
        if not run:
            raise HTTPException(404, "BackupRun not found")

        details = (
            db.query(models.BackupJobDetails)
            .filter(models.BackupJobDetails.backup_run_id == run_id)
            .all()
        )
        result = schemas.BackupRunResponse.model_validate(run)
        result.details = [
            schemas.BackupJobDetailResponse.model_validate(d) for d in details
        ]
        return result
    finally:
        db.close()
