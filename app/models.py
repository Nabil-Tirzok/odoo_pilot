"""Database models for the CICD Orchestrator application."""

from datetime import datetime
from typing import Optional
from sqlalchemy import (
    CheckConstraint,
    Column,
    Float,
    ForeignKey,
    Integer,
    String,
    DateTime,
    JSON,
    Boolean,
    Index,
    Text,
    UniqueConstraint,
)

# pylint: disable=not-callable
from sqlalchemy.orm import Mapped, mapped_column
from sqlalchemy.sql import func
from app.database import Base
from .enums import ModuleSetupStatus, Status, SetupType


class Event(Base):
    __tablename__ = "events"
    id = Column(Integer, primary_key=True, index=True)
    event_data = Column(String, index=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now())


class UserSetup(Base):
    __tablename__ = "user_setups"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, index=True)
    company_name: Mapped[str] = mapped_column(String, unique=True, index=True)
    payload: Mapped[dict] = mapped_column(JSON)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    started_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    completed_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    deletion_started_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    deletion_completed_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    dns_configure_started_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    dns_configure_completed_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    status: Mapped[str] = mapped_column(
        String(50), default=Status.PENDING.value, nullable=False
    )
    setup_type: Mapped[str] = mapped_column(
        String(50), default=SetupType.DEMO.value, nullable=False
    )
    dns: Mapped[str] = mapped_column(String(250), nullable=True)
    dns_setup_status: Mapped[str] = mapped_column(String(50), nullable=True)
    dns_setup_failure_message: Mapped[str] = mapped_column(Text, nullable=True)
    customer_id: Mapped[str] = mapped_column(String, nullable=False)
    server_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    provision_type: Mapped[str] = mapped_column(String(50), nullable=False)

    __table_args__ = (
        Index("idx_user_setups_server_status", "server_id", "status"),
        Index("idx_user_setups_status", "status"),
        Index("idx_user_setups_customer", "customer_id"),
    )


class ModuleSetup(Base):
    __tablename__ = "module_setups"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, index=True)
    user_setup_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("user_setups.id"), nullable=False
    )
    module_name: Mapped[str] = mapped_column(String, index=True)
    status: Mapped[str] = mapped_column(
        String(50), default=ModuleSetupStatus.IN_PROGRESS.value, nullable=False
    )
    started_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    completed_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), onupdate=func.now(), server_default=func.now()
    )

    __table_args__ = (
        Index("idx_module_setups_setup_status", "user_setup_id", "status"),
    )


class Server(Base):
    __tablename__ = "servers"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, index=True)
    name: Mapped[str] = mapped_column(String, unique=True, index=True)
    address: Mapped[str] = mapped_column(String, unique=True, index=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), onupdate=func.now(), server_default=func.now()
    )
    is_active: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    description: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    weight: Mapped[int] = mapped_column(Integer, default=1, nullable=False)
    max_setups: Mapped[int] = mapped_column(Integer, default=20, nullable=False)
    s3_access_key: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    s3_secret_key: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    s3_bucket: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    s3_endpoint: Mapped[Optional[str]] = mapped_column(Text, nullable=True)


class BackupSchedule(Base):
    """
    A recurring backup time slot.

    max_polls:                How many times the heartbeat polls per BackupRun
                              before giving up. e.g. 12 x 5 min = 1 hour window.
    poll_interval_mins:       Minutes between consecutive polls.
    missed_run_recovery_mins: How many minutes AFTER the scheduled time the
                              heartbeat will still create a missed BackupRun.
                              If the gap exceeds this value, the run is considered
                              too stale to recover and is skipped for today.
                              Example: backup_time=01:15, recovery_mins=30 ->
                                heartbeat at 01:44 still creates the run,
                                heartbeat at 01:46 does not.
    """

    __tablename__ = "backup_schedules"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, index=True)
    backup_time: Mapped[str] = mapped_column(String(5), index=True)
    max_polls: Mapped[int] = mapped_column(Integer, default=12, nullable=False)
    poll_interval_mins: Mapped[int] = mapped_column(Integer, default=5, nullable=False)
    missed_run_recovery_mins: Mapped[int] = mapped_column(
        Integer, default=30, nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )

    __table_args__ = (
        Index("idx_backup_schedules_time", "backup_time"),
        UniqueConstraint("backup_time", name="uq_backup_time"),
        CheckConstraint(
            r"backup_time ~ '^[0-2][0-9]:[0-5][0-9]$' AND "
            r"CAST(SUBSTR(backup_time, 1, 2) AS INTEGER) <= 23",
            name="chk_valid_time_format",
        ),
        CheckConstraint("max_polls > 0", name="chk_max_polls_positive"),
        CheckConstraint("poll_interval_mins > 0", name="chk_poll_interval_positive"),
        CheckConstraint(
            "missed_run_recovery_mins > 0", name="chk_recovery_mins_positive"
        ),
    )


class BackupRun(Base):
    """
    One execution of a backup schedule against one server.

    Created by the CronTrigger job (trigger_backup_runs).
    Polled and updated by the heartbeat job (poll_pending_runs).

    Status lifecycle:
        pending  → run was registered but first poll not yet fired
        running  → at least one poll has been attempted, still in progress
        completed       → all DBs backed up successfully
        partial_failure → some DBs succeeded, some failed after max polls
        failed          → all DBs failed OR SSH/API error on every poll

    Crash recovery:
        next_poll_at is set before every poll.  On restart the heartbeat
        queries WHERE status='running' AND next_poll_at <= NOW() and resumes
        any run that was in-flight when the process died.
    """

    __tablename__ = "backup_runs"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, index=True)

    # Which schedule triggered this run — NULL for manually triggered runs
    backup_schedule_id: Mapped[Optional[int]] = mapped_column(
        Integer, ForeignKey("backup_schedules.id"), nullable=True, index=True
    )

    # 'cron' for scheduled runs, 'manual' for API-triggered runs
    trigger_source: Mapped[str] = mapped_column(
        String(20), default="cron", nullable=False
    )
    # Which server this run targets
    server_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("servers.id"), nullable=False, index=True
    )

    # The Odoo backup API job_id — same value is re-posted on every poll
    # (idempotent: re-posting an existing job_id just returns current status)
    job_id: Mapped[str] = mapped_column(String(120), nullable=False)

    # Overall run status
    status: Mapped[str] = mapped_column(String(30), default="pending", nullable=False)

    # Poll tracking — snapshot of schedule values at creation time so
    # changing the schedule mid-run doesn't affect in-flight runs
    max_polls: Mapped[int] = mapped_column(Integer, nullable=False)
    poll_interval_mins: Mapped[int] = mapped_column(Integer, nullable=False)
    polls_done: Mapped[int] = mapped_column(Integer, default=0, nullable=False)

    # Heartbeat uses this column for crash recovery
    next_poll_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True, index=True
    )

    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    completed_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), onupdate=func.now(), server_default=func.now()
    )

    __table_args__ = (
        # Heartbeat query: "give me all running runs that are due"
        Index("idx_backup_runs_status_poll", "status", "next_poll_at"),
        # Idempotency guard: one run per server per schedule per job_id
        # backup_schedule_id can be NULL for manual runs — unique still works per job_id
        UniqueConstraint("server_id", "job_id", name="uq_run_server_job"),
    )


class BackupJobDetails(Base):
    """
    Per-database backup status within a BackupRun.

    One row per (BackupRun, database).

    attempt_logs: JSON array — one entry appended after every poll that
    touches this DB.  Example entry:
        {
            "attempt":     1,
            "status":      "failed",          # or "working" / "done"
            "error":       "pg_dump failed",  # null when status != failed
            "object_name": null,              # S3 path, set when done
            "file_size_mb": null,
            "at":          "2026-03-12T15:05:00+06:00"
        }
    """

    __tablename__ = "backup_job_details"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, index=True)

    backup_run_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("backup_runs.id"), nullable=False, index=True
    )
    # Keep for traceability — tells us which tenant this DB belongs to
    user_setup_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("user_setups.id"), nullable=False
    )
    db_name: Mapped[str] = mapped_column(String(255), nullable=False, index=True)

    # Latest known status from the Odoo API: working | done | failed
    status: Mapped[str] = mapped_column(String(30), default="working", nullable=False)

    # Full history of every poll attempt for this DB
    attempt_logs: Mapped[list] = mapped_column(JSON, default=list, nullable=False)

    # Quick-access final fields (avoids JSON parsing in queries)
    final_object_name: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    file_size_mb: Mapped[Optional[float]] = mapped_column(Float, nullable=True)

    completed_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), onupdate=func.now(), server_default=func.now()
    )

    __table_args__ = (
        Index("idx_backup_job_details_run_status", "backup_run_id", "status"),
    )
