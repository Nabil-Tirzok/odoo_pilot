"""Schema definitions for the CICD Orchestrator application.

This module defines Pydantic models for validating and structuring data, such as
RabbitMQ event payloads, before processing or storing in the database.
"""

from datetime import datetime
from typing import Dict, Any, List, Optional, Union
from pydantic import BaseModel, ConfigDict, field_validator, Field
from .enums import DnsConfigureStatus, ProvisionType, Status, SetupType


class EventCreate(BaseModel):
    """Schema for creating a new event from a RabbitMQ message.

    Attributes:
        event_data (str): The decoded payload of the RabbitMQ message.
    """

    event_data: str


class CreateSetupPayload(BaseModel):
    company_name: str
    master_db: str
    password: str
    customer_id: str
    login: str
    callback_url: str
    provision_type: ProvisionType
    is_prod: bool = False
    model_config = ConfigDict(extra="allow")


class CloneSetupPayload(BaseModel):
    old_sub_domain: str
    new_sub_domain: str
    password: str
    login: str
    customer_id: str
    callback_url: str
    provision_type: ProvisionType


class DeleteSetupPayload(BaseModel):
    sub_domain: str
    callback_url: str


class SetupCreate(BaseModel):
    company_name: str
    payload: Dict[str, Any]
    setup_type: SetupType = SetupType.DEMO
    customer_id: str
    provision_type: ProvisionType
    server_id: int | None = None


class DemoSetup(BaseModel):
    id: int
    company_name: str
    payload: Dict[str, Any]
    created_at: datetime
    started_at: datetime | None = None
    completed_at: datetime | None = None
    status: Status
    provision_type: ProvisionType

    model_config = ConfigDict(from_attributes=True)


class ModuleInstallPayload(BaseModel):
    company_name: str
    modules: List[str]
    callback_url: str
    provision_type: ProvisionType


class DBUpdateStatusPayload(BaseModel):
    status: Optional[Status] = None
    dns: Optional[str] = None
    dns_setup_status: Optional[DnsConfigureStatus] = None
    dns_setup_failure_message: Optional[str] = None
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    deletion_started_at: Optional[datetime] = None
    deletion_completed_at: Optional[datetime] = None
    dns_configure_started_at: Optional[datetime] = None
    dns_configure_completed_at: Optional[datetime] = None


class DnsSetupPayload(BaseModel):
    """Body of dns-setup and dns-remove."""

    company_name: str
    custom_domain: str
    callback_url: str
    provision_type: ProvisionType

    @field_validator("custom_domain")
    @classmethod
    def _valid_domain(cls, value: str) -> str:
        # the domain ends up in nginx configs and shell commands: only a plain host name
        from app.provision_policy.baremetal_provisioning.custom_domain import (
            CustomDomainError,
            validate_domain,
        )

        try:
            return validate_domain(value)
        except CustomDomainError as exc:
            raise ValueError(str(exc)) from exc


class BackupConfigPayload(BaseModel):
    s3_access_key: str
    s3_secret_key: str
    s3_bucket: str
    s3_endpoint: str
    server_id: int


class BackupScheduleCreate(BaseModel):
    backup_time: str = Field(..., pattern=r"^\d{2}:\d{2}$", example="15:00")
    max_polls: int = Field(
        default=12, ge=1, le=288, description="Max poll attempts (1–288)"
    )
    poll_interval_mins: int = Field(
        default=5, ge=1, le=60, description="Minutes between polls (1–60)"
    )
    missed_run_recovery_mins: int = Field(
        default=30,
        ge=1,
        le=1440,
        description=(
            "How many minutes after the scheduled time the heartbeat will still "
            "create a missed run. 1–1440 (max 24 h). Default 30."
        ),
    )

    @field_validator("backup_time")
    @classmethod
    def validate_time(cls, v: str) -> str:
        h, m = map(int, v.split(":"))
        if not (0 <= h <= 23 and 0 <= m <= 59):
            raise ValueError("backup_time must be a valid HH:MM (00:00–23:59)")
        return v


class BackupScheduleUpdate(BaseModel):
    backup_time: Optional[str] = Field(None, pattern=r"^\d{2}:\d{2}$")
    max_polls: Optional[int] = Field(None, ge=1, le=288)
    poll_interval_mins: Optional[int] = Field(None, ge=1, le=60)
    missed_run_recovery_mins: Optional[int] = Field(None, ge=1, le=1440)

    @field_validator("backup_time")
    @classmethod
    def validate_time(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return v
        h, m = map(int, v.split(":"))
        if not (0 <= h <= 23 and 0 <= m <= 59):
            raise ValueError("backup_time must be a valid HH:MM")
        return v


class BackupScheduleResponse(BaseModel):
    id: int
    backup_time: str
    max_polls: int
    poll_interval_mins: int
    missed_run_recovery_mins: int
    updated_at: datetime

    model_config = {"from_attributes": True}


class BackupJobDetailResponse(BaseModel):
    id: int
    db_name: str
    status: str
    attempt_logs: list
    final_object_name: Optional[str]
    file_size_mb: Optional[float]
    completed_at: Optional[datetime]
    created_at: datetime
    updated_at: datetime

    model_config = {"from_attributes": True}


class BackupRunResponse(BaseModel):
    id: int
    backup_schedule_id: Optional[int]  # None for manual runs
    server_id: int
    job_id: str
    status: str
    trigger_source: str  # 'cron' | 'manual'
    max_polls: int
    poll_interval_mins: int
    polls_done: int
    next_poll_at: Optional[datetime]
    started_at: datetime
    completed_at: Optional[datetime]
    created_at: datetime
    updated_at: datetime
    details: list[BackupJobDetailResponse] = []

    model_config = {"from_attributes": True}


class ManualTriggerRequest(BaseModel):
    server_ids: Optional[list[int]] = Field(
        default=None,
        description="Server IDs to target. Omit or pass [] to target ALL eligible servers.",
    )
    max_polls: int = Field(
        default=12,
        ge=1,
        le=288,
        description="Max poll attempts before giving up.",
    )
    poll_interval_mins: int = Field(
        default=5,
        ge=1,
        le=60,
        description="Minutes between consecutive polls.",
    )
    label: str = Field(
        default="manual",
        max_length=40,
        pattern=r"^[a-zA-Z0-9_-]+$",
        description="Short label embedded in job_id for traceability (alphanumeric, _ -).",
    )


class RabbitMQMessage(BaseModel):
    """Base RabbitMQ message schema."""

    action: str  # 'create_setup', 'delete_setup', 'clone_setup', 'install_modules', 'dns_setup'
    txn_id: str
    payload: Union[
        CreateSetupPayload,
        DeleteSetupPayload,
        CloneSetupPayload,
        ModuleInstallPayload,
        DnsSetupPayload,
    ]
