"""CRUD operations for the CICD Orchestrator application.

This module provides functions to interact with the database for managing
`UserSetup` (demo environments) and `Server` (infrastructure nodes).
It also implements logic for selecting bare-metal servers with load balancing.

Features:
    - Create and update `UserSetup` records.
    - Assign servers to setups.
    - Select the next available bare-metal server with load-based scheduling.
    - Retrieve expired demos and lookup helpers for setups/servers.

Caching:
    Server load is cached for 30 seconds to avoid repeated expensive queries
    when selecting the next bare-metal server.
"""

from typing import List, Optional, Tuple
from datetime import datetime
from sqlalchemy.orm import Session
from sqlalchemy import func, text

from app import models, schemas
from app.enums import ModuleSetupStatus, Status, SetupType


# Lock ID for serializing server reservation operations
SERVER_RESERVATION_LOCK_ID = 123456789


def create_setup(
    db: Session, demo_create: schemas.SetupCreate
) -> Tuple[models.UserSetup, bool]:
    """
    Create a new setup (demo environment) in the database.

    If a setup with the same company name already exists, return it.

    Args:
        db (Session): Database session.
        demo_create (schemas.SetupCreate): Setup creation payload.

    Returns:
        models.UserSetup: Newly created or existing setup.
    """
    existing = (
        db.query(models.UserSetup)
        .filter(models.UserSetup.company_name == demo_create.company_name)
        .first()
    )
    if existing:
        return (existing, True)

    db_demo = models.UserSetup(
        company_name=demo_create.company_name,
        payload=demo_create.payload,
        setup_type=demo_create.setup_type.value,
        customer_id=demo_create.customer_id,
        provision_type=demo_create.provision_type.value,
        server_id=demo_create.server_id,
    )
    db.add(db_demo)
    db.commit()
    db.refresh(db_demo)
    return (db_demo, False)


def update_setup_status(
    db: Session, setup_id: int, update_data: schemas.DBUpdateStatusPayload
) -> models.UserSetup | None:
    """
    Update the status of an existing setup.

    Args:
        db (Session): Database session.
        update_data (schemas.DBUpdateStatusPayload): Update payload containing status information.

    Returns:
        models.UserSetup | None: Updated setup, or None if not found.

    Returns:
        models.UserSetup | None: Updated setup, or None if not found.
    """
    db_setup = (
        db.query(models.UserSetup).filter(models.UserSetup.id == setup_id).first()
    )
    if not db_setup:
        return None

    if update_data.dns is not None:
        db_setup.dns = update_data.dns or None  # "" clears it (dns-remove)
    if update_data.status:
        db_setup.status = update_data.status.value
    if update_data.started_at:
        db_setup.started_at = update_data.started_at
    if update_data.completed_at:
        db_setup.completed_at = update_data.completed_at
    if update_data.deletion_started_at:
        db_setup.deletion_started_at = update_data.deletion_started_at
    if update_data.deletion_completed_at:
        db_setup.deletion_completed_at = update_data.deletion_completed_at
    if update_data.dns_configure_started_at:
        db_setup.dns_configure_started_at = update_data.dns_configure_started_at
    if update_data.dns_configure_completed_at:
        db_setup.dns_configure_completed_at = update_data.dns_configure_completed_at
    if update_data.dns_setup_status:
        db_setup.dns_setup_status = update_data.dns_setup_status.value
    if update_data.dns_setup_failure_message is not None:
        db_setup.dns_setup_failure_message = update_data.dns_setup_failure_message

    db.commit()
    db.refresh(db_setup)
    return db_setup


def assign_server_to_setup(
    db: Session,
    id: int,
    server_id: int,
) -> models.UserSetup | None:
    """
    Assign a server to a user setup.

    Args:
        db (Session): Database session.
        id (int): ID of the UserSetup record.
        server_id (int): ID of the Server to assign.

    Returns:
        models.UserSetup | None: Updated UserSetup, or None if not found.
    """
    db_setup = db.query(models.UserSetup).filter(models.UserSetup.id == id).first()
    if not db_setup:
        return None

    db_setup.server_id = server_id
    db.commit()
    db.refresh(db_setup)
    return db_setup


def get_expired_demos(db: Session, before: datetime) -> list[models.UserSetup]:
    """
    Fetch all demo setups created before a given timestamp.

    Args:
        db (Session): Database session.
        before (datetime): Threshold for expiration.

    Returns:
        list[models.UserSetup]: Expired demo setups.
    """
    return (
        db.query(models.UserSetup)
        .filter(
            models.UserSetup.created_at < before,
            models.UserSetup.setup_type == SetupType.DEMO.value,
            models.UserSetup.status != Status.DELETED.value,
        )
        .all()
    )


def get_setup_by_company(db: Session, company_name: str) -> Optional[models.UserSetup]:
    """
    Fetch a setup by company name.

    Args:
        db (Session): Database session.
        company_name (str): Company/sub-domain name.

    Returns:
        Optional[models.UserSetup]: Matching setup or None.
    """
    return (
        db.query(models.UserSetup)
        .filter(models.UserSetup.company_name == company_name)
        .first()
    )


def get_server_by_id(db: Session, server_id: int) -> Optional[models.Server]:
    """
    Fetch a server by its ID.

    Args:
        db (Session): Database session.
        server_id (int): ID of the server.

    Returns:
        Optional[models.Server]: Matching server or None.
    """
    return db.query(models.Server).filter(models.Server.id == server_id).first()


def get_server_by_company_name(
    db: Session, company_name: str
) -> Optional[models.Server]:
    """
    Fetch the server associated with a company by company name.

    This joins UserSetup and Server tables to find the server assigned to the given company.

    Args:
        db (Session): Database session.
        company_name (str): Company/sub-domain name.

    Returns:
        Optional[models.Server]: Server assigned to the company, or None if not found or no server assigned.
    """
    return (
        db.query(models.Server)
        .join(models.UserSetup, models.UserSetup.server_id == models.Server.id)
        .filter(models.UserSetup.company_name == company_name)
        .first()
    )


def reserve_server_slot(db: Session) -> Optional[int]:
    """
    Atomically reserve a slot on the least-loaded active server.

    Uses BLOCKING advisory lock to serialize all reservations.
    Counts PENDING + STARTING + RUNNING setups.

    CRITICAL: This function does NOT commit. The caller MUST commit
    after creating the setup to maintain atomicity.

    Returns:
        server_id if capacity available, None otherwise
    """

    # 🔒 STEP 1: Acquire BLOCKING advisory lock
    # All concurrent requests will WAIT here in a queue
    db.execute(
        text("SELECT pg_advisory_xact_lock(:lock_id)"),
        {"lock_id": SERVER_RESERVATION_LOCK_ID},
    )

    # Now we're the ONLY request processing - all others are waiting

    # 🔒 STEP 2: Count active setups (Pending + Starting + Running)
    ACTIVE_STATUSES = [
        Status.PENDING.value,
        Status.STARTING.value,
        Status.RUNNING.value,
    ]

    subq = (
        db.query(
            models.UserSetup.server_id,
            func.count(models.UserSetup.id).label(
                "active_count"
            ),  # pylint: disable=not-callable
        )
        .filter(
            models.UserSetup.server_id.isnot(None),
            models.UserSetup.status.in_(ACTIVE_STATUSES),
        )
        .group_by(models.UserSetup.server_id)
        .subquery()
    )

    server_loads = (
        db.query(
            models.Server.id,
            models.Server.weight,
            models.Server.max_setups,
            func.coalesce(subq.c.active_count, 0).label("current_count"),
        )
        .outerjoin(subq, models.Server.id == subq.c.server_id)
        .filter(models.Server.is_active.is_(True))
        .all()
    )

    if not server_loads:
        return None

    # 🔒 STEP 3: Filter servers with available capacity
    candidates = [s for s in server_loads if s.current_count < s.max_setups]

    if not candidates:
        return None

    # 🔒 STEP 4: Pick least-loaded server
    best = min(candidates, key=lambda s: s.current_count / (s.weight or 1))

    # 🔒 STEP 5: Update server timestamp (marks reservation)
    db.execute(
        text("UPDATE servers SET updated_at = NOW() WHERE id = :server_id"),
        {"server_id": best.id},
    )

    # ⚠️ DO NOT COMMIT HERE!
    # The advisory lock stays held until caller commits
    # This keeps reservation + setup creation atomic

    return best.id


def create_module_setup(
    db: Session,
    user_setup_id: int,
    module_name: str,
    status: ModuleSetupStatus,
    started_at: datetime,
) -> models.ModuleSetup:
    """Create a new module setup record."""
    db_module = models.ModuleSetup(
        user_setup_id=user_setup_id,
        module_name=module_name,
        status=status.value,
        started_at=started_at,
    )
    db.add(db_module)
    db.flush()  # Get ID without committing
    return db_module


def get_module_setups_by_user_setup_id(
    db: Session, user_setup_id: int
) -> List[models.ModuleSetup]:
    """Get all module setups for a given user setup."""
    return (
        db.query(models.ModuleSetup)
        .filter(models.ModuleSetup.user_setup_id == user_setup_id)
        .all()
    )


def update_module_setup(
    db: Session,
    module_setup_id: int,
    started_at: Optional[datetime] = None,
    completed_at: Optional[datetime] = None,
    status: Optional[ModuleSetupStatus] = None,
) -> models.ModuleSetup:
    """Update module setup record."""
    db_module = (
        db.query(models.ModuleSetup)
        .filter(models.ModuleSetup.id == module_setup_id)
        .first()
    )

    if db_module is None:
        raise ValueError(f"ModuleSetup with id {module_setup_id} not found")

    if started_at:
        db_module.started_at = started_at
    if completed_at:
        db_module.completed_at = completed_at
    if status:
        db_module.status = status.value

    db.add(db_module)
    return db_module


def update_server_backup_config(
    db: Session,
    server_id: int,
    s3_access_key_enc: str,
    s3_secret_key_enc: str,
    s3_bucket: str,
    s3_endpoint: str,
) -> models.Server:
    """Update server backup configuration."""
    db_server = db.query(models.Server).filter(models.Server.id == server_id).first()
    if not db_server:
        raise ValueError(f"Server with id {server_id} not found")

    db_server.s3_access_key = s3_access_key_enc
    db_server.s3_secret_key = s3_secret_key_enc
    db_server.s3_bucket = s3_bucket
    db_server.s3_endpoint = s3_endpoint

    db.add(db_server)
    db.commit()
    db.refresh(db_server)
    return db_server
