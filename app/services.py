"""Service layer for managing setup lifecycle operations with explicit error handling."""

import logging
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Optional, List, Callable, TypeVar, ParamSpec

from sqlalchemy.orm import Session

from app.database import get_background_db
from app.enums import (
    DnsConfigureStatus,
    ModuleSetupStatus,
    ProvisionType,
    ServiceType,
    Status,
    AllowedStatusType,
)
from app.logging_config import set_txn_id
from app.provision_policy import provisioning_strategy
from app.notify_odoo import notify_status
from app import crud, models, schemas
from app.config import config as app_config

logger = logging.getLogger(__name__)

# Type variables for generic context manager
P = ParamSpec("P")
R = TypeVar("R")


@contextmanager
def service_operation(
    company: str,
    callback_url: str,
    service_type: ServiceType,
    txn_id: str,
    get_fallback_status: Callable[[], AllowedStatusType] | None = None,
):
    """
    Context manager for service operations with automatic error handling.

    Handles:
    - Transaction ID setting
    - Database session lifecycle
    - Error logging and status fallback
    - External notifications on failure

    Args:
        company: Target company/subdomain
        callback_url: URL for status notifications
        service_type: Type of service operation
        txn_id: Transaction ID for logging
        get_fallback_status: Callable to determine fallback status at runtime
    """
    set_txn_id(txn_id=txn_id)
    db = get_background_db()

    try:
        yield db
        db.commit()
    except Exception as exc:
        db.rollback()
        logger.exception("Service operation failed for %s: %s", company, str(exc))

        fallback_status = (
            get_fallback_status() if get_fallback_status else Status.UNKNOWN_ERROR
        )
        _handle_failure(
            db=db,
            company=company,
            fallback_status=fallback_status,
            callback_url=callback_url,
            service_type=service_type,
        )
        raise  # Re-raise after handling for upstream visibility
    finally:
        db.close()


def _handle_failure(
    db: Session,
    company: str,
    fallback_status: AllowedStatusType,
    callback_url: str,
    service_type: ServiceType,
) -> None:
    """Centralized failure handling for status updates and notifications."""
    now = datetime.now(app_config.app_zone_info)
    update_data = schemas.DBUpdateStatusPayload()

    if isinstance(fallback_status, Status):
        update_data.status = fallback_status
        if fallback_status == Status.CLEANUP_FAILED:
            update_data.deletion_completed_at = now
        else:
            update_data.completed_at = now
    elif isinstance(fallback_status, DnsConfigureStatus):
        update_data.dns_setup_status = fallback_status
        update_data.dns_configure_completed_at = now

    # Update status in database
    SetupService.update_status(
        db=db,
        company=company,
        update_data=update_data,
    )

    # Notify external system
    notify_status(
        sub_domain=company,
        status=fallback_status.value,
        callback_url=callback_url,
        service_type=service_type.value,
    )


class SetupService:
    """Service class for orchestrating setup lifecycle operations."""

    @staticmethod
    def update_status(
        db: Session,
        company: str,
        update_data: schemas.DBUpdateStatusPayload,
    ) -> Optional[models.UserSetup]:
        """Update status of a UserSetup record."""
        setup = crud.get_setup_by_company(db, company)
        if not setup:
            logger.warning("No UserSetup found for company: %s", company)
            return None

        return crud.update_setup_status(
            db=db,
            setup_id=setup.id,
            update_data=update_data,
        )

    @staticmethod
    def launch_setup(
        company: str,
        master: str,
        password: str,
        login: str,
        callback_url: str,
        provision_type: ProvisionType,
        txn_id: str,
        is_prod: bool,
        server_id: Optional[int] = None,
    ) -> None:
        """Launch a new demo/prod setup with dynamic failure handling."""
        # Determine fallback status dynamically
        failed_status = Status.PROD_FAILED if is_prod else Status.DEMO_FAILED
        service_type = ServiceType.PROD_SETUP if is_prod else ServiceType.DEMO_SETUP

        with service_operation(
            company=company,
            callback_url=callback_url,
            service_type=service_type,
            txn_id=txn_id,
            get_fallback_status=lambda: failed_status,
        ) as db:
            _validate_provision_type(provision_type, server_id)
            server = _get_server(db, server_id, company) if server_id else None

            # Get provisioning strategy
            provisioned_service = provisioning_strategy.get_strategy(
                provision_type=provision_type,
                host=server.address if server else None,
            )

            # Start workflow
            SetupService.update_status(
                db=db,
                company=company,
                update_data=schemas.DBUpdateStatusPayload(
                    status=Status.STARTING,
                    started_at=datetime.now(app_config.app_zone_info),
                ),
            )
            notify_status(
                sub_domain=company,
                status=Status.STARTING.value,
                callback_url=callback_url,
                service_type=service_type.value,
            )

            # Execute creation
            result = provisioned_service.create(
                company, master, password=password, login=login
            )
            logger.info("Creation result: %s", result)
            new_status = Status.RUNNING if result["success"] else failed_status

            SetupService.update_status(
                db=db,
                company=company,
                update_data=schemas.DBUpdateStatusPayload(
                    status=new_status,
                    completed_at=datetime.now(app_config.app_zone_info),
                ),
            )
            notify_status(
                sub_domain=company,
                status=new_status.value,
                callback_url=callback_url,
                service_type=service_type.value,
            )

    @staticmethod
    def cleanup_setup(
        company: str,
        provision_type: ProvisionType,
        callback_url: str,
        txn_id: str,
    ) -> None:
        """Clean up an existing setup."""
        with service_operation(
            company=company,
            callback_url=callback_url,
            service_type=ServiceType.CLEANUP,
            txn_id=txn_id,
            get_fallback_status=lambda: Status.CLEANUP_FAILED,
        ) as db:
            existing_setup = crud.get_setup_by_company(db, company)
            if not existing_setup:
                raise ValueError(f"No setup found for company: {company}")

            _validate_provision_type(provision_type, existing_setup.server_id)
            server = _get_server(db, existing_setup.server_id, company)  # type: ignore

            provisioned_service = provisioning_strategy.get_strategy(
                provision_type=provision_type,
                host=server.address,
            )

            # Start workflow
            SetupService.update_status(
                db=db,
                company=company,
                update_data=schemas.DBUpdateStatusPayload(
                    status=Status.STARTING,
                    started_at=datetime.now(app_config.app_zone_info),
                ),
            )
            notify_status(
                sub_domain=company,
                status=Status.STARTING.value,
                callback_url=callback_url,
                service_type=ServiceType.CLEANUP.value,
            )

            # Execute deletion
            result = provisioned_service.delete(company)
            new_status = Status.DELETED if result["success"] else Status.CLEANUP_FAILED

            SetupService.update_status(
                db=db,
                company=company,
                update_data=schemas.DBUpdateStatusPayload(
                    status=new_status,
                    completed_at=datetime.now(app_config.app_zone_info),
                ),
            )
            notify_status(
                sub_domain=company,
                status=new_status.value,
                callback_url=callback_url,
                service_type=ServiceType.CLEANUP.value,
            )

    @staticmethod
    def clone_setup(
        source: str,
        target: str,
        password: str,
        login: str,
        callback_url: str,
        provision_type: ProvisionType,
        txn_id: str,
    ) -> None:
        """Clone an existing setup to a new target."""
        with service_operation(
            company=target,
            callback_url=callback_url,
            service_type=ServiceType.CLONE,
            txn_id=txn_id,
            get_fallback_status=lambda: Status.CLONING_FAILED,
        ) as db:
            target_setup = crud.get_setup_by_company(db, target)
            if not target_setup:
                raise ValueError(f"No setup found for target company: {target}")

            _validate_provision_type(provision_type, target_setup.server_id)
            server = _get_server(db, target_setup.server_id, target)  # type: ignore

            provisioned_service = provisioning_strategy.get_strategy(
                provision_type=provision_type,
                host=server.address,
            )

            # Start workflow
            SetupService.update_status(
                db=db,
                company=target,
                update_data=schemas.DBUpdateStatusPayload(
                    status=Status.STARTING,
                    started_at=datetime.now(app_config.app_zone_info),
                ),
            )
            notify_status(
                sub_domain=target,
                status=Status.STARTING.value,
                callback_url=callback_url,
                service_type=ServiceType.CLONE.value,
            )

            # Execute clone
            result = provisioned_service.clone(
                source, target, password=password, login=login
            )
            new_status = Status.RUNNING if result["success"] else Status.CLONING_FAILED

            SetupService.update_status(
                db=db,
                company=target,
                update_data=schemas.DBUpdateStatusPayload(
                    status=new_status,
                    completed_at=datetime.now(app_config.app_zone_info),
                    dns=result.get("dns"),
                ),
            )
            notify_status(
                sub_domain=target,
                status=new_status.value,
                callback_url=callback_url,
                service_type=ServiceType.CLONE.value,
            )

    @staticmethod
    def install_modules(
        company: str,
        modules: List[str],
        server_id: int,
        provision_type: ProvisionType,
        txn_id: str,
        callback_url: str,
    ) -> None:
        """Idempotent module installation with CORRECT result structure handling."""
        with service_operation(
            company=company,
            callback_url=callback_url,
            service_type=ServiceType.MODULE_INSTALL,
            txn_id=txn_id,
            get_fallback_status=lambda: Status.UNKNOWN_ERROR,
        ) as db:
            # Get setup entities
            server = _get_server(db, server_id, company)
            user_setup = crud.get_setup_by_company(db, company)
            if not user_setup:
                raise ValueError(f"Setup not found for company: {company}")

            provisioned_service = provisioning_strategy.get_strategy(
                provision_type=provision_type,
                host=server.address,
            )

            notify_status(
                sub_domain=company,
                status=Status.STARTING.value,
                callback_url=callback_url,
                service_type=ServiceType.MODULE_INSTALL.value,
            )

            # 1. GET EXISTING MODULE RECORDS FIRST
            existing_records = crud.get_module_setups_by_user_setup_id(
                db, user_setup.id
            )
            existing_by_name = {
                record.module_name: record for record in existing_records
            }

            # 2. PREPARE MODULE STATES (idempotent handling)
            modules_to_install = []
            module_records = {}
            now = datetime.now(app_config.app_zone_info)
            skipped_modules = {}

            for module_name in modules:
                if module_name in existing_by_name:
                    record = existing_by_name[module_name]
                    if record.status == ModuleSetupStatus.INSTALLED:
                        skipped_modules[module_name] = {
                            "status": "success",
                            "action": "skipped",
                            "message": "Already installed",
                        }
                        continue

                    # Reset failed/in-progress records
                    if record.status in [
                        ModuleSetupStatus.FAILED,
                        ModuleSetupStatus.IN_PROGRESS,
                    ]:
                        crud.update_module_setup(
                            db=db,
                            module_setup_id=record.id,
                            started_at=now,
                            status=ModuleSetupStatus.IN_PROGRESS,
                            completed_at=None,
                        )
                        modules_to_install.append(module_name)
                        module_records[module_name] = record
                else:
                    # Create new record ONLY for new modules
                    new_record = crud.create_module_setup(
                        db=db,
                        user_setup_id=user_setup.id,
                        module_name=module_name,
                        status=ModuleSetupStatus.IN_PROGRESS,
                        started_at=now,
                    )
                    db.commit()
                    modules_to_install.append(module_name)
                    module_records[module_name] = new_record

            db.commit()

            # 3. EXECUTE INSTALLATION (with CORRECT result extraction)
            installation_results = {}
            overall_success = True
            overall_error = None

            if modules_to_install:
                logger.info("⚙️ Installing modules: %s", modules_to_install)
                result = provisioned_service.install_modules(
                    company=company, modules=modules_to_install
                )

                # 🔥 CRITICAL FIX: Extract results from ACTUAL JSON structure
                # Check top-level success
                if not result.get("success", False):
                    overall_success = False
                    # Get module-specific error if available
                    module_result = result.get("results", {}).get("module", {})
                    overall_error = module_result.get("error") or result.get(
                        "errors", {}
                    ).get("module", "Unknown error")
                    logger.error("❌ Overall installation failed: %s", overall_error)
                else:
                    # Extract per-module results from CORRECT NESTED PATH
                    module_result = result.get("results", {}).get("module", {})
                    installation_results = module_result.get("details", {})
                    logger.info("📦 Installation results: %s", installation_results)
            else:
                logger.info("⏭️ No modules need installation for %s", company)

            # 4. UPDATE RECORDS WITH RESULTS (using CORRECT data)
            completed_at = datetime.now(app_config.app_zone_info)
            any_failed = False
            final_results = {}

            # Handle overall failure case
            if not overall_success:
                for module_name, record in module_records.items():
                    crud.update_module_setup(
                        db=db,
                        module_setup_id=record.id,
                        completed_at=completed_at,
                        status=ModuleSetupStatus.FAILED,
                    )
                    final_results[module_name] = {
                        "status": "error",
                        "error": overall_error,
                    }
                    any_failed = True

            # Handle per-module results
            else:
                for module_name, record in module_records.items():
                    # Get module-specific result (default to failure if missing)
                    module_result = installation_results.get(
                        module_name,
                        {"status": "error", "error": "No result returned for module"},
                    )

                    # Determine status from ACTUAL result structure
                    if module_result.get("status") == "success":
                        status = ModuleSetupStatus.INSTALLED
                    else:
                        status = ModuleSetupStatus.FAILED
                        any_failed = True

                    crud.update_module_setup(
                        db=db,
                        module_setup_id=record.id,
                        completed_at=completed_at,
                        status=status,
                    )

                    # Preserve full result structure
                    final_results[module_name] = module_result

            # Add skipped modules to results
            final_results.update(skipped_modules)
            db.commit()

            # 5. DETERMINE OVERALL STATUS
            if not overall_success:
                overall_status = Status.UNKNOWN_ERROR
            elif not modules_to_install:
                overall_status = Status.NO_ACTION_NEEDED
            elif any_failed:
                overall_status = Status.PARTIAL_FAILURE
            else:
                overall_status = Status.PROCESS_COMPLETED

            # 6. NOTIFY WITH CORRECT STRUCTURE
            notify_status(
                sub_domain=company,
                status=overall_status.value,
                module_details={
                    "requested_modules": modules,
                    "processed_modules": modules_to_install,
                    "skipped_modules": list(skipped_modules.keys()),
                    "results": final_results,
                },
                callback_url=callback_url,
                service_type=ServiceType.MODULE_INSTALL.value,
            )

    @staticmethod
    def configure_dns(
        company: str,
        custom_domain: str,
        callback_url: str,
        provision_type: ProvisionType,
        txn_id: str,
        server_id: int,
    ) -> None:
        """Serve a company's custom domain (nginx, HTTPS, web.base.url)."""
        SetupService._run_custom_domain(
            ServiceType.DNS_SETUP, company, custom_domain, callback_url,
            provision_type, txn_id, server_id,
        )

    @staticmethod
    def remove_dns(
        company: str,
        custom_domain: str,
        callback_url: str,
        provision_type: ProvisionType,
        txn_id: str,
        server_id: int,
    ) -> None:
        """Stop serving a company's custom domain; it stays on its subdomain."""
        SetupService._run_custom_domain(
            ServiceType.DNS_REMOVE, company, custom_domain, callback_url,
            provision_type, txn_id, server_id,
        )

    @staticmethod
    def _run_custom_domain(
        service_type: ServiceType,
        company: str,
        custom_domain: str,
        callback_url: str,
        provision_type: ProvisionType,
        txn_id: str,
        server_id: int,
    ) -> None:
        """
        Shared flow of dns-setup / dns-remove: mark started, run the strategy,
        store the outcome and call the portal back with 'DNS OK' or 'DNS failed'.
        On failure the reason goes back in module_details {"error": ...}.
        """
        removing = service_type == ServiceType.DNS_REMOVE
        with service_operation(
            company=company,
            callback_url=callback_url,
            service_type=service_type,
            txn_id=txn_id,
            get_fallback_status=lambda: DnsConfigureStatus.DNS_FAILED,
        ) as db:
            _validate_provision_type(provision_type, server_id)
            server = _get_server(db, server_id, company)

            SetupService.update_status(
                db=db,
                company=company,
                update_data=schemas.DBUpdateStatusPayload(
                    dns_setup_status=DnsConfigureStatus.DNS_INITIALIZING,
                    dns_configure_started_at=datetime.now(app_config.app_zone_info),
                ),
            )
            notify_status(
                sub_domain=company,
                status=DnsConfigureStatus.DNS_INITIALIZING.value,
                callback_url=callback_url,
                service_type=service_type.value,
            )

            strategy = provisioning_strategy.get_strategy(
                provision_type=provision_type,
                host=server.address,
            )
            try:
                if removing:
                    result = strategy.remove_custom_dns(company=company, custom_domain=custom_domain)
                else:
                    result = strategy.set_custom_dns(company=company, custom_domain=custom_domain)
            except Exception as exc:  # report the reason to the portal, not only "DNS failed"
                logger.exception("%s %s for %s crashed", service_type.value, custom_domain, company)
                result = {"status": "error", "error": f"{type(exc).__name__}: {exc}"}

            ok = result.get("status") == "success"
            setup_status = DnsConfigureStatus.DNS_OK if ok else DnsConfigureStatus.DNS_FAILED
            update = schemas.DBUpdateStatusPayload(
                dns_setup_status=setup_status,
                dns_configure_completed_at=datetime.now(app_config.app_zone_info),
                dns_setup_failure_message="" if ok else result.get("error"),
            )
            if ok:
                # dns-remove: "" clears the stored domain
                update.dns = "" if removing else custom_domain
            SetupService.update_status(db=db, company=company, update_data=update)

            notify_status(
                sub_domain=company,
                status=setup_status.value,
                callback_url=callback_url,
                module_details=None if ok else {"error": result.get("error") or "unknown error"},
                service_type=service_type.value,
            )
            logger.info(
                "%s %s for %s: %s (%s)",
                service_type.value, custom_domain, company, setup_status.value,
                "; ".join(result.get("steps") or []),
            )


# --- Helper Functions (Private) ---
def _validate_provision_type(
    provision_type: ProvisionType, server_id: Optional[int]
) -> None:
    """Validate provision type and required parameters."""
    if provision_type == ProvisionType.KUBERNETES:
        raise NotImplementedError("KUBERNETES provision type is not supported")

    if provision_type == ProvisionType.BARE_METAL and server_id is None:
        raise ValueError("server_id is required for BARE_METAL provision type")


def _get_server(db: Session, server_id: int, company: str) -> models.Server:
    """Get server by ID with validation."""
    server = crud.get_server_by_id(db, server_id)
    if not server:
        raise ValueError(f"Invalid server_id {server_id} for company {company}")
    logger.info(
        "Using server %s at %s for company %s", server.id, server.address, company
    )
    return server
