import logging
from typing import Dict, Any
from concurrent.futures import ThreadPoolExecutor
from sqlalchemy.orm import Session

from app import crud, schemas, services
from app.database import SessionLocal
from app.enums import DnsConfigureStatus, ProvisionType, ServiceType, SetupType, Status
from app.notify_odoo import notify_status
from app.logging_config import set_txn_id, TXNSource

logger = logging.getLogger(__name__)

# Dedicated thread pool for executing long‑running tasks from RabbitMQ.
# This prevents blocking the consumer thread.
_task_executor = ThreadPoolExecutor(max_workers=5, thread_name_prefix="RabbitMQTask")


class RabbitMQHandler:
    """Handles incoming RabbitMQ messages and executes corresponding actions."""

    @staticmethod
    def handle_message(message: Dict[str, Any]):
        """Process incoming RabbitMQ messages."""
        try:
            action = message.get("action")
            txn_id = message.get("txn_id")
            payload_data = message.get("payload")

            if not action or not payload_data:
                logger.error(f"Invalid message format: {message}")
                return

            # Set transaction ID for logging
            set_txn_id(TXNSource.RABBITMQ)

            db = SessionLocal()
            try:
                if action == "create-setup":
                    payload = schemas.CreateSetupPayload(**payload_data)
                    RabbitMQHandler._handle_create_setup(payload, db, txn_id)
                elif action == "delete-setup":
                    payload = schemas.DeleteSetupPayload(**payload_data)
                    RabbitMQHandler._handle_delete_setup(payload, db, txn_id)
                elif action == "clone-setup":
                    payload = schemas.CloneSetupPayload(**payload_data)
                    RabbitMQHandler._handle_clone_setup(payload, db, txn_id)
                elif action == "install-modules":
                    payload = schemas.ModuleInstallPayload(**payload_data)
                    RabbitMQHandler._handle_install_modules(payload, db, txn_id)
                elif action == "dns-setup":
                    payload = schemas.DnsSetupPayload(**payload_data)
                    RabbitMQHandler._handle_dns_setup(payload, db, txn_id)
                elif action == "dns-remove":
                    payload = schemas.DnsSetupPayload(**payload_data)
                    RabbitMQHandler._handle_dns_setup(payload, db, txn_id, remove=True)
                else:
                    logger.error(f"Unknown action: {action}")
            finally:
                db.close()

        except Exception as e:
            logger.exception(f"Error handling RabbitMQ message: {e}")

    # ------------------------------------------------------------------
    # Create Setup
    # ------------------------------------------------------------------
    @staticmethod
    def _handle_create_setup(
        payload: schemas.CreateSetupPayload,
        db: Session,
        txn_id: str,
    ):
        """Handle create setup from RabbitMQ."""
        company_name = payload.company_name.strip()
        logger.info(f"RabbitMQ: Create-setup requested for company={company_name}")

        if not payload.master_db.strip():
            logger.error(
                f"RabbitMQ: master_db must not be empty for company={company_name}"
            )
            return

        try:
            if payload.provision_type == ProvisionType.KUBERNETES:
                logger.error("RabbitMQ: KUBERNETES provision type is not supported")
                return

            elif payload.provision_type == ProvisionType.BARE_METAL:
                server_id = crud.reserve_server_slot(db)

                if server_id is None:
                    logger.warning(
                        f"RabbitMQ: No server capacity for company={company_name}"
                    )
                    db.rollback()
                    return

                logger.info(
                    f"RabbitMQ: Reserved server_id={server_id} for company={company_name}"
                )

                db_login = payload.login.strip()
                db_password = payload.password.strip()
                db_payload = payload.model_dump(exclude={"password"})
                callback_url = payload.callback_url.strip()
                is_prod = payload.is_prod
                setup_type = SetupType.PROD if is_prod else SetupType.DEMO

                new_setup, already_exists = crud.create_setup(
                    db,
                    schemas.SetupCreate(
                        company_name=company_name,
                        payload=db_payload,
                        setup_type=setup_type,
                        customer_id=payload.customer_id,
                        provision_type=payload.provision_type,
                        server_id=server_id,
                    ),
                )

                db.commit()
                db.refresh(new_setup)

                if already_exists:
                    logger.info(
                        f"RabbitMQ: setup id={new_setup.id} for company={company_name} "
                        f"on server={server_id} already exists, is in {new_setup.status} state"
                    )
                    if new_setup.status in [
                        Status.DELETED.value,
                        Status.PROD_FAILED.value,
                        Status.UNKNOWN_ERROR.value,
                        Status.DEMO_FAILED.value,
                    ]:
                        logger.info(
                            f"RabbitMQ: Reassigning setup id={new_setup.id} "
                            f"to new server_id={server_id} (was {new_setup.server_id})"
                        )
                        new_setup.server_id = server_id
                        db.add(new_setup)
                        db.commit()
                        db.refresh(new_setup)

                        # Submit launch_setup to thread pool
                        _task_executor.submit(
                            services.SetupService.launch_setup,
                            company=company_name,
                            master=payload.master_db,
                            password=db_password,
                            login=db_login,
                            callback_url=callback_url,
                            provision_type=payload.provision_type,
                            txn_id=txn_id,
                            is_prod=is_prod,
                            server_id=server_id,
                        )
                else:
                    logger.info(
                        f"RabbitMQ: Created setup id={new_setup.id} for "
                        f"company={company_name} on server={server_id}"
                    )
                    # Submit launch_setup to thread pool
                    _task_executor.submit(
                        services.SetupService.launch_setup,
                        company=company_name,
                        master=payload.master_db,
                        password=db_password,
                        login=db_login,
                        callback_url=callback_url,
                        provision_type=payload.provision_type,
                        txn_id=txn_id,
                        is_prod=is_prod,
                        server_id=server_id,
                    )

            else:
                logger.error(f"RabbitMQ: Invalid provision_type")

        except Exception as e:
            db.rollback()
            logger.exception(
                f"RabbitMQ: Failed to create setup for {company_name}: {e}"
            )

    # ------------------------------------------------------------------
    # Delete Setup
    # ------------------------------------------------------------------
    @staticmethod
    def _handle_delete_setup(
        payload: schemas.DeleteSetupPayload,
        db: Session,
        txn_id: str,
    ):
        """Handle delete setup from RabbitMQ."""
        sub_domain = payload.sub_domain.strip()
        logger.info(f"RabbitMQ: Delete-setup requested for sub_domain={sub_domain}")

        existing_setup = crud.get_setup_by_company(db, sub_domain)
        if not existing_setup:
            logger.warning(
                f"RabbitMQ: Setup not found for delete request: {sub_domain}"
            )
            return

        if not existing_setup.server_id:
            logger.error(f"RabbitMQ: Setup {sub_domain} has no associated server_id")
            return

        callback_url = payload.callback_url.strip()

        _task_executor.submit(
            services.SetupService.cleanup_setup,
            company=sub_domain,
            provision_type=ProvisionType(existing_setup.provision_type),
            callback_url=callback_url,
            txn_id=txn_id,
        )

        logger.info(
            f"RabbitMQ: Cleanup background task scheduled for sub_domain={sub_domain}"
        )

    # ------------------------------------------------------------------
    # Clone Setup
    # ------------------------------------------------------------------
    @staticmethod
    def _handle_clone_setup(
        payload: schemas.CloneSetupPayload,
        db: Session,
        txn_id: str,
    ):
        """Handle clone setup from RabbitMQ."""
        source = payload.old_sub_domain.strip()
        target = payload.new_sub_domain.strip()
        login = payload.login.strip()
        password = payload.password.strip()
        callback_url = payload.callback_url.strip()

        logger.info(f"RabbitMQ: Clone-setup requested from={source} to={target}")

        if not source or not target:
            logger.error(
                f"RabbitMQ: Invalid clone request: source={source}, target={target}"
            )
            return

        source_setup = crud.get_setup_by_company(db, source)
        if not source_setup:
            logger.warning(
                f"RabbitMQ: Source setup not found for clone request: {source}"
            )
            return

        if not source_setup.server_id:
            logger.error(f"RabbitMQ: Source setup {source} has no associated server_id")
            return

        new_setup, _ = crud.create_setup(
            db,
            schemas.SetupCreate(
                company_name=target,
                payload={},
                setup_type=SetupType.CLONE,
                customer_id=f"cloned_from_{source}",
                provision_type=payload.provision_type,
                server_id=source_setup.server_id,
            ),
        )
        db.commit()
        db.refresh(new_setup)

        logger.info(
            f"RabbitMQ: Created clone setup record for company={target} (id={new_setup.id})"
        )

        _task_executor.submit(
            services.SetupService.clone_setup,
            source=source,
            target=target,
            password=password,
            login=login,
            callback_url=callback_url,
            provision_type=payload.provision_type,
            txn_id=txn_id,
        )

        logger.info(
            f"RabbitMQ: Clone background task scheduled from {source} to {target}"
        )

    # ------------------------------------------------------------------
    # Install Modules
    # ------------------------------------------------------------------
    @staticmethod
    def _handle_install_modules(
        payload: schemas.ModuleInstallPayload,
        db: Session,
        txn_id: str,
    ):
        """Handle install modules from RabbitMQ."""
        company = payload.company_name.strip()
        modules = [m.strip() for m in payload.modules if m.strip()]
        callback_url = payload.callback_url.strip()

        logger.info(
            f"RabbitMQ: Request to install modules: {modules} for company: {company}"
        )

        if not company:
            logger.error("RabbitMQ: company_name is required")
            return
        if not modules:
            logger.error("RabbitMQ: modules list is required")
            return
        if len(modules) != len(set(modules)):
            logger.error("RabbitMQ: Duplicate modules in request")
            return

        setup = crud.get_setup_by_company(db, company)
        if not setup:
            logger.error(f"RabbitMQ: Company setup not found: {company}")
            return
        if not setup.server_id:
            logger.error(f"RabbitMQ: Setup {company} has no associated server")
            return

        _task_executor.submit(
            services.SetupService.install_modules,
            company=company,
            modules=modules,
            server_id=setup.server_id,
            provision_type=payload.provision_type,
            txn_id=txn_id,
            callback_url=callback_url,
        )

        logger.info(f"RabbitMQ: Scheduled module installation for {company}")

    # ------------------------------------------------------------------
    # DNS Setup
    # ------------------------------------------------------------------
    @staticmethod
    def _handle_dns_setup(
        payload: schemas.DnsSetupPayload,
        db: Session,
        txn_id: str,
        remove: bool = False,
    ):
        """Handle dns-setup / dns-remove from RabbitMQ."""
        company = payload.company_name.strip()
        callback_url = payload.callback_url.strip()
        custom_domain = payload.custom_domain
        service_type = ServiceType.DNS_REMOVE if remove else ServiceType.DNS_SETUP

        logger.info(f"RabbitMQ: {service_type.value} requested for company={company}")

        setup = crud.get_setup_by_company(db, company)
        problem = None
        if not setup:
            problem = f"Company setup not found: {company}"
        elif not setup.server_id:
            problem = f"Setup {company} has no associated server"
        if problem:
            # tell the portal now instead of letting it wait for an answer
            logger.error(f"RabbitMQ: {problem}")
            notify_status(
                sub_domain=company,
                status=DnsConfigureStatus.DNS_FAILED.value,
                callback_url=callback_url,
                module_details={"error": problem},
                service_type=service_type.value,
            )
            return

        task = services.SetupService.remove_dns if remove else services.SetupService.configure_dns
        _task_executor.submit(
            task,
            company=company,
            server_id=setup.server_id,
            provision_type=ProvisionType(setup.provision_type),
            txn_id=txn_id,
            callback_url=callback_url,
            custom_domain=custom_domain,
        )

        logger.info(f"RabbitMQ: Scheduled {service_type.value} for company={company}")
