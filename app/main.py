"""
Main entry-point for the CICD Orchestrator FastAPI application.

This application exposes REST APIs to manage the lifecycle of "setups"
in a CI/CD environment. It provides endpoints for:
- Health checking
- Creating setups
- Cloning existing setups
- Deleting setups
- Installing modules

Each operation triggers asynchronous background tasks to provision, clone, or clean up environments.
"""

import threading
from contextlib import asynccontextmanager
import logging

from fastapi import BackgroundTasks, Depends, FastAPI, HTTPException, Response
from sqlalchemy.orm import Session

from app import crud, database, models, schemas, services
from app.enums import ProvisionType, SetupType, TXNSource, Status
from app.jwt_config import verify_jwt
from app.logging_config import set_txn_id, setup_logging
from app.config import config as app_config
from app.rabbitmq_client import rabbitmq_client
from app.rabbitmq_handler import RabbitMQHandler

rabbitmq_consumer_thread = None

logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    """
    FastAPI lifespan handler.
    """
    setup_logging(app_config.log_directory)
    logger.info(
        "Lifespan startup: logging configured (pid=%s).", __import__("os").getpid()
    )

    logger.info("Ensuring database tables exist...")
    models.Base.metadata.create_all(bind=database.engine)
    logger.info("Database tables ensured.")

    # Start RabbitMQ consumers in background threads
    global rabbitmq_consumer_thread
    if app_config.enable_rabbitmq:
        try:
            if rabbitmq_client.connect():
                # ✅ Start main queue consumer
                rabbitmq_consumer_thread = threading.Thread(
                    target=rabbitmq_client.start_consuming_main,
                    args=(RabbitMQHandler.handle_message,),
                    daemon=True,
                )
                rabbitmq_consumer_thread.start()
                logger.info("✅ Main RabbitMQ consumer thread started")
            else:
                logger.warning(
                    "⚠️ Failed to connect to RabbitMQ, consumers not started"
                )
        except Exception as e:
            logger.error(f"❌ Failed to start RabbitMQ consumers: {e}")
    else:
        logger.info("ℹ️ RabbitMQ is disabled. Set ENABLE_RABBITMQ=True to enable.")

    yield
    logger.info("Lifespan shutdown: application stopping.")
    try:
        if app_config.enable_rabbitmq:
            rabbitmq_client.close()
            logger.info("RabbitMQ connection closed")
    except Exception as e:
        logger.error(f"Error closing RabbitMQ connection: {e}")


app = FastAPI(lifespan=lifespan)


@app.get("/health", summary="Health check")
def read_root():

    logger.info("Health check endpoint called.")
    return {"message": "ODOO Pilot Orchestrator API is up and running."}


@app.post(
    "/create-setup", response_model=schemas.DemoSetup, summary="Provision a new setup"
)
def launch_setup(
    payload: schemas.CreateSetupPayload,
    background_tasks: BackgroundTasks,
    db: Session = Depends(database.get_db),
    _: dict = Depends(verify_jwt),
):
    """
    Create a new setup record and schedule background provisioning.
    """
    txn_id = set_txn_id(TXNSource.API)
    company_name = payload.company_name.strip()
    logger.info("Create-setup requested for company=%s", company_name)

    if not payload.master_db.strip():
        logger.error("master_db must not be empty for company=%s", company_name)
        raise HTTPException(400, "master_db must not be empty")

    server_id: int | None = None

    try:
        if payload.provision_type == ProvisionType.KUBERNETES:
            raise HTTPException(501, "KUBERNETES provision type is not supported")

        elif payload.provision_type == ProvisionType.BARE_METAL:
            # 🔒 RESERVE SLOT (acquires blocking advisory lock)
            server_id = crud.reserve_server_slot(db)

            if server_id is None:
                logger.warning("No server capacity for company=%s", company_name)
                db.rollback()
                raise HTTPException(503, "No server capacity available")

            logger.info("Reserved server_id=%s for company=%s", server_id, company_name)

            # Prepare data
            db_login = payload.login.strip()
            db_password = payload.password.strip()
            db_payload = payload.model_dump(exclude={"password"})
            callback_url = payload.callback_url.strip()
            is_prod = payload.is_prod
            setup_type = SetupType.PROD if is_prod else SetupType.DEMO

            # 🔒 CREATE SETUP (still holding advisory lock)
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

            # ✅ COMMIT ATOMICALLY - Releases advisory lock
            db.commit()
            db.refresh(new_setup)
            if already_exists:
                logger.info(
                    "setup id=%s for company=%s on server=%s already exists, is in %s state",
                    new_setup.id,
                    company_name,
                    server_id,
                    new_setup.status,
                )
                if new_setup.status in [
                    Status.DELETED.value,
                    Status.PROD_FAILED.value,
                    Status.UNKNOWN_ERROR.value,
                    Status.DEMO_FAILED.value,
                ]:
                    logger.info(
                        "Reassigning setup id=%s to new server_id=%s (was %s)",
                        new_setup.id,
                        server_id,
                        new_setup.server_id,
                    )

                    new_setup.server_id = server_id
                    db.add(new_setup)
                    db.commit()
                    db.refresh(new_setup)

                    logger.info(
                        "Updated setup id=%s with new server_id=%s",
                        new_setup.id,
                        new_setup.server_id,
                    )

                    background_tasks.add_task(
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
                    "Created setup id=%s for company=%s on server=%s",
                    new_setup.id,
                    company_name,
                    server_id,
                )
                # Schedule background task AFTER commit with CORRECT parameter order
                background_tasks.add_task(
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

                logger.info("Background task scheduled for company=%s", company_name)

            return new_setup

        else:
            raise HTTPException(400, "Invalid provision_type")

    except HTTPException:
        db.rollback()
        raise
    except Exception as e:
        db.rollback()
        logger.exception(
            "Failed to create setup for company=%s: %s", company_name, str(e)
        )
        raise HTTPException(500, "Internal server error during setup creation")


@app.post("/delete-setup", status_code=204, summary="Delete an existing setup")
def cleanup_setup(
    payload: schemas.DeleteSetupPayload,
    background_tasks: BackgroundTasks,
    db: Session = Depends(database.get_db),
    _: dict = Depends(verify_jwt),
):
    """
    Delete an existing setup and trigger background cleanup.
    """
    txn_id = set_txn_id(TXNSource.API)
    sub_domain = payload.sub_domain.strip()
    logger.info("Delete-setup requested for sub_domain=%s", sub_domain)

    existing_setup = crud.get_setup_by_company(db, sub_domain)
    if not existing_setup:
        logger.warning("Setup not found for delete request: %s", sub_domain)
        raise HTTPException(404, "Setup not found")

    if not existing_setup.server_id:
        logger.error("Setup %s has no associated server_id", sub_domain)
        raise HTTPException(400, "Setup has no associated server")

    callback_url = payload.callback_url.strip()

    # Schedule background cleanup task with CORRECT parameters
    background_tasks.add_task(
        services.SetupService.cleanup_setup,
        company=sub_domain,
        provision_type=ProvisionType(existing_setup.provision_type),
        callback_url=callback_url,
        txn_id=txn_id,
    )

    logger.info("Cleanup background task scheduled for sub_domain=%s", sub_domain)
    return Response(status_code=204)


@app.post(
    "/clone-setup", response_model=schemas.DemoSetup, summary="Clone an existing setup"
)
def clone_setup(
    payload: schemas.CloneSetupPayload,
    background_tasks: BackgroundTasks,
    db: Session = Depends(database.get_db),
    _: dict = Depends(verify_jwt),
):
    """
    Clone an existing setup to a new sub-domain.
    """
    txn_id = set_txn_id(TXNSource.API)
    source = payload.old_sub_domain.strip()
    target = payload.new_sub_domain.strip()
    login = payload.login.strip()
    password = payload.password.strip()
    callback_url = payload.callback_url.strip()

    logger.info("Clone-setup requested from=%s to=%s", source, target)

    if not source or not target:
        logger.error(
            "Invalid clone request: source or target empty (source=%r, target=%r)",
            source,
            target,
        )
        raise HTTPException(400, "source and target must not be empty")

    source_setup = crud.get_setup_by_company(db, source)
    if not source_setup:
        logger.warning("Source setup not found for clone request: %s", source)
        raise HTTPException(404, "Source setup not found")

    if not source_setup.server_id:
        logger.error("Source setup %s has no associated server_id", source)
        raise HTTPException(400, "Source setup has no associated server")

    # Create the setup record for the clone
    new_setup, _ = crud.create_setup(
        db,
        schemas.SetupCreate(
            company_name=target,
            payload={},
            setup_type=SetupType.CLONE,
            customer_id=f"cloned_from_{source}",
            provision_type=payload.provision_type,
            server_id=source_setup.server_id,  # Use same server as source
        ),
    )
    db.commit()
    db.refresh(new_setup)

    logger.info(
        "Created clone setup record for company=%s (id=%s).", target, new_setup.id
    )

    # Schedule background clone task with CORRECT parameter order
    background_tasks.add_task(
        services.SetupService.clone_setup,
        source=source,
        target=target,
        password=password,
        login=login,
        callback_url=callback_url,
        provision_type=payload.provision_type,
        txn_id=txn_id,
    )

    logger.info("Clone background task scheduled from %s to %s", source, target)
    return new_setup


@app.post(
    "/install-modules", status_code=204, summary="Install modules in existing setup"
)
def install_modules_endpoint(
    payload: schemas.ModuleInstallPayload,
    background_tasks: BackgroundTasks,
    db: Session = Depends(database.get_db),
    _: dict = Depends(verify_jwt),
):
    """
    Install modules in an existing setup.

    Prevents redundant installations by checking:
    - Modules already successfully installed
    - Modules currently in progress
    """
    txn_id = set_txn_id(TXNSource.API)
    company = payload.company_name.strip()
    modules = [m.strip() for m in payload.modules if m.strip()]  # Clean input
    callback_url = payload.callback_url.strip()

    logger.info("Request to install modules: %s for company: %s", modules, company)

    # Input validation
    if not company:
        raise HTTPException(400, "company_name is required")
    if not modules:
        raise HTTPException(400, "modules list is required")
    if len(modules) != len(set(modules)):
        raise HTTPException(400, "Duplicate modules in request")

    # Verify company exists and has a server
    setup = crud.get_setup_by_company(db, company)
    if not setup:
        raise HTTPException(404, "Company setup not found")
    if not setup.server_id:
        raise HTTPException(400, "Setup has no associated server")

    # Schedule background task only for modules that need installation
    background_tasks.add_task(
        services.SetupService.install_modules,
        company=company,
        modules=modules,  # Only modules that need installation
        server_id=setup.server_id,
        provision_type=payload.provision_type,
        txn_id=txn_id,
        callback_url=callback_url,
    )
    return Response(status_code=204)


def _schedule_custom_domain(task, label, payload, background_tasks, db):
    txn_id = set_txn_id(TXNSource.API)
    company = payload.company_name.strip()
    callback_url = payload.callback_url.strip()
    custom_domain = payload.custom_domain

    logger.info("%s requested for company=%s domain=%s", label, company, custom_domain)

    # Verify company exists and has a server
    setup = crud.get_setup_by_company(db, company)
    if not setup:
        raise HTTPException(404, "Company setup not found")
    if not setup.server_id:
        raise HTTPException(400, "Setup has no associated server")

    background_tasks.add_task(
        task,
        company=company,
        server_id=setup.server_id,
        provision_type=ProvisionType(setup.provision_type),
        txn_id=txn_id,
        callback_url=callback_url,
        custom_domain=custom_domain,
    )
    logger.info("Scheduled %s for company=%s", label, company)
    return Response(status_code=204)


@app.post("/dns-setup", status_code=204, summary="Serve a custom domain for a setup")
def configure_dns_endpoint(
    payload: schemas.DnsSetupPayload,
    background_tasks: BackgroundTasks,
    db: Session = Depends(database.get_db),
    _: dict = Depends(verify_jwt),
):
    """
    Serve a customer's own domain for an existing setup: nginx config, HTTPS
    certificate, web.base.url. The result comes back on callback_url
    (service_type dns-setup, status 'DNS OK' / 'DNS failed').
    """
    return _schedule_custom_domain(
        services.SetupService.configure_dns, "DNS setup", payload, background_tasks, db
    )


@app.post("/dns-remove", status_code=204, summary="Stop serving a custom domain")
def remove_dns_endpoint(
    payload: schemas.DnsSetupPayload,
    background_tasks: BackgroundTasks,
    db: Session = Depends(database.get_db),
    _: dict = Depends(verify_jwt),
):
    """
    Stop serving a setup's custom domain (nginx config, certificate) and set its
    address back to the subdomain. Result on callback_url (service_type dns-remove).
    """
    return _schedule_custom_domain(
        services.SetupService.remove_dns, "DNS removal", payload, background_tasks, db
    )
