import logging
from datetime import datetime, timedelta, timezone

from sqlalchemy.orm import Session
from app.celery_app import app
from app.database import SessionLocal
from app import crud, models, schemas
from app.config import config
from app.enums import ProvisionType, ServiceType, Status, TXNSource
from app.logging_config import set_txn_id
from app.notify_odoo import notify_status
from app.provision_policy import provisioning_strategy
from app.services import SetupService

_logger = logging.getLogger(__name__)


@app.task(bind=True, max_retries=0)
def cleanup_expired_demos(self) -> None:
    """
    Celery periodic task to clean up expired demo setups.

    Workflow:
    1. Fetch all demo setups whose TTL has expired.
    2. For each expired demo:
       - Instantiate the appropriate provisioned service.
       - Call `delete` on the service to remove user resources.
       - Update the demo status in the database:
         - `DELETED` if successful
         - `CLEANUP_FAILED` if deletion failed
    3. Log all key actions, including errors per demo.
    4. Close database session after processing.

    Notes:
    - TTL is defined in minutes via `config.demo_ttl_minutes`.
    - Exceptions during cleanup for a single demo are logged but do not stop
      the task from processing remaining demos.
    """
    db: Session = SessionLocal()
    try:
        cutoff = datetime.now(config.app_zone_info) - timedelta(
            minutes=config.demo_ttl_minutes
        )
        set_txn_id(txn_src=TXNSource.SCHEDULER)
        _logger.info("Starting cleanup of demos expired before %s", cutoff)

        expired: list[models.UserSetup] = crud.get_expired_demos(db, before=cutoff)
        _logger.info("Found %d expired demo(s) to cleanup", len(expired))

        for demo in expired:
            started_at = datetime.now(config.app_zone_info)
            callback_url = str((demo.payload or {}).get("callback_url"))
            _logger.info(
                "Cleaning up demo: %s (Provision type: %s, Server ID: %s, Callback URL: %s)",
                demo.company_name,
                demo.provision_type,
                demo.server_id,
                callback_url or "<none>",
            )
            try:
                if ProvisionType(demo.provision_type) == ProvisionType.KUBERNETES:
                    _logger.error(
                        "KUBERNETES provision type is not supported at this time"
                    )
                    raise NotImplementedError(
                        "KUBERNETES provision type is not supported at this time"
                    )
                if demo.server_id is None:
                    _logger.error(
                        "No server assigned to demo %s; cannot proceed with cleanup",
                        demo.company_name,
                    )
                    continue
                server = crud.get_server_by_id(db, demo.server_id)
                if server is None:
                    _logger.error("server not found with ID %s", demo.server_id)
                    continue
                provisioned_service = provisioning_strategy.get_strategy(
                    provision_type=ProvisionType(demo.provision_type),
                    host=server.address,
                )
                result = provisioned_service.delete(str(demo.company_name))
                new_status = (
                    Status.DELETED if result.get("success") else Status.CLEANUP_FAILED
                )

                SetupService.update_status(
                    db=db,
                    company=demo.company_name,
                    update_data=schemas.DBUpdateStatusPayload(
                        status=new_status,
                        deletion_started_at=started_at,
                        deletion_completed_at=datetime.now(config.app_zone_info),
                    ),
                )

                notify_status(
                    sub_domain=demo.company_name,
                    status=new_status.value,
                    callback_url=callback_url,
                    service_type=ServiceType.DEMO_SETUP.value,
                )

                _logger.info(
                    "Cleanup result for %s: %s",
                    demo.company_name,
                    "DELETED" if result.get("success") else "CLEANUP_FAILED",
                )
                notify_status(
                    sub_domain=demo.company_name,
                    status=new_status.value,
                    callback_url=callback_url,
                )
            except Exception as exc:
                _logger.error(
                    "Failed to cleanup demo %s: %s",
                    demo.company_name,
                    exc,
                    exc_info=True,
                )

        _logger.info("Expired demo cleanup task completed successfully")

    except Exception as task_exc:
        _logger.error(
            "Unexpected error in cleanup_expired_demos task: %s",
            task_exc,
            exc_info=True,
        )

    finally:
        db.close()
        _logger.info("Database session closed for cleanup_expired_demos task")
