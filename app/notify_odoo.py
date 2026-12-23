import json
import logging
import requests
from typing import List, Optional, Dict
from tenacity import retry, stop_after_attempt, wait_fixed

from app.config import config as app_config
from app.rabbitmq_client import rabbitmq_client
from app.jwt_config import create_jwt

logger = logging.getLogger(__name__)


class NotificationStrategy:
    """Strategy pattern for notification delivery."""

    @staticmethod
    def http(
        sub_domain: str,
        status: str,
        callback_url: str,
        module_details: Optional[Dict] = None,
        service_type: List[str] = None,
    ) -> None:
        """Send notification via HTTP."""
        if not callback_url:
            logger.info(
                f"No callback URL provided, skipping notification for {sub_domain}"
            )
            return
        try:
            data = {
                "sub_domain": sub_domain,
                "status": status,
                "service_type": service_type or [],
            }
            if module_details:
                data["module_details"] = json.dumps(module_details)

            resp = requests.post(
                callback_url,
                data=data,
                timeout=30,
                headers={"Authorization": f"Bearer {create_jwt()}"},
            )
            resp.raise_for_status()
            logger.info(
                f"✅ HTTP notification sent for {sub_domain}: {resp.status_code}"
            )

        except Exception as e:
            logger.error(f"❌ HTTP notification failed for {sub_domain}: {e}")
            raise

    @staticmethod
    def rabbitmq(
        sub_domain: str,
        status: str,
        callback_url: str,
        module_details: Optional[Dict] = None,
        service_type: List[str] = None,
    ) -> None:
        """Send notification via RabbitMQ."""
        try:
            message = {
                "action": "notification",
                "sub_domain": sub_domain,
                "status": status,
                "callback_url": callback_url,
                "module_details": module_details,
                "service_type": service_type or [],
            }

            # Publish to RabbitMQ
            success = rabbitmq_client.publish_notification(message)

            if success:
                logger.info(f"📨 RabbitMQ notification published for {sub_domain}")
            else:
                raise Exception("Failed to publish to RabbitMQ")

        except Exception as e:
            logger.error(f"❌ RabbitMQ notification failed for {sub_domain}: {e}")
            raise


def notify_status_direct(
    sub_domain: str,
    status: str,
    callback_url: str,
    module_details: Optional[Dict] = None,
    service_type: List[str] = None,
) -> None:
    """Send notification directly via HTTP (for consumers/fallback)."""
    if not callback_url:
        logger.info(f"No callback URL provided, skipping notification for {sub_domain}")
        return

    try:
        NotificationStrategy.http(
            sub_domain, status, callback_url, module_details, service_type
        )
    except Exception as e:
        logger.error(f"Direct HTTP notification failed for {sub_domain}: {e}")


# ✅ Add this - HTTP with retry for notification consumer
@retry(stop=stop_after_attempt(3), wait=wait_fixed(10))
def notify_status_http_with_retry(
    sub_domain: str,
    status: str,
    callback_url: str,
    module_details: Optional[Dict] = None,
    service_type: List[str] = None,
) -> None:
    """HTTP notification with retry (for notification consumer)."""
    NotificationStrategy.http(
        sub_domain, status, callback_url, module_details, service_type
    )


def notify_status(
    sub_domain: str,
    status: str,
    callback_url: str,
    module_details: Optional[Dict] = None,
    service_type: List[str] = None,
) -> None:
    """
    Send a status notification - automatically chooses HTTP or RabbitMQ.

    If RabbitMQ is enabled, uses RabbitMQ. Otherwise falls back to HTTP.
    If RabbitMQ fails, falls back to HTTP as well.
    """

    try:
        # Try RabbitMQ if enabled
        if app_config.enable_rabbitmq and rabbitmq_client.is_connected():
            try:
                NotificationStrategy.rabbitmq(
                    sub_domain, status, callback_url, module_details, service_type
                )
                return  # Success - exit
            except Exception as rabbitmq_error:
                logger.warning(
                    f"RabbitMQ notification failed, falling back to HTTP: {rabbitmq_error}"
                )
                # Fall through to HTTP

        # Fallback to HTTP
        NotificationStrategy.http(
            sub_domain, status, callback_url, module_details, service_type
        )

    except Exception as e:
        logger.error(f"All notification methods failed for {sub_domain}: {e}")
        # Don't raise - we don't want to break the main flow


def notify_status_http_with_retry_legacy(
    sub_domain: str,
    status: str,
    callback_url: str,
    module_details: Optional[Dict] = None,
    service_type: List[str] = None,
) -> None:
    """HTTP notification with retry (for backward compatibility)."""

    @retry(stop=stop_after_attempt(3), wait=wait_fixed(10))
    def _send():
        NotificationStrategy.http(
            sub_domain, status, callback_url, module_details, service_type
        )

    _send()


@retry(stop=stop_after_attempt(3), wait=wait_fixed(10))
def notify_status_with_retry(
    sub_domain: str,
    status: str,
    callback_url: str,
    module_details: Optional[Dict] = None,
    service_type: List[str] = None,
) -> None:
    """
    Send notification with retry - automatically uses RabbitMQ if enabled.
    """
    notify_status(sub_domain, status, callback_url, module_details, service_type)
