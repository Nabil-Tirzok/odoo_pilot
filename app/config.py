"""Configuration module for the CICD Orchestrator application.

This module defines the `Config` class, which manages configuration settings
for database connections, RabbitMQ messaging, and GitLab API interactions.
It retrieves values from environment variables with sensible defaults for
development, supporting the application's functionality to consume RabbitMQ
events, store them in a database, and trigger GitLab pipelines for automated
deployments.
"""

import os
import re
from zoneinfo import ZoneInfo
from fastapi import HTTPException


class Config:
    """Configuration class for the CICD Orchestrator application.

    This class retrieves configuration settings from environment variables,
    raising an error if required variables are not set. It centralizes
    configuration for database, RabbitMQ, and GitLab API connections.

    Attributes:
        DATABASE_URL (str): The database connection URL
        RABBITMQ_URL (str): The RabbitMQ connection URL for event consumption.
        GITLAB_TOKEN (str): The GitLab API token for triggering pipelines.
        GITLAB_PROJECT_ID (str): The GitLab project ID for the pipeline.
        GITLAB_REF (str): The GitLab branch or ref to trigger the pipeline.
        GITLAB_API_URL (str): The GitLab API base URL.

    Raises:
        HTTPException: If a required environment variable is not set.
    """

    def __init__(self):
        self.database_url = self._get_env("DATABASE_URL")
        self.k8s_namespace = os.getenv("K8S_NAMESPACE")
        self.k8s_postgres_label = os.getenv("K8S_POSTGRES_LABEL")
        self.k8s_odoo_label = os.getenv("K8S_ODOO_LABEL")
        self.filestore_path = os.getenv("FILESTORE_PATH")
        self.odoo_pg_user = os.getenv("ODOO_PG_USER")
        self.odoo_pg_password = os.getenv("ODOO_PG_PASSWORD")
        self.odoo_backend_running_port = os.getenv("ODOO_BACKEND_RUNNING_PORT")
        self.odoo_service_name = os.getenv("ODOO_SERVICE_NAME")
        self.nginx_host = os.getenv("NGINX_HOST")
        self.odoo_pilot_user = os.getenv("ODOO_PILOT_USER")
        self.ssh_key_path = os.getenv("ODOO_PILOT_SSH_KEY_PATH")
        self.nginx_conf_folder = os.getenv("NGINX_REMOTE_CONF_FOLDER")
        self.nginx_template_file_name = os.getenv("NGINX_TEMPLATE_FILE_NAME")
        self.demo_delete_task_interval_minutes = int(
            os.getenv("DEMO_DELETE_TASK_INTERVAL_MINUTES", "720")
        )
        self.enable_demo_cleanup = os.getenv(
            "ENABLE_DEMO_CLEANUP", "False"
        ).lower() in ("true", "1", "yes")
        self.demo_ttl_minutes = int(os.getenv("DEMO_TTL_MINUTES", "1440"))
        self.base_domain = os.getenv("BASE_DOMAIN")
        self.url_base_scheme = os.getenv("URL_BASE_SCHEME")
        # Custom domains (dns-setup / dns-remove), run on NGINX_HOST over SSH
        self.custom_domain_https = os.getenv(
            "CUSTOM_DOMAIN_HTTPS", "True"
        ).lower() in ("true", "1", "yes")
        self.certbot_command = os.getenv("CERTBOT_COMMAND", "sudo certbot")
        self.certbot_email = os.getenv("CERTBOT_EMAIL", "")
        self.certbot_webroot = os.getenv("CERTBOT_WEBROOT", "/var/www/letsencrypt")
        self.letsencrypt_live_dir = os.getenv(
            "LETSENCRYPT_LIVE_DIR", "/etc/letsencrypt/live"
        )
        self.nginx_test_command = os.getenv("NGINX_TEST_COMMAND", "nginx -t")
        self.nginx_reload_command = os.getenv(
            "NGINX_RELOAD_COMMAND", "sudo systemctl reload nginx"
        )
        self.jwt_secret = str(os.getenv("JWT_SECRET"))
        self.log_directory = str(os.getenv("LOG_DIRECTORY"))
        self.backup_log_directory = str(os.getenv("BACKUP_LOG_DIRECTORY"))
        self.log_level = str(os.getenv("LOG_LEVEL", "INFO")).upper()
        self.log_backup_count = int(os.getenv("LOG_BACKUP_COUNT", "5"))
        self.internal_system_user_username = str(
            os.getenv("ODOO_INTERNAL_SYSTEM_USER_USERNAME")
        )
        self.internal_system_user_password = str(
            os.getenv("ODOO_INTERNAL_SYSTEM_USER_PASSWORD")
        )
        self.pilot_master_key = self._validate_pilot_master_key(
            str(os.getenv("PILOT_MASTER_KEY", ""))
        )
        self.app_zone_info = self._validate_time_zone(
            os.getenv("APP_TIMEZONE", "Asia/Dhaka")
        )
        self.backup_orchestrator_db = str(os.getenv("BACKUP_ORCHESTRATOR_DB"))
        self.backup_parallel_workers = int(os.getenv("BACKUP_PARALLEL_WORKERS"))
        self.backup_worker_timeout_hours = int(os.getenv("BACKUP_WORKER_TIMEOUT_HOURS"))
        self.discord_backup_webhook_url = str(os.getenv("ONECLICK_ALERTS_WEBHOOK_URL"))

        self.enable_rabbitmq = bool(
            os.getenv("ENABLE_RABBITMQ", "False").lower() in ("true", "1", "yes")
        )
        self.rabbitmq_host = os.getenv("RABBITMQ_HOST", "localhost")
        self.rabbitmq_port = int(os.getenv("RABBITMQ_PORT", 5672))
        self.rabbitmq_user = os.getenv("RABBITMQ_USER", "guest")
        self.rabbitmq_password = os.getenv("RABBITMQ_PASSWORD", "guest")
        self.rabbitmq_queue = os.getenv("RABBITMQ_QUEUE", "orchestrator_tasks")
        self.rabbitmq_exchange = os.getenv("RABBITMQ_EXCHANGE", "orchestrator")
        self.rabbitmq_routing_key = os.getenv("RABBITMQ_ROUTING_KEY", "task")
        self.rabbitmq_notification_queue = os.getenv(
            "RABBITMQ_NOTIFICATION_QUEUE", "com.brilliantrocket.notification.queue"
        )
        self.rabbitmq_notification_exchange = os.getenv(
            "RABBITMQ_NOTIFICATION_EXCHANGE",
            "com.brilliantrocket.notification.exchange",
        )
        self.rabbitmq_notification_routing_key = os.getenv(
            "RABBITMQ_NOTIFICATION_ROUTING_KEY",
            "com.brilliantrocket.notification.routing",
        )
        self.rabbitmq_consumer_threads = int(os.getenv("RABBITMQ_CONSUMER_THREADS", 5))
        self.rabbitmq_prefetch_count = int(os.getenv("RABBITMQ_PREFETCH_COUNT", 10))
        self.rabbitmq_task_timeout = int(os.getenv("RABBITMQ_TASK_TIMEOUT", 300))
        self.rabbitmq_max_retries = int(os.getenv("RABBITMQ_MAX_RETRIES", 3))
        self.rabbitmq_retry_delay = int(os.getenv("RABBITMQ_RETRY_DELAY", 5))

    @staticmethod
    def _get_env(var_name: str) -> str:
        """Retrieve an environment variable or raise an error if not set.

        Args:
            var_name (str): The name of the environment variable.

        Returns:
            str: The value of the environment variable.

        Raises:
            HTTPException: If the environment variable is not set.
        """
        value = os.getenv(var_name)
        if value is None:
            raise HTTPException(
                status_code=500, detail=f"Missing environment variable: {var_name}"
            )
        return value

    def _validate_pilot_master_key(self, raw_key: str) -> bytes:
        """
        Validates and returns PILOT_MASTER_KEY as 32-byte binary.
        Format: 64 hex chars (32 bytes).
        Example: 'a1b2c3...f0' (no 0x prefix, no spaces)
        """

        # Remove common prefixes/spaces just in case
        raw_key = raw_key.lower().replace("0x", "").replace(" ", "").replace("-", "")

        # Validate length and hex chars
        if len(raw_key) != 64:
            raise HTTPException(
                status_code=500,
                detail="PILOT_MASTER_KEY must be 32 bytes (64 hex characters)",
            )

        if not re.fullmatch(r"[0-9a-f]{64}", raw_key):
            raise HTTPException(
                status_code=500,
                detail="PILOT_MASTER_KEY must contain only hex characters (0-9, a-f)",
            )

        try:
            key_bytes = bytes.fromhex(raw_key)
            if len(key_bytes) != 32:
                raise ValueError("Key is not 32 bytes after decoding")
            return key_bytes
        except Exception as e:
            raise ValueError(f"Invalid PILOT_MASTER_KEY format: {str(e)}") from e

    def _validate_time_zone(self, tz_name: str) -> ZoneInfo:
        """Validate and return a ZoneInfo object for the given timezone name.

        Args:
            tz_name (str): The name of the timezone.
        Returns:
            ZoneInfo: The corresponding ZoneInfo object.

        Raises:
            HTTPException: If the timezone name is invalid.
        """
        app_zone_info = None
        try:
            app_zone_info = ZoneInfo(tz_name)
        except Exception as e:
            raise ValueError(f"❌ Invalid APP_TIMEZONE='{tz_name}': {e}") from e

        return app_zone_info


config: Config = Config()
