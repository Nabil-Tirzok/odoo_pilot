from celery import Celery
from app.config import config

POSTGRES_DSN = config.database_url

DEMO_DELETE_MINUTES = int(config.demo_delete_task_interval_minutes)


app = Celery(
    "odoo_pilot",
    broker=f"sqla+{POSTGRES_DSN}",
    backend=f"db+{POSTGRES_DSN}",
    include=["app.scheduled_tasks"],
)

app.conf.worker_hijack_root_logger = False

beat_schedule = {}

if config.enable_demo_cleanup:
    beat_schedule["cleanup-expired-demos"] = {
        "task": "app.scheduled_tasks.cleanup_expired_demos",
        "schedule": DEMO_DELETE_MINUTES * 60,
    }

app.conf.update(
    beat_schedule=beat_schedule,
    timezone=config.app_zone_info,
)
