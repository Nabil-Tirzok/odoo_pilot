"""
Discord webhook notifier for the backup subsystem.

Sends rich embed messages to a single Discord channel configured via
app_config.discord_backup_webhook_url.

If the URL is not configured, all calls are no-ops — the backup logic
is never affected.

Retry policy: one automatic retry on any HTTP/network error (as requested).
Discord failures are always logged and swallowed — they must never affect
backup state or crash the heartbeat.

Usage:
    from app.auto_backup.discord_notifier import notify_db_done, notify_db_failed, ...
    notify_db_done(server_name="srv1", db_name="lg1", run_id=42, attempt=2,
                   object_name="20260312/lg1_...", file_size_mb=25.1, at=now)

Discord embed colour reference:
    0x2ECC71  green   — success
    0xE74C3C  red     — failure
    0xE67E22  orange  — partial / warning
    0x9B59B6  purple  — system alert (missed run recovery)
    0x3498DB  blue    — run closed (summary)
"""

from __future__ import annotations

import logging
import time
from datetime import datetime
from typing import Optional

import requests

from app.config import config as app_config

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------

_RETRY_WAIT_SECONDS = 3


def _webhook_url() -> Optional[str]:
    """Return the configured webhook URL, or None if not set."""
    url = app_config.discord_backup_webhook_url
    if not url:
        return None
    return str(url)


def _post(payload: dict) -> None:
    """
    POST a Discord webhook payload with one retry on failure.
    Swallows all exceptions — Discord must never crash the backup loop.
    """
    url = _webhook_url()
    if not url:
        logger.debug(
            "discord_notifier: webhook URL not configured — skipping notification."
        )
        return

    for attempt in range(1, 3):  # attempt 1, then retry once (attempt 2)
        try:
            resp = requests.post(url, json=payload, timeout=10)
            if resp.status_code in (200, 204):
                return
            # 429 = rate limited — log and give up (don't retry, might make it worse)
            if resp.status_code == 429:
                retry_after = resp.json().get("retry_after", "?")
                logger.warning(
                    "discord_notifier: rate limited (429), retry_after=%s — skipping.",
                    retry_after,
                )
                return
            logger.warning(
                "discord_notifier: HTTP %s on attempt %d — %s",
                resp.status_code,
                attempt,
                resp.text[:200],
            )
        except requests.RequestException as exc:
            logger.warning(
                "discord_notifier: request error on attempt %d: %s", attempt, exc
            )

        if attempt == 1:
            time.sleep(_RETRY_WAIT_SECONDS)

    logger.error("discord_notifier: all attempts failed — notification dropped.")


def _ts(dt: datetime) -> str:
    """Format datetime for Discord embed field value."""
    return dt.strftime("%Y-%m-%d %H:%M:%S %Z")


def _embed(
    title: str,
    description: str,
    colour: int,
    fields: list[dict],
    footer: str,
) -> dict:
    """Build a Discord webhook payload with a single embed."""
    return {
        "embeds": [
            {
                "title": title,
                "description": description,
                "color": colour,
                "fields": fields,
                "footer": {"text": footer},
                "timestamp": datetime.now(app_config.app_zone_info).isoformat(),
            }
        ]
    }


def _field(name: str, value: str, inline: bool = True) -> dict:
    return {"name": name, "value": value or "—", "inline": inline}


# ---------------------------------------------------------------------------
# Public notification functions
# ---------------------------------------------------------------------------


def notify_db_done(
    server_name: str,
    db_name: str,
    run_id: int,
    job_id: str,
    attempt: int,
    object_name: Optional[str],
    file_size_mb: Optional[float],
    at: datetime,
) -> None:
    """
    Called when a single DB backup completes successfully.
    Fires immediately when api_status == 'done' for that DB.
    """
    size_str = f"{file_size_mb:.2f} MB" if file_size_mb is not None else "unknown"
    _post(
        _embed(
            title="✅ Database Backup Succeeded",
            description=f"**`{db_name}`** backed up successfully on **{server_name}**.",
            colour=0x2ECC71,
            fields=[
                _field("Database", f"`{db_name}`"),
                _field("Server", server_name),
                _field("Run ID", str(run_id)),
                _field("Job ID", f"`{job_id}`", inline=False),
                _field("Attempt", str(attempt)),
                _field("Size", size_str),
                _field(
                    "S3 Object",
                    f"`{object_name}`" if object_name else "—",
                    inline=False,
                ),
                _field("Completed At", _ts(at), inline=False),
            ],
            footer="Backup Orchestrator · DB Success",
        )
    )


def notify_db_failed(
    server_name: str,
    db_name: str,
    run_id: int,
    job_id: str,
    attempt: int,
    error: Optional[str],
    is_final: bool,
    at: datetime,
) -> None:
    """
    Called when a single DB backup fails on a given attempt.

    is_final=True means this is the last attempt (max polls exhausted or
    terminal failure) — the message makes that clear.
    is_final=False means it will be retried on the next poll.
    """
    if is_final:
        title = "❌ Database Backup Failed (Final)"
        description = (
            f"**`{db_name}`** backup **permanently failed** on **{server_name}**. "
            f"No more retries will be attempted."
        )
        colour = 0xE74C3C
    else:
        title = "⚠️ Database Backup Failed (Will Retry)"
        description = (
            f"**`{db_name}`** backup failed on **{server_name}** — "
            f"will retry on next poll."
        )
        colour = 0xE67E22

    # Truncate long error messages so they fit in a Discord field (1024 char limit)
    error_display = (error or "No error message")[:900]

    _post(
        _embed(
            title=title,
            description=description,
            colour=colour,
            fields=[
                _field("Database", f"`{db_name}`"),
                _field("Server", server_name),
                _field("Run ID", str(run_id)),
                _field("Job ID", f"`{job_id}`", inline=False),
                _field("Attempt", str(attempt)),
                _field("Final?", "Yes ❌" if is_final else "No — will retry 🔁"),
                _field("Error", f"```{error_display}```", inline=False),
                _field("Failed At", _ts(at), inline=False),
            ],
            footer="Backup Orchestrator · DB Failure",
        )
    )


def notify_run_closed(
    server_name: str,
    run_id: int,
    job_id: str,
    final_status: str,
    total_dbs: int,
    succeeded: int,
    failed: int,
    polls_used: int,
    max_polls: int,
    at: datetime,
) -> None:
    """
    Called when a BackupRun is closed (completed, partial_failure, or failed).
    Fires once per run regardless of DB count — this is the summary notification.
    """
    if final_status == "completed":
        title = "🏁 Backup Run Completed"
        description = f"All **{total_dbs}** database(s) backed up successfully on **{server_name}**."
        colour = 0x2ECC71
    elif final_status == "partial_failure":
        title = "🏁 Backup Run Partially Failed"
        description = (
            f"**{succeeded}/{total_dbs}** database(s) succeeded on **{server_name}**. "
            f"**{failed}** failed."
        )
        colour = 0xE67E22
    else:  # failed
        title = "🏁 Backup Run Failed"
        description = f"All **{total_dbs}** database(s) failed on **{server_name}**."
        colour = 0xE74C3C

    _post(
        _embed(
            title=title,
            description=description,
            colour=colour,
            fields=[
                _field("Server", server_name),
                _field("Status", final_status.replace("_", " ").title()),
                _field("Run ID", str(run_id)),
                _field("Job ID", f"`{job_id}`", inline=False),
                _field("Succeeded", str(succeeded)),
                _field("Failed", str(failed)),
                _field("Total DBs", str(total_dbs)),
                _field("Polls Used", f"{polls_used} / {max_polls}"),
                _field("Closed At", _ts(at), inline=False),
            ],
            footer="Backup Orchestrator · Run Summary",
        )
    )


def notify_missed_run_recovered(
    server_name: str,
    schedule_time: str,
    run_id: int,
    job_id: str,
    db_count: int,
    db_names: list,
    recovery_delay_mins: float,
    at: datetime,
) -> None:
    """
    Called when _recover_missed_runs creates a run that the cron job missed.
    This is a system-level alert — it means the cron job failed or the app
    was down during the scheduled window.
    """
    _post(
        _embed(
            title="🚨 Missed Backup Run Recovered",
            description=(
                f"A scheduled backup for **{server_name}** at **{schedule_time}** was **not created "
                f"by the cron job** and has been recovered by the heartbeat "
                f"({recovery_delay_mins:.1f} min late). "
                f"This indicates the app was down or the cron thread failed at that time."
            ),
            colour=0x9B59B6,
            fields=[
                _field("Server", server_name),
                _field("Scheduled Time", schedule_time),
                _field("Recovery Delay", f"{recovery_delay_mins:.1f} min"),
                _field("Run ID", str(run_id)),
                _field("Job ID", f"`{job_id}`", inline=False),
                _field("DB Count", str(db_count)),
                _field("Databases", _format_db_names(db_names), inline=False),
                _field("Detected At", _ts(at), inline=False),
            ],
            footer="Backup Orchestrator · System Alert",
        )
    )


def _format_db_names(db_names: list[str], limit: int = 20) -> str:
    if not db_names:
        return "—"

    shown = db_names[:limit]
    remaining = len(db_names) - len(shown)

    # bullet list with code formatting
    text = "\n".join(f"• `{name}`" for name in shown)

    if remaining > 0:
        text += f"\n...and {remaining} more"

    return text
