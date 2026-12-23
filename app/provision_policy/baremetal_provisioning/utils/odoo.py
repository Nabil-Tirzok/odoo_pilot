"""
Utils function for odoo
"""

import logging

import paramiko
from app.config import config as app_config
from app.provision_policy.baremetal_provisioning.utils.postgres import get_pg_env_cmd
from app.provision_policy.baremetal_provisioning.utils.ssh import (
    create_ssh_connection,
    execute_ssh_command,
)

_logger = logging.getLogger(__name__)


def warm_odoo(host: str, user: str, ssh_key_path: str, company_name: str) -> None:
    """
    Warm up a freshly cloned Odoo database so the first real user request
    is fast and does not require a double login.

    What causes double-login on first hit:
        Odoo 15 with proxy_mode=True and dbfilter=^%d$ resolves the database
        from the Host header. On the very first request after a DB is created,
        the Odoo worker has not loaded this DB's module registry yet. It serves
        the login page, but the session/cookie is not fully established until
        the registry finishes loading — so the browser gets redirected a second
        time. This looks like "login twice".

    What this warm-up does (in order):
        1. Checks Odoo service is running.
        2. Hits /web/login — forces the worker to load the DB registry.
        3. Authenticates via JSON-RPC (/web/session/authenticate) using the
           internal system user. This establishes a real session and triggers
           full module initialisation, including asset bundle compilation.
        4. Hits /web (main app) with the session cookie — triggers rendering
           of the main menu and any remaining lazy-loaded JS bundles.
        5. Hits the two most expensive asset bundles directly to pre-compile them.

    After this sequence, the first real browser request gets a fully-loaded
    worker with a compiled asset cache — no double redirect, no blank page delay.
    """
    ssh = None
    try:
        ssh = create_ssh_connection(host, user, ssh_key_path)

        # ── Step 1: Check service is up ───────────────────────────────────
        exit_code, stdout, _ = execute_ssh_command(
            ssh, f"systemctl is-active {app_config.odoo_service_name}", timeout=10
        )
        if exit_code != 0:
            _logger.warning(
                "Odoo service not running (got: %s) — skipping warm-up", stdout.strip()
            )
            return

        base_url = f"http://localhost:{app_config.odoo_backend_running_port}"
        host_header = f"{company_name}.{app_config.base_domain}"

        # ── Step 2: Hit /web/login — loads DB registry in worker ─────────
        login_page_cmd = (
            f"curl -s -c /tmp/odoo_warmup_{company_name}.cookie "
            f"-o /dev/null -w '%{{http_code}}' "
            f"--max-time 30 "
            f"'{base_url}/web/login?db={company_name}' "
            f"-H 'Host: {host_header}'"
        )
        exit_code, http_code, _ = execute_ssh_command(ssh, login_page_cmd, timeout=35)
        _logger.info("Warm-up step 2 (/web/login): HTTP %s", http_code.strip())

        # ── Step 3: Authenticate — establishes session, triggers module init
        #            and asset bundle compilation ──────────────────────────
        auth_payload = (
            f'{{"jsonrpc":"2.0","method":"call","params":{{'
            f'"db":"{company_name}",'
            f'"login":"{app_config.internal_system_user_username}",'
            f'"password":"{app_config.internal_system_user_password}"'
            f"}}}}"
        )
        auth_cmd = (
            f"curl -s -c /tmp/odoo_warmup_{company_name}.cookie "
            f"-b /tmp/odoo_warmup_{company_name}.cookie "
            f"-o /tmp/odoo_warmup_{company_name}_auth.json "
            f"-w '%{{http_code}}' "
            f"--max-time 60 "
            f"-X POST '{base_url}/web/session/authenticate' "
            f"-H 'Host: {host_header}' "
            f"-H 'Content-Type: application/json' "
            f"-d '{auth_payload}'"
        )
        exit_code, http_code, stderr = execute_ssh_command(ssh, auth_cmd, timeout=65)
        http_code = http_code.strip()

        if http_code not in ("200", "303", "302"):
            _logger.warning(
                "Warm-up step 3 (auth): HTTP %s — assets may not be pre-compiled. "
                "Check internal_system_user credentials in config. stderr: %s",
                http_code,
                stderr[:200] if stderr else "",
            )
            # Still continue — the registry is at least loaded from step 2
        else:
            _logger.info(
                "Warm-up step 3 (authenticate): HTTP %s — session established",
                http_code,
            )

        # ── Step 4: Hit /web with session cookie — triggers main menu render
        #            and lazy JS bundle compilation ─────────────────────────
        web_cmd = (
            f"curl -s -b /tmp/odoo_warmup_{company_name}.cookie "
            f"-o /dev/null -w '%{{http_code}}' "
            f"--max-time 60 "
            f"'{base_url}/web#action=mail.action_discuss' "
            f"-H 'Host: {host_header}'"
        )
        exit_code, http_code, _ = execute_ssh_command(ssh, web_cmd, timeout=65)
        _logger.info("Warm-up step 4 (/web): HTTP %s", http_code.strip())

        # ── Step 5: Pre-hit the two heaviest asset bundles ────────────────
        #   web.assets_common  — shared JS/CSS loaded on every page
        #   web.assets_backend — backend-specific JS/CSS
        asset_bundles = [
            f"/web/assets/debug/web.assets_common.js?db={company_name}",
            f"/web/assets/debug/web.assets_backend.js?db={company_name}",
        ]
        for bundle_path in asset_bundles:
            asset_cmd = (
                f"curl -s -b /tmp/odoo_warmup_{company_name}.cookie "
                f"-o /dev/null -w '%{{http_code}}' "
                f"--max-time 120 "
                f"'{base_url}{bundle_path}' "
                f"-H 'Host: {host_header}'"
            )
            exit_code, http_code, _ = execute_ssh_command(ssh, asset_cmd, timeout=125)
            _logger.info(
                "Warm-up step 5 (asset %s): HTTP %s",
                bundle_path.split("/")[-1].split("?")[0],
                http_code.strip(),
            )

        # ── Cleanup: remove temp cookie file ─────────────────────────────
        execute_ssh_command(
            ssh,
            f"rm -f /tmp/odoo_warmup_{company_name}.cookie "
            f"/tmp/odoo_warmup_{company_name}_auth.json",
            timeout=5,
        )

        _logger.info("Odoo warm-up completed for company: %s", company_name)

    except Exception as e:
        _logger.warning("Odoo warm-up failed for %s: %s", company_name, str(e))
    finally:
        if ssh:
            try:
                ssh.close()
            except Exception as e:
                _logger.warning("Failed to close SSH connection: %s", str(e))


def _upsert_ir_config_parameter(
    ssh: paramiko.SSHClient,
    dbname: str,
    key: str,
    value: str,
    raise_on_error: bool = True,
) -> None:
    """Upsert a single ir_config_parameter (UPDATE + INSERT fallback)."""
    escaped_key = key.replace("'", "''")
    escaped_value = value.replace("'", "''")
    escaped_dbname = dbname.replace("'", "''")
    env_cmd = get_pg_env_cmd()

    # Try UPDATE
    update_cmd = (
        f"{env_cmd}psql -h localhost -U {app_config.odoo_pg_user} -d {escaped_dbname} "
        f"-c \"UPDATE ir_config_parameter SET value = '{escaped_value}', write_date = NOW(), write_uid = 1 "
        f"WHERE key = '{escaped_key}';\""
    )
    exit_code, _, stderr = execute_ssh_command(ssh, update_cmd, timeout=30)

    if exit_code != 0:
        msg = f"Failed to update ir_config_parameter '{key}': {stderr}"
        if raise_on_error:
            raise RuntimeError(msg)
        else:
            _logger.warning(msg)
            return

    # Check if row exists
    check_cmd = (
        f"{env_cmd}psql -h localhost -U {app_config.odoo_pg_user} -d {escaped_dbname} -tAc "
        f"\"SELECT 1 FROM ir_config_parameter WHERE key = '{escaped_key}';\""
    )
    exit_code, stdout, stderr = execute_ssh_command(ssh, check_cmd, timeout=30)
    if exit_code != 0:
        msg = f"Failed to check existence of '{key}': {stderr}"
        if raise_on_error:
            raise RuntimeError(msg)
        else:
            _logger.warning(msg)
            return

    # If not found, INSERT
    if stdout.strip() != "1":
        insert_cmd = (
            f"{env_cmd}psql -h localhost -U {app_config.odoo_pg_user} -d {escaped_dbname} "
            f'-c "INSERT INTO ir_config_parameter (key, value, create_date, write_date, create_uid, write_uid) '
            f"VALUES ('{escaped_key}', '{escaped_value}', NOW(), NOW(), 1, 1);\""
        )
        exit_code, _, stderr = execute_ssh_command(ssh, insert_cmd, timeout=30)
        if exit_code != 0:
            msg = f"Failed to insert ir_config_parameter '{key}': {stderr}"
            if raise_on_error:
                raise RuntimeError(msg)
            else:
                _logger.warning(msg)


def set_and_freeze_base_url(
    ssh: paramiko.SSHClient, dbname: str, full_url: str
) -> None:
    """Set web.base.url and freeze it."""

    _upsert_ir_config_parameter(
        ssh, dbname, "web.base.url", full_url, raise_on_error=True
    )
    _upsert_ir_config_parameter(
        ssh, dbname, "web.base.url.freeze", "True", raise_on_error=False
    )
    _logger.info(
        "Successfully set and froze web.base.url to %s for database %s",
        full_url,
        dbname,
    )
