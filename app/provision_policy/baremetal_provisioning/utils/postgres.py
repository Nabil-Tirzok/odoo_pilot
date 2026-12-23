"""
Postgres utility functions
"""

import logging

import time
import paramiko
from app.config import config as app_config
from app.provision_policy.baremetal_provisioning.utils.ssh import execute_ssh_command

_logger = logging.getLogger(__name__)


def get_pg_env_cmd() -> str:
    """Get PostgreSQL environment setup command with password"""
    pg_password = str(app_config.odoo_pg_password)
    if pg_password:
        return f"export PGPASSWORD='{pg_password}' && "
    return ""

def verify_master_exists(ssh: paramiko.SSHClient, master: str):
    """Verify master database exists before proceeding"""
    env_cmd = get_pg_env_cmd()
    cmd = (
        f"{env_cmd}psql -h localhost -U {app_config.odoo_pg_user} -d postgres -tAc "
        f"\"SELECT 1 FROM pg_database WHERE datname='{master}';\""
    )
    _logger.debug("Checking master database existence: %s", master)
    exit_code, stdout, stderr = execute_ssh_command(ssh, cmd, timeout=30)

    if exit_code != 0:
        _logger.error("Failed to check master database: exit_code=%s, stderr=%s", exit_code, stderr)
        raise RuntimeError(f"Failed to check master database: {stderr}")

    if stdout.strip() != "1":
        raise RuntimeError(f"Master database '{master}' does not exist")

def database_exists(ssh: paramiko.SSHClient, dbname: str) -> bool:
    """Check if database exists (idempotency check)"""
    env_cmd = get_pg_env_cmd()
    cmd = (
        f"{env_cmd}psql -h localhost -U {app_config.odoo_pg_user} -d postgres -tAc "
        f"\"SELECT 1 FROM pg_database WHERE datname='{dbname}';\""
    )
    _logger.debug("Checking database existence: %s", dbname)
    exit_code, stdout, stderr = execute_ssh_command(ssh, cmd, timeout=30)

    if exit_code != 0:
        _logger.error("Failed to check database existence: exit_code=%s, stderr=%s"
                      , exit_code, stderr)
        raise RuntimeError(f"Failed to check database existence: {stderr}")

    exists = stdout.strip() == "1"
    _logger.debug("Database %s exists: %s", dbname, exists)
    return exists

def terminate_database_connections(ssh: paramiko.SSHClient, dbname: str):
    """Terminate all connections to a database to prevent locks during CREATE DATABASE"""
    env_cmd = get_pg_env_cmd()
    cmd = (
        f"{env_cmd}psql -h localhost -U {app_config.odoo_pg_user} -d postgres -c "
        f"\"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '{dbname}' AND pid <> pg_backend_pid();\""
    )
    _logger.debug("Terminating connections to database: %s", dbname)
    exit_code, _, stderr = execute_ssh_command(ssh, cmd, timeout=60)

    if exit_code != 0:
        _logger.warning("Failed to terminate connections to %s: %s", dbname, stderr)
    else:
        _logger.debug("Terminated connections to database: %s", dbname)

def create_database(ssh: paramiko.SSHClient, target: str, source: str):
    """Create database from template with proper error handling and connection management"""
    env_cmd = get_pg_env_cmd()

    cmd = (
        f"{env_cmd}psql -h localhost -U {app_config.odoo_pg_user} -d postgres "
        f"--set ON_ERROR_STOP=1 "
        f"-c \"CREATE DATABASE \\\"{target}\\\" WITH TEMPLATE \\\"{source}\\\" OWNER \\\"{app_config.odoo_pg_user}\\\";\""
    )

    _logger.debug("Creating database with command: %s", cmd.replace(env_cmd, "PGPASSWORD=*** && "))
    exit_code, _, stderr = execute_ssh_command(ssh, cmd, timeout=600)  # Increased timeout

    if exit_code != 0:
        error_msg = stderr.strip()
        if "database is being accessed by other users" in error_msg:
            _logger.warning("Database %s is locked, attempting force creation", source)
            # Try with CONNECTION LIMIT 0 to prevent new connections
            force_cmd = (
                f"{env_cmd}psql -h localhost -U {app_config.odoo_pg_user} -d postgres "
                f"--set ON_ERROR_STOP=1 "
                f"-c \"ALTER DATABASE \\\"{source}\\\" CONNECTION LIMIT 0; "
                f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '{source}' AND pid <> pg_backend_pid(); "
                f"CREATE DATABASE \\\"{target}\\\" WITH TEMPLATE \\\"{source}\\\" OWNER \\\"{app_config.odoo_pg_user}\\\"; "
                f"ALTER DATABASE \\\"{source}\\\" CONNECTION LIMIT -1;\""
            )
            exit_code, _, stderr = execute_ssh_command(ssh, force_cmd, timeout=600)

            if exit_code != 0:
                raise RuntimeError(f"Database creation failed even with force: {stderr}")
        else:
            raise RuntimeError(f"Database creation failed: {stderr}")

    max_retries = 3
    for attempt in range(max_retries):
        if database_exists(ssh, target):
            _logger.info("Database creation verified: %s", target)
            break
        if attempt < max_retries - 1:
            _logger.debug("Database verification failed, retrying in 2 seconds...")
            time.sleep(2)
    else:
        raise RuntimeError(f"Database '{target}' created but verification failed after {max_retries} attempts")

def update_user_password(ssh: paramiko.SSHClient, dbname: str, login: str, password: str):
    """Update user password with strict error handling"""
    # Escape password for SQL injection protection
    escaped_password = password.replace("'", "''")
    escaped_login = login.replace("'", "''")

    env_cmd = get_pg_env_cmd()
    cmd = (
        f"{env_cmd}psql -h localhost -U {app_config.odoo_pg_user} -d {dbname} "
        f"--set ON_ERROR_STOP=1 "
        f"-c \"UPDATE res_users SET password='{escaped_password}' WHERE login='{escaped_login}';\""
    )

    _logger.debug("Updating password for user: %s", login)
    exit_code, stdout, stderr = execute_ssh_command(ssh, cmd, timeout=60)

    if exit_code != 0:
        raise RuntimeError(f"Password update failed: {stderr}")

    count_cmd = (
        f"{env_cmd}psql -h localhost -U {app_config.odoo_pg_user} -d {dbname} -tAc "
        f"\"SELECT COUNT(*) FROM res_users WHERE login='{escaped_login}' AND password='{escaped_password}';\""
    )
    exit_code, stdout, stderr = execute_ssh_command(ssh, count_cmd, timeout=30)

    if exit_code != 0:
        raise RuntimeError(f"Password verification failed: {stderr}")

    if stdout.strip() != "1":
        raise RuntimeError(f"Password update failed for user {login} in {dbname}")

def drop_database(ssh: paramiko.SSHClient, dbname: str):
    """Safely drop database with proper error handling"""
    env_cmd = get_pg_env_cmd()

    terminate_database_connections(ssh, dbname)

    cmd = (
        f"{env_cmd}psql -h localhost -U {app_config.odoo_pg_user} -d postgres "
        f"--set ON_ERROR_STOP=1 "
        f"-c \"DROP DATABASE IF EXISTS \\\"{dbname}\\\" WITH (FORCE);\""
    )

    _logger.debug("Dropping database: %s", dbname)
    exit_code, _, stderr = execute_ssh_command(ssh, cmd, timeout=120)

    if exit_code != 0:
        raise RuntimeError(f"Database drop failed: {stderr}")

def grant_privileges_to_owner(ssh: paramiko.SSHClient, dbname: str):
    """Grant all privileges on all tables to the database owner."""
    env_cmd = get_pg_env_cmd()

    # Get the database owner
    owner_cmd = (
        f"{env_cmd}psql -h localhost -U {app_config.odoo_pg_user} -d postgres -tAc "
        f"\"SELECT pg_get_userbyid(datdba) FROM pg_database WHERE datname='{dbname}';\""
    )
    exit_code, stdout, stderr = execute_ssh_command(ssh, owner_cmd, timeout=30)
    if exit_code != 0:
        raise RuntimeError(f"Failed to get database owner: {stderr}")

    owner = stdout.strip()
    if not owner:
        raise RuntimeError(f"Database owner not found for {dbname}")

    _logger.info("Granting privileges to owner %s for database %s", owner, dbname)

    # Grant all privileges on all tables in public schema
    grant_cmd = (
        f"{env_cmd}psql -h localhost -U {app_config.odoo_pg_user} -d {dbname} "
        f"-c \"GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO {owner};\""
    )
    exit_code, stdout, stderr = execute_ssh_command(ssh, grant_cmd, timeout=60)
    if exit_code != 0:
        raise RuntimeError(f"Failed to grant privileges: {stderr}")

    # Grant all privileges on all sequences in public schema
    grant_seq_cmd = (
        f"{env_cmd}psql -h localhost -U {app_config.odoo_pg_user} -d {dbname} "
        f"-c \"GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO {owner};\""
    )
    exit_code, stdout, stderr = execute_ssh_command(ssh, grant_seq_cmd, timeout=60)
    if exit_code != 0:
        raise RuntimeError(f"Failed to grant sequence privileges: {stderr}")
