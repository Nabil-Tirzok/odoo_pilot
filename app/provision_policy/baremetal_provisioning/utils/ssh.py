"""
Create connection for baremetal provision. this is helper class
"""

import logging
import paramiko

_logger = logging.getLogger(__name__)


# ------------------------------------------------------------------
#  SSH Helper Functions
# ------------------------------------------------------------------

def create_ssh_connection(host: str, user: str, ssh_key_path: str) -> paramiko.SSHClient:
    """Create and return an SSH connection to the target host ("host" or "host:port")."""
    try:
        port = 22
        name, sep, maybe_port = host.rpartition(":")
        if sep and maybe_port.isdigit() and ":" not in name:  # not an IPv6 address
            host, port = name, int(maybe_port)
        key = paramiko.RSAKey.from_private_key_file(ssh_key_path)
        ssh = paramiko.SSHClient()
        ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        ssh.connect(
            host,
            port=port,
            username=user,
            pkey=key,
            timeout=15,
            banner_timeout=15,
            auth_timeout=15,
            look_for_keys=False,
            allow_agent=False,
        )
        return ssh
    except Exception as e:
        _logger.error("Failed to create SSH connection to %s: %s", host, str(e))
        raise

def execute_ssh_command(
    ssh: paramiko.SSHClient,
    command: str,
    timeout: int = 60
    ) -> tuple[int, str, str]:
    """Execute a command via SSH and return exit code, stdout, stderr."""
    try:
        _logger.debug("Executing SSH command: %s", command)
        _, stdout, stderr = ssh.exec_command(command, timeout=timeout)
        exit_code = stdout.channel.recv_exit_status()
        stdout_output = stdout.read().decode().strip()
        stderr_output = stderr.read().decode().strip()

        _logger.debug("Command completed with exit code %s", exit_code)
        if exit_code != 0:
            _logger.warning("Command failed: %s", stderr_output)

        return exit_code, stdout_output, stderr_output

    except Exception as e:
        _logger.error("SSH command execution failed: %s", str(e))
        return -1, "", str(e)
