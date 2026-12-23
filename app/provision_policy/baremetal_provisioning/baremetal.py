"""
Bare metal VM conversion for Odoo orchestration.
Converts Kubernetes-based operations to SSH-based VM operations.
"""

import os
import logging
import time
import json
from typing import Dict, Any, List, Optional
import requests
import paramiko
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from app.config import config as app_config
from app.provision_policy.baremetal_provisioning.utils.odoo import (
    set_and_freeze_base_url,
    warm_odoo,
)
from app.provision_policy.baremetal_provisioning.utils.postgres import (
    create_database,
    database_exists,
    drop_database,
    grant_privileges_to_owner,
    terminate_database_connections,
    update_user_password,
    verify_master_exists,
)
from app.provision_policy.baremetal_provisioning.utils.ssh import (
    create_ssh_connection,
    execute_ssh_command,
)

_logger = logging.getLogger(__name__)


# ------------------------------------------------------------------
#  Resource base
# ------------------------------------------------------------------
class Resource:
    """
    Abstract base class for system resources (filestore, database, nginx).

    Subclasses must implement:
        - create(company_name, master, host, user, ssh_key_path, **kwargs)
        - delete(company_name, host, user, ssh_key_path, **kwargs)
        - clone(source, target, host, user, ssh_key_path, **kwargs)

    Each method should return a result dictionary containing:
        - status ("success" or "error")
        - component (resource name)
        - operation (create/delete/clone)
        - error (if applicable)
        - duration (execution time in seconds)
    """

    name: str = ""

    def create(
        self,
        company_name: str,
        master: str,
        host: str,
        user: str,
        ssh_key_path: str,
        **kwargs,
    ) -> Dict[
        str, Any
    ]:  # pylint: disable=unused-argument, too-many-arguments, no-self-use
        ...

    def delete(
        self, company_name: str, host: str, user: str, ssh_key_path: str, **kwargs
    ) -> Dict[
        str, Any
    ]:  # pylint: disable=unused-argument, too-many-arguments, no-self-use
        ...

    def clone(
        self,
        source: str,
        target: str,
        host: str,
        user: str,
        ssh_key_path: str,
        **kwargs,
    ) -> Dict[
        str, Any
    ]:  # pylint: disable=unused-argument, too-many-arguments, no-self-use
        ...


# ------------------------------------------------------------------
#  1. Filestore (Directory-based file operations via SSH)
# ------------------------------------------------------------------
class FilestoreResource(Resource):
    """
    VM-managed Odoo filestore resource via SSH.

    Responsibilities:
        - Create: clone filestore from master instance via hardlinks or copy.
        - Delete: remove filestore directory from VM.
        - Clone: create new filestore for target company from source.
    """

    name = "filestore"

    def _execute_shell_test(
        self, ssh: paramiko.SSHClient, test_args: list, timeout: int = 30
    ) -> tuple[int, str, str]:
        """
        Execute a test command using shell and return clear exit code.
        Returns (exit_code, stdout, stderr) where exit_code 0 means test passed.
        """
        try:
            # Convert test arguments to a shell command that gives us clear output
            shell_cmd = f"if test {' '.join(test_args)}; then echo 'TEST_RESULT:0'; else echo 'TEST_RESULT:1'; fi"

            exit_code, stdout, stderr = execute_ssh_command(
                ssh, shell_cmd, timeout=timeout
            )

            # Parse the test result from our custom output
            if "TEST_RESULT:0" in stdout:
                actual_exit_code = 0
            elif "TEST_RESULT:1" in stdout:
                actual_exit_code = 1
            else:
                actual_exit_code = exit_code  # Fallback to SSH command exit code

            return actual_exit_code, stdout.strip(), stderr.strip()

        except Exception as e:
            _logger.error("Failed to execute test command: %s", str(e))
            return -1, "", str(e)

    def _verify_copy_success(
        self, ssh: paramiko.SSHClient, source_path: str, target_path: str
    ) -> bool:
        """Verify that the copy operation was successful by checking file counts"""
        try:
            # Check if target directory exists and has content matching source
            check_cmd = (
                f"[ -d '{target_path}' ] && "
                f"SOURCE_COUNT=$(find '{source_path}' -type f | wc -l) && "
                f"TARGET_COUNT=$(find '{target_path}' -type f | wc -l) && "
                f"[ $SOURCE_COUNT -eq $TARGET_COUNT ] && "
                f"[ $TARGET_COUNT -gt 0 ] && "
                f'echo "VERIFICATION:SUCCESS:$SOURCE_COUNT" || echo "VERIFICATION:FAILED"'
            )

            exit_code, stdout, stderr = execute_ssh_command(ssh, check_cmd, timeout=60)

            if exit_code == 0 and "VERIFICATION:SUCCESS:" in stdout:
                file_count = stdout.split("VERIFICATION:SUCCESS:")[1].strip()
                _logger.info(
                    "Copy verification successful: %s -> %s (%s files)",
                    source_path,
                    target_path,
                    file_count,
                )
                return True
            else:
                _logger.error(
                    "Copy verification failed: %s -> %s, stderr: %s",
                    source_path,
                    target_path,
                    stderr,
                )
                return False

        except Exception as e:
            _logger.error("Error during copy verification: %s", str(e))
            return False

    def create(
        self,
        company_name: str,
        master: str,
        host: str,
        user: str,
        ssh_key_path: str,
        **kwargs,
    ) -> Dict[str, Any]:
        start = time.time()
        _logger.info(
            "Starting filestore creation for company: %s, master: %s",
            company_name,
            master,
        )
        ssh = None

        try:
            fs_path = str(app_config.filestore_path)
            source_path = os.path.join(fs_path, master).replace("\\", "/")
            target_path = os.path.join(fs_path, company_name).replace("\\", "/")

            _logger.debug("Connecting to filestore host: %s, user: %s", host, user)
            ssh = create_ssh_connection(host, user, ssh_key_path)

            _logger.debug("Using filestore path: %s", fs_path)

            # Enhanced idempotence checks with proper exit code handling
            _logger.debug("Performing idempotence checks...")

            # Check if source exists
            exit_code, stdout, stderr = self._execute_shell_test(
                ssh, ["-d", f"'{source_path}'"], timeout=30
            )
            if exit_code != 0:
                raise RuntimeError(
                    f"Master filestore '{master}' not found at path: {source_path}"
                )
            _logger.debug("Source filestore '%s' exists at: %s", master, source_path)

            # Check if target already exists
            exit_code, stdout, stderr = self._execute_shell_test(
                ssh, ["-e", f"'{target_path}'"], timeout=30
            )
            if exit_code == 0:  # exit code 0 means the path EXISTS
                raise RuntimeError(
                    f"Target filestore '{company_name}' already exists at path: {target_path}"
                )
            _logger.debug(
                "Target filestore '%s' does not exist at: %s", company_name, target_path
            )

            # Get source directory info for logging
            info_cmd = f"du -sh '{source_path}' 2>/dev/null || echo 'Size check failed'"
            exit_code, stdout, stderr = execute_ssh_command(ssh, info_cmd, timeout=30)
            if exit_code == 0 and stdout.strip():
                _logger.info("Source filestore size: %s", stdout.strip())

            # Try different copy methods with better error detection
            copy_success = False
            method_used = ""

            # Method 1: Try hard links (cp -al) - fastest for same filesystem
            _logger.debug("Attempting hardlink copy...")
            hardlink_cmd = f"cp -al '{source_path}' '{target_path}'"
            exit_code, stdout, stderr = execute_ssh_command(
                ssh, hardlink_cmd, timeout=120
            )

            if exit_code == 0:
                # Verify the copy was successful
                if self._verify_copy_success(ssh, source_path, target_path):
                    copy_success = True
                    method_used = "hardlink"
                    _logger.info("Hardlink copy successful for %s", company_name)
                else:
                    _logger.warning(
                        "Hardlink copy completed but verification failed, cleaning up..."
                    )
                    # Clean up failed attempt
                    cleanup_cmd = f"rm -rf '{target_path}'"
                    execute_ssh_command(ssh, cleanup_cmd, timeout=60)
            else:
                _logger.debug("Hardlink copy failed: %s", stderr)

            # Method 2: Fallback to regular recursive copy (cp -r)
            if not copy_success:
                _logger.debug("Attempting regular recursive copy...")
                copy_cmd = f"cp -r '{source_path}' '{target_path}'"
                exit_code, stdout, stderr = execute_ssh_command(
                    ssh, copy_cmd, timeout=300
                )

                if exit_code == 0:
                    if self._verify_copy_success(ssh, source_path, target_path):
                        copy_success = True
                        method_used = "recursive_copy"
                        _logger.info("Recursive copy successful for %s", company_name)
                    else:
                        # Clean up failed attempt
                        cleanup_cmd = f"rm -rf '{target_path}'"
                        execute_ssh_command(ssh, cleanup_cmd, timeout=60)
                        raise RuntimeError(
                            "Copy verification failed after recursive copy"
                        )
                else:
                    _logger.debug("Recursive copy failed: %s", stderr)

            # Method 3: Last resort - rsync if available
            if not copy_success:
                _logger.debug("Attempting rsync copy...")
                # Create target directory first for rsync
                mkdir_cmd = f"mkdir -p '{target_path}'"
                exit_code, stdout, stderr = execute_ssh_command(
                    ssh, mkdir_cmd, timeout=30
                )

                if exit_code == 0:
                    rsync_cmd = f"rsync -a '{source_path}/' '{target_path}/'"
                    exit_code, stdout, stderr = execute_ssh_command(
                        ssh, rsync_cmd, timeout=300
                    )

                    if exit_code == 0:
                        if self._verify_copy_success(ssh, source_path, target_path):
                            copy_success = True
                            method_used = "rsync"
                            _logger.info("Rsync copy successful for %s", company_name)
                        else:
                            cleanup_cmd = f"rm -rf '{target_path}'"
                            execute_ssh_command(ssh, cleanup_cmd, timeout=60)
                            raise RuntimeError("Copy verification failed after rsync")
                    else:
                        _logger.debug("Rsync also failed: %s", stderr)
                else:
                    _logger.debug(
                        "Failed to create target directory for rsync: %s", stderr
                    )

            if not copy_success:
                raise RuntimeError(f"All copy methods failed for {company_name}")

            # Final verification with detailed info
            info_cmd = f"ls -la '{target_path}' | head -5 && echo '---' && du -sh '{target_path}'"
            exit_code, stdout, stderr = execute_ssh_command(ssh, info_cmd, timeout=30)
            if exit_code == 0:
                _logger.info("Target directory created successfully: %s", stdout)

            _logger.info(
                "Filestore creation completed for company: %s using %s",
                company_name,
                method_used,
            )
            return {
                "status": "success",
                "component": self.name,
                "operation": "create",
                "method": method_used,
                "duration": time.time() - start,
            }

        except Exception as exc:
            _logger.error(
                "Filestore creation failed for company: %s, error: %s",
                company_name,
                str(exc),
                exc_info=True,
            )

            # Cleanup on failure
            try:
                if ssh:  # Only cleanup if we have an SSH connection
                    target_path = os.path.join(
                        str(app_config.filestore_path), company_name
                    ).replace("\\", "/")
                    cleanup_cmd = f"rm -rf '{target_path}'"
                    execute_ssh_command(ssh, cleanup_cmd, timeout=60)
                    _logger.info(
                        "Cleaned up failed filestore creation for %s", company_name
                    )
            except Exception as cleanup_exc:
                _logger.warning(
                    "Failed to cleanup after error for %s: %s",
                    company_name,
                    str(cleanup_exc),
                )

            return {
                "status": "error",
                "component": self.name,
                "operation": "create",
                "error": str(exc),
                "duration": time.time() - start,
            }
        finally:
            if ssh:
                try:
                    ssh.close()
                    _logger.debug("SSH connection closed")
                except Exception as e:
                    _logger.warning("Failed to close SSH connection: %s", str(e))

    def delete(
        self, company_name: str, host: str, user: str, ssh_key_path: str, **kwargs
    ) -> Dict[str, Any]:
        start = time.time()
        _logger.info("Starting filestore deletion for company: %s", company_name)
        ssh = None

        try:
            fs_path = str(app_config.filestore_path)
            target_path = os.path.join(fs_path, company_name).replace("\\", "/")

            _logger.debug("Connecting to filestore host: %s, user: %s", host, user)
            ssh = create_ssh_connection(host, user, ssh_key_path)

            _logger.debug("Using filestore path: %s", fs_path)

            # Check if directory exists before attempting deletion
            exit_code, stdout, stderr = self._execute_shell_test(
                ssh, ["-d", f"'{target_path}'"], timeout=30
            )

            if exit_code != 0:
                _logger.info(
                    "Filestore directory '%s' does not exist, nothing to delete",
                    company_name,
                )
                return {
                    "status": "success",
                    "component": self.name,
                    "operation": "delete",
                    "message": "Directory did not exist",
                    "duration": time.time() - start,
                }

            # Get directory size before deletion for logging
            size_cmd = f"du -sh '{target_path}' 2>/dev/null || echo 'Size check failed'"
            exit_code, stdout, stderr = execute_ssh_command(ssh, size_cmd, timeout=30)
            if exit_code == 0 and stdout.strip():
                _logger.info(
                    "Deleting filestore directory '%s' (size: %s)",
                    company_name,
                    stdout.strip(),
                )

            # Perform deletion
            rm_cmd = f"rm -rf '{target_path}'"
            exit_code, stdout, stderr = execute_ssh_command(ssh, rm_cmd, timeout=120)

            if exit_code != 0:
                raise RuntimeError(f"Delete command failed: {stderr}")

            # Verify deletion was successful
            exit_code, stdout, stderr = self._execute_shell_test(
                ssh, ["-e", f"'{target_path}'"], timeout=30
            )

            if exit_code == 0:  # If exit code is 0, the path still exists
                raise RuntimeError(
                    "Deletion verification failed - directory still exists"
                )

            _logger.info(
                "Filestore deletion completed successfully for company: %s",
                company_name,
            )
            return {
                "status": "success",
                "component": self.name,
                "operation": "delete",
                "duration": time.time() - start,
            }

        except Exception as exc:
            _logger.error(
                "Filestore deletion failed for company: %s, error: %s",
                company_name,
                str(exc),
                exc_info=True,
            )
            return {
                "status": "error",
                "component": self.name,
                "operation": "delete",
                "error": str(exc),
                "duration": time.time() - start,
            }
        finally:
            if ssh:
                try:
                    ssh.close()
                    _logger.debug("SSH connection closed")
                except Exception as e:
                    _logger.warning("Failed to close SSH connection: %s", str(e))

    def clone(
        self,
        source: str,
        target: str,
        host: str,
        user: str,
        ssh_key_path: str,
        **kwargs,
    ) -> Dict[str, Any]:
        start = time.time()
        _logger.info(
            "Starting filestore clone from source: %s to target: %s", source, target
        )
        ssh = None

        try:
            fs_path = str(app_config.filestore_path)
            src_dir = os.path.join(fs_path, source).replace("\\", "/")
            tgt_dir = os.path.join(fs_path, target).replace("\\", "/")

            _logger.debug("Connecting to filestore host: %s, user: %s", host, user)
            ssh = create_ssh_connection(host, user, ssh_key_path)

            _logger.debug("Using filestore path: %s", fs_path)

            # Ensure source exists and target does not
            exit_code, stdout, stderr = self._execute_shell_test(
                ssh, ["-d", f"'{src_dir}'"], timeout=30
            )
            if exit_code != 0:
                raise RuntimeError(f"Source filestore '{source}' not found")

            exit_code, stdout, stderr = self._execute_shell_test(
                ssh, ["-e", f"'{tgt_dir}'"], timeout=30
            )
            if exit_code == 0:  # If exit code is 0, the path exists
                raise RuntimeError(f"Target filestore '{target}' already exists")

            # Try hardlink copy first (preserves ownership!)
            _logger.debug("Attempting hardlink copy for clone...")
            hardlink_cmd = f"cp -al '{src_dir}' '{tgt_dir}'"
            exit_code, _, stderr = execute_ssh_command(ssh, hardlink_cmd, timeout=120)

            copy_success = False

            if exit_code == 0:
                if self._verify_copy_success(ssh, src_dir, tgt_dir):
                    copy_success = True
                    _logger.info("Hardlink clone successful for %s", target)
                else:
                    _logger.warning(
                        "Hardlink clone completed but verification failed, cleaning up..."
                    )
                    cleanup_cmd = f"rm -rf '{tgt_dir}'"
                    execute_ssh_command(ssh, cleanup_cmd, timeout=60)
            else:
                _logger.debug("Hardlink clone failed: %s", stderr)

            # Fallback to recursive copy + chown
            if not copy_success:
                _logger.debug("Attempting recursive copy for clone...")
                copy_cmd = f"cp -r '{src_dir}' '{tgt_dir}'"
                exit_code, _, stderr = execute_ssh_command(ssh, copy_cmd, timeout=300)

                if exit_code == 0:
                    if self._verify_copy_success(ssh, src_dir, tgt_dir):
                        # Preserve ownership: get source dir owner and chown target
                        _logger.debug("Preserving ownership for cloned filestore...")
                        owner_cmd = f"stat -c '%U:%G' '{src_dir}'"
                        exit_code, owner_output, stderr = execute_ssh_command(
                            ssh, owner_cmd, timeout=30
                        )

                        if exit_code == 0 and owner_output.strip():
                            owner = owner_output.strip()
                            chown_cmd = f"chown -R {owner} '{tgt_dir}'"
                            exit_code, _, stderr = execute_ssh_command(
                                ssh, chown_cmd, timeout=60
                            )

                            if exit_code != 0:
                                _logger.warning(
                                    "Failed to set ownership on cloned filestore: %s",
                                    stderr,
                                )
                            else:
                                _logger.info(
                                    "Ownership preserved for cloned filestore: %s",
                                    owner,
                                )

                        copy_success = True
                        _logger.info("Recursive clone successful for %s", target)
                    else:
                        cleanup_cmd = f"rm -rf '{tgt_dir}'"
                        execute_ssh_command(ssh, cleanup_cmd, timeout=60)
                        raise RuntimeError(
                            "Clone verification failed after recursive copy"
                        )
                else:
                    _logger.debug("Recursive copy failed: %s", stderr)

            if not copy_success:
                raise RuntimeError(f"All clone methods failed for {target}")

            _logger.info(
                "Filestore clone completed successfully from source: %s to target: %s",
                source,
                target,
            )
            return {
                "status": "success",
                "component": self.name,
                "operation": "clone",
                "duration": time.time() - start,
            }

        except Exception as exc:
            _logger.error(
                "Filestore clone failed from source: %s to target: %s, error: %s",
                source,
                target,
                str(exc),
                exc_info=True,
            )

            # Cleanup on failure
            try:
                if ssh:  # Only cleanup if we have an SSH connection
                    tgt_dir = os.path.join(
                        str(app_config.filestore_path), target
                    ).replace("\\", "/")
                    cleanup_cmd = f"rm -rf '{tgt_dir}'"
                    execute_ssh_command(ssh, cleanup_cmd, timeout=60)
                    _logger.info("Cleaned up failed clone for target: %s", target)
            except Exception as cleanup_exc:
                _logger.warning(
                    "Failed to cleanup after clone error for target: %s: %s",
                    target,
                    str(cleanup_exc),
                )

            return {
                "status": "error",
                "component": self.name,
                "operation": "clone",
                "error": str(exc),
                "duration": time.time() - start,
            }
        finally:
            if ssh:
                try:
                    ssh.close()
                    _logger.debug("SSH connection closed")
                except Exception as e:
                    _logger.warning("Failed to close SSH connection: %s", str(e))


# ------------------------------------------------------------------
#  2. Database (VM-based PostgreSQL operations via SSH) - FIXED
# ------------------------------------------------------------------
class DatabaseResource(Resource):
    """
    VM-managed PostgreSQL database resource via SSH.

    Responsibilities:
        - Create: clone database from master instance with password update.
        - Delete: remove database from PostgreSQL server.
        - Clone: create new database from source with data copy.
    """

    name = "database"

    def create(
        self,
        company_name: str,
        master: str,
        host: str,
        user: str,
        ssh_key_path: str,
        **kwargs,
    ) -> Dict[str, Any]:
        start = time.time()
        password = kwargs.get("password")
        login = kwargs.get("login")
        _logger.info(
            "Starting database creation for company: %s, master: %s",
            company_name,
            master,
        )

        # Track if we need to cleanup
        db_created = False
        password_updated = False
        warmup_completed = False
        ssh = None

        try:
            _logger.debug("Connecting to database host: %s, user: %s", host, user)
            ssh = create_ssh_connection(host, user, ssh_key_path)

            # 1. Verify master exists FIRST
            verify_master_exists(ssh, master)
            _logger.info("Master database '%s' verified", master)

            # 2. Verify target doesn't exist
            if database_exists(ssh, company_name):
                raise RuntimeError(f"Database '{company_name}' already exists")
            _logger.info(
                "Target database '%s' does not exist - proceeding", company_name
            )

            # 3. Terminate connections to template database before cloning
            _logger.info("Terminating connections to template database: %s", master)
            terminate_database_connections(ssh, master)

            # 4. Create database (CRITICAL STEP - must succeed)
            _logger.info(
                "Creating database '%s' from template '%s'", company_name, master
            )
            create_database(ssh, company_name, master)
            db_created = True  # Mark as created for potential rollback
            _logger.info("Database '%s' created successfully", company_name)

            # 4.5. Grant privileges to owner (NEW STEP)
            grant_privileges_to_owner(ssh, company_name)

            # 5. Update password (CRITICAL STEP - must succeed)
            if password and login:
                _logger.info(
                    "Updating password for user '%s' in database '%s'",
                    login,
                    company_name,
                )
                update_user_password(ssh, company_name, login, password)
                password_updated = True
                _logger.info("Password updated successfully for user '%s'", login)

            # 6. Set and freeze web.base.url
            _logger.info(
                "Setting and freezing web.base.url for company: %s", company_name
            )
            full_url = f"{app_config.url_base_scheme}://{company_name}.{app_config.base_domain}"
            set_and_freeze_base_url(ssh, dbname=company_name, full_url=full_url)

            # 7. Warm up (NON-CRITICAL - can fail without rollback)
            try:
                _logger.info("Starting Odoo warm-up for: %s", company_name)
                warm_odoo(host, user, ssh_key_path, company_name)
                warmup_completed = True
                _logger.info("Prewarm up completed for: %s", company_name)
            except Exception as e:
                _logger.warning("Odoo warm-up failed for %s: %s", company_name, str(e))
                # NON-CRITICAL: Continue since DB is usable

            _logger.info(
                "Database creation completed successfully for company: %s", company_name
            )
            return {
                "status": "success",
                "component": self.name,
                "operation": "create",
                "details": {
                    "db_created": True,
                    "password_updated": password_updated,
                    "warmup_completed": warmup_completed,
                },
                "duration": time.time() - start,
            }

        except Exception as exc:
            _logger.error(
                "Database creation failed for company: %s, error: %s",
                company_name,
                str(exc),
                exc_info=True,
            )

            # TRANSACTIONAL ROLLBACK: Only cleanup if needed
            if db_created and ssh:
                try:
                    _logger.warning(
                        "Rolling back database creation for: %s", company_name
                    )
                    drop_database(ssh, company_name)
                    _logger.info(
                        "Rolled back database %s after creation failure", company_name
                    )
                except Exception as cleanup_exc:
                    _logger.critical(
                        "FAILED TO ROLLBACK database %s: %s",
                        company_name,
                        str(cleanup_exc),
                    )
                    # Still re-raise original error - but note cleanup failure
                    raise RuntimeError(
                        f"Database created but failed during setup AND rollback failed: {str(exc)}. "
                        f"Cleanup error: {str(cleanup_exc)}"
                    ) from exc

            # Re-raise the original error with context
            return {
                "status": "error",
                "component": self.name,
                "operation": "create",
                "error": str(exc),
                "duration": time.time() - start,
            }

        finally:
            # Final state logging for observability
            status = "completed" if db_created and password_updated else "rolled_back"
            _logger.info(
                "Database operation for %s ended in state: %s", company_name, status
            )
            if ssh:
                try:
                    ssh.close()
                    _logger.debug("SSH connection closed")
                except Exception as e:
                    _logger.warning("Failed to close SSH connection: %s", str(e))

    def delete(
        self, company_name: str, host: str, user: str, ssh_key_path: str, **kwargs
    ) -> Dict[str, Any]:
        start = time.time()
        _logger.info("Starting database deletion for company: %s", company_name)
        ssh = None

        try:
            _logger.debug("Connecting to database host: %s, user: %s", host, user)
            ssh = create_ssh_connection(host, user, ssh_key_path)

            # Verify database exists first
            if not database_exists(ssh, company_name):
                _logger.info(
                    "Database %s does not exist - skipping deletion", company_name
                )
                return {
                    "status": "success",
                    "component": self.name,
                    "operation": "delete",
                    "message": "Database did not exist",
                    "duration": time.time() - start,
                }

            # Drop database
            drop_database(ssh, company_name)

            _logger.info(
                "Database deletion completed successfully for company: %s", company_name
            )
            return {
                "status": "success",
                "component": self.name,
                "operation": "delete",
                "duration": time.time() - start,
            }

        except Exception as exc:
            _logger.error(
                "Database deletion failed for company: %s, error: %s",
                company_name,
                str(exc),
                exc_info=True,
            )
            return {
                "status": "error",
                "component": self.name,
                "operation": "delete",
                "error": str(exc),
                "duration": time.time() - start,
            }
        finally:
            if ssh:
                try:
                    ssh.close()
                    _logger.debug("SSH connection closed")
                except Exception as e:
                    _logger.warning("Failed to close SSH connection: %s", str(e))

    def clone(
        self,
        source: str,
        target: str,
        host: str,
        user: str,
        ssh_key_path: str,
        **kwargs,
    ) -> Dict[str, Any]:
        start = time.time()
        password = kwargs.get("password")
        login = kwargs.get("login")
        _logger.info(
            "Starting database clone from source: %s to target: %s", source, target
        )

        db_created = False
        password_updated = False
        ssh = None

        try:
            _logger.info("Connecting to database host: %s, user: %s", host, user)
            ssh = create_ssh_connection(host, user, ssh_key_path)

            # 1. Verify source exists
            if not database_exists(ssh, source):
                raise RuntimeError(f"Source database '{source}' does not exist")

            # 2. Verify target doesn't exist
            if database_exists(ssh, target):
                raise RuntimeError(f"Target database '{target}' already exists")

            # 3. Terminate connections to source database
            terminate_database_connections(ssh, source)

            # 4. Create database from source template
            create_database(ssh, target, source)
            db_created = True

            # 4.5. Grant privileges to owner (NEW STEP)
            grant_privileges_to_owner(ssh, target)

            # 5. Update password (CRITICAL STEP - must succeed)
            if password and login:
                update_user_password(ssh, target, login, password)
                password_updated = True

            # 6. Set and freeze web.base.url
            _logger.info(
                "Setting and freezing web.base.url for cloned company: %s", target
            )
            full_url = (
                f"{app_config.url_base_scheme}://{target}.{app_config.base_domain}"
            )
            set_and_freeze_base_url(ssh, dbname=target, full_url=full_url)

            _logger.info(
                "Database clone completed successfully from source: %s to target: %s",
                source,
                target,
            )
            return {
                "status": "success",
                "component": self.name,
                "operation": "clone",
                "duration": time.time() - start,
                "details": {"db_created": True, "password_updated": password_updated},
            }

        except Exception as exc:
            _logger.error(
                "Database clone failed from source: %s to target: %s, error: %s",
                source,
                target,
                str(exc),
                exc_info=True,
            )

            # TRANSACTIONAL ROLLBACK
            if db_created and ssh:
                try:
                    drop_database(ssh, target)
                    _logger.info("Rolled back database %s after clone failure", target)
                except Exception as cleanup_exc:
                    _logger.critical(
                        "FAILED TO ROLLBACK cloned database %s: %s",
                        target,
                        str(cleanup_exc),
                    )

            return {
                "status": "error",
                "component": self.name,
                "operation": "clone",
                "error": str(exc),
                "duration": time.time() - start,
            }
        finally:
            if ssh:
                try:
                    ssh.close()
                    _logger.debug("SSH connection closed")
                except Exception as e:
                    _logger.warning("Failed to close SSH connection: %s", str(e))


# ------------------------------------------------------------------
#  3. Nginx vhost
# ------------------------------------------------------------------
class NginxResource(Resource):
    """
    Nginx virtual host resource managed over SSH.

    Responsibilities:
        - Create: render a vhost config from template and reload nginx.
        - Delete: remove vhost config and reload nginx.
        - Clone: create new vhost for target company.
    """

    name = "nginx"

    def create(
        self,
        company_name: str,
        master: str,
        host: str,
        user: str,
        ssh_key_path: str,
        **kwargs,
    ) -> Dict[str, Any]:
        start = time.time()
        _logger.info(
            "Starting nginx vhost creation for company: %s, host: %s",
            company_name,
            host,
        )
        nginx_host: str = str(app_config.nginx_host)

        ssh = None
        conf_path = None
        server_name = None
        try:
            nginx_conf_dir: str = str(app_config.nginx_conf_folder)
            template_name: str = str(app_config.nginx_template_file_name)
            url_base_path: str = str(app_config.base_domain)
            server_name = f"{company_name}.{url_base_path}"

            _logger.debug("Connecting to nginx host: %s, user: %s", nginx_host, user)

            ssh = create_ssh_connection(nginx_host, user, ssh_key_path)

            template_path = os.path.join(nginx_conf_dir, template_name)
            conf_path = os.path.join(nginx_conf_dir, f"{server_name}.conf")

            cmd = (
                f"export COMPANY_NAME='{company_name}' && "
                f"export URL_BASE_PATH='{url_base_path}' && "
                f"export SERVER_NAME='{server_name}' && "
                f"export UPSTREAM_HOST='{host}' && "
                f"export X_TZK_DB_HEADER='' && "  # ← explicitly set to empty string
                f"envsubst '$COMPANY_NAME $URL_BASE_PATH $SERVER_NAME $UPSTREAM_HOST $X_TZK_DB_HEADER' "
                f"< {template_path} > {conf_path} && "
                f"nginx -t && "
                f"sudo systemctl reload nginx"
            )

            _logger.debug("Executing nginx create command: %s", cmd)
            exit_code, stdout_output, stderr_output = execute_ssh_command(
                ssh, cmd, timeout=30
            )

            if exit_code != 0:
                error_msg = f"Command failed with exit code {exit_code}. Stderr: {stderr_output}. Stdout: {stdout_output}"
                _logger.error("Nginx command execution failed: %s", error_msg)
                # Trigger rollback
                self._cleanup_nginx_conf(ssh, conf_path)
                raise RuntimeError(error_msg)

            if stderr_output.strip():
                _logger.warning(
                    "Nginx command completed with warnings: %s", stderr_output
                )

            _logger.info("Nginx vhost creation completed for company: %s", company_name)
            return {
                "status": "success",
                "component": self.name,
                "operation": "create",
                "duration": time.time() - start,
                "dns": server_name,
            }
        except Exception as exc:
            _logger.error(
                "Nginx vhost creation failed for company: %s, error: %s",
                company_name,
                str(exc),
                exc_info=True,
            )
            # Attempt rollback only if conf_path was set
            if ssh and conf_path:
                self._cleanup_nginx_conf(ssh, conf_path)
            return {
                "status": "error",
                "component": self.name,
                "operation": "create",
                "error": str(exc),
                "duration": time.time() - start,
                "dns": server_name,
            }
        finally:
            if ssh:
                try:
                    ssh.close()
                    _logger.debug("SSH connection closed")
                except Exception as e:
                    _logger.warning("Failed to close SSH connection: %s", str(e))

    def _cleanup_nginx_conf(self, ssh, conf_path: str):
        """Remove the nginx config file if it exists."""
        try:
            cleanup_cmd = f"rm -f {conf_path}"
            _logger.debug("Cleaning up nginx config: %s", cleanup_cmd)
            execute_ssh_command(ssh, cleanup_cmd, timeout=10)
        except Exception as e:
            _logger.warning("Failed to clean up nginx config %s: %s", conf_path, str(e))

    def delete(
        self, company_name: str, host: str, user: str, ssh_key_path: str, **kwargs
    ) -> Dict[str, Any]:
        start = time.time()
        _logger.info("Starting nginx vhost deletion for company: %s", company_name)
        nginx_host: str = str(app_config.nginx_host)
        ssh = None
        try:
            nginx_conf_dir = str(app_config.nginx_conf_folder)
            url_base_path: str = str(app_config.base_domain)
            _logger.debug("Connecting to nginx host: %s, user: %s", nginx_host, user)

            ssh = create_ssh_connection(nginx_host, user, ssh_key_path)

            conf_path = os.path.join(
                nginx_conf_dir, f"{company_name}.{url_base_path}.conf"
            )

            # Added nginx -t to test configuration before reloading
            cmd = (
                f"rm -f {conf_path} && " f"nginx -t && " f"sudo systemctl reload nginx"
            )

            _logger.debug("Executing nginx delete command: %s", cmd)
            exit_code, stdout_output, stderr_output = execute_ssh_command(
                ssh, cmd, timeout=30
            )

            if exit_code != 0:
                error_msg = f"Command failed with exit code {exit_code}. Stderr: {stderr_output}. Stdout: {stdout_output}"
                _logger.error("Nginx delete command execution failed: %s", error_msg)
                raise RuntimeError(error_msg)

            # Log any warnings even if command succeeded
            if stderr_output.strip():
                _logger.warning(
                    "Nginx delete command completed with warnings: %s", stderr_output
                )

            _logger.info("Nginx vhost deletion completed for company: %s", company_name)
            return {
                "status": "success",
                "component": self.name,
                "operation": "delete",
                "duration": time.time() - start,
            }
        except Exception as exc:
            _logger.error(
                "Nginx vhost deletion failed for company: %s, error: %s",
                company_name,
                str(exc),
                exc_info=True,
            )
            return {
                "status": "error",
                "component": self.name,
                "operation": "delete",
                "error": str(exc),
                "duration": time.time() - start,
            }
        finally:
            if ssh:
                try:
                    ssh.close()
                    _logger.debug("SSH connection closed")
                except Exception as e:
                    _logger.warning("Failed to close SSH connection: %s", str(e))

    def clone(
        self,
        source: str,
        target: str,
        host: str,
        user: str,
        ssh_key_path: str,
        **kwargs,
    ) -> Dict[str, Any]:
        _logger.info(
            "Starting nginx vhost clone from source: %s to target: %s", source, target
        )
        result = self.create(target, source, host, user, ssh_key_path, **kwargs)
        if result["status"] == "success":
            _logger.info(
                "Nginx vhost clone completed from source: %s to target: %s",
                source,
                target,
            )
        return result

    def update_dns(
        self,
        company_name: str,
        host: str,
        user: str,
        ssh_key_path: str,
        custom_domain: str,
        **kwargs,
    ) -> Dict[str, Any]:
        start = time.time()
        _logger.info(
            "Starting nginx custom domain update for company: %s, domain: %s",
            company_name,
            custom_domain,
        )
        nginx_host = str(app_config.nginx_host)
        ssh = None
        db_ssh = None

        try:
            nginx_conf_dir = str(app_config.nginx_conf_folder)
            template_name = str(app_config.nginx_template_file_name)
            url_base_path = str(app_config.base_domain)

            ssh = create_ssh_connection(nginx_host, user, ssh_key_path)
            db_ssh = create_ssh_connection(host, user, ssh_key_path)

            # Original conf path (from create): {company_name}.{base_domain}.conf
            original_conf_path = os.path.join(
                nginx_conf_dir, f"{company_name}.{url_base_path}.conf"
            )
            # New conf path: use custom domain in filename for clarity (optional, but clean)
            new_conf_path = os.path.join(nginx_conf_dir, f"{custom_domain}.conf")
            backup_path = original_conf_path + ".backup"

            template_path = os.path.join(nginx_conf_dir, template_name)
            x_tzk_db = f"{company_name}"

            # Step 1: Back up current config (if exists)
            backup_cmd = (
                f"cp -f '{original_conf_path}' '{backup_path}' 2>/dev/null || true"
            )
            _logger.debug("Backing up current config: %s", backup_cmd)
            execute_ssh_command(ssh, backup_cmd, timeout=10)

            # Step 2: Generate NEW config with custom domain + X-TZK-DB
            # Note: We reuse the SAME template, but now inject SERVER_NAME and X_TZK_DB_HEADER
            render_cmd = (
                f"export COMPANY_NAME='{self._generate_unique_upstream_name(company_name)}' && "
                f"export SERVER_NAME='{custom_domain}' && "
                f"export UPSTREAM_HOST='{host}' && "
                f"export X_TZK_DB_HEADER='proxy_set_header X-TZK-DB \"{x_tzk_db}\";' && "
                f"envsubst '$COMPANY_NAME $SERVER_NAME $UPSTREAM_HOST $X_TZK_DB_HEADER' "
                f"< '{template_path}' > '{new_conf_path}'"
            )
            _logger.debug("Rendering new Nginx config: %s", render_cmd)
            exit_code, stdout, stderr = execute_ssh_command(ssh, render_cmd, timeout=15)
            if exit_code != 0:
                raise RuntimeError(f"Failed to render new config: {stderr}")

            # Step 3: Test Nginx with NEW config
            test_cmd = "nginx -t"
            _logger.debug("Testing Nginx config")
            exit_code, stdout, stderr = execute_ssh_command(ssh, test_cmd, timeout=10)
            if exit_code != 0:
                # Rollback immediately
                self._rollback_config(
                    ssh, new_conf_path, backup_path, original_conf_path
                )
                raise RuntimeError(f"Nginx config test failed: {stderr}")

            # Step 4: Reload Nginx
            reload_cmd = "sudo systemctl reload nginx"
            exit_code, stdout, stderr = execute_ssh_command(ssh, reload_cmd, timeout=15)
            if exit_code != 0:
                self._rollback_config(
                    ssh, new_conf_path, backup_path, original_conf_path
                )
                raise RuntimeError(f"Nginx reload failed: {stderr}")

            # Step 5: Success — clean up
            cleanup_cmd = f"rm -f '{backup_path}' '{original_conf_path}'"
            execute_ssh_command(ssh, cleanup_cmd, timeout=10)

            # Step 6: Update Odoo web.base.url to custom domain
            full_url = f"{app_config.url_base_scheme}://{custom_domain}"
            set_and_freeze_base_url(db_ssh, dbname=company_name, full_url=full_url)
            _logger.info("Custom domain update succeeded for %s", company_name)

            return {
                "status": "success",
                "component": self.name,
                "operation": "update_dns",
                "dns": custom_domain,
                "duration": time.time() - start,
            }

        except Exception as exc:
            _logger.error(
                "Custom domain update failed for %s: %s",
                company_name,
                str(exc),
                exc_info=True,
            )
            return {
                "status": "error",
                "component": self.name,
                "operation": "update_dns",
                "error": str(exc),
                "duration": time.time() - start,
            }
        finally:
            if ssh:
                try:
                    ssh.close()
                    _logger.debug("SSH connection closed")
                except Exception as e:
                    _logger.warning("Failed to close SSH connection: %s", str(e))
            if db_ssh:
                try:
                    db_ssh.close()
                    _logger.debug("DB SSH connection closed")
                except Exception as e:
                    _logger.warning("Failed to close DB SSH connection: %s", str(e))

    def _rollback_config(
        self, ssh, new_conf_path: str, backup_path: str, original_conf_path: str
    ):
        """Restore backup and reload nginx if possible."""
        try:
            # Restore original config
            restore_cmd = f"mv '{backup_path}' '{original_conf_path}'"
            execute_ssh_command(ssh, restore_cmd, timeout=10)
            # Remove failed new config
            execute_ssh_command(ssh, f"rm -f '{new_conf_path}'", timeout=5)
            # Reload to restore working state
            execute_ssh_command(
                ssh, "nginx -t && sudo systemctl reload nginx", timeout=15
            )
            _logger.info("Rolled back to previous Nginx config")
        except Exception as e:
            _logger.error("Rollback failed: %s", str(e))

    def _generate_unique_upstream_name(self, company_name: str) -> str:
        """Generate unique upstream name like 'tzk11_1731168923'"""
        timestamp = int(time.time())  # e.g., 1731168923
        return f"{company_name}_{timestamp}"


class ModuleResource(Resource):
    """
    Odoo module installer via JSON-RPC (no restart needed).

    Responsibilities:
        - Install modules in an existing Odoo database.
        - Best-effort: continues even if some modules fail.
        - Uses Odoo's native install flow (immediate, no restart).
    """

    name = "module"

    def install_modules(
        self,
        company_name: str,
        host: str,
        user: str,
        ssh_key_path: str,
        modules: List[str],
        **kwargs,
    ) -> Dict[str, Any]:
        """Install modules via Odoo RPC after verifying DB exists."""
        start = time.time()
        _logger.info(
            "Starting module installation for company: %s, modules: %s",
            company_name,
            modules,
        )
        ssh = None
        results = {}
        success_count = 0

        # Get admin password — from config or kwargs
        admin_password = (
            kwargs.get("admin_password") or app_config.internal_system_user_password
        )
        if not admin_password:
            raise ValueError(
                "Admin password is required for RPC-based module installation"
            )

        try:
            _logger.debug("Connecting via SSH to verify DB exists on host: %s", host)
            ssh = create_ssh_connection(host, user, ssh_key_path)
            if not database_exists(ssh, company_name):
                raise RuntimeError(f"Database '{company_name}' does not exist")
        except Exception as e:
            _logger.error("Failed to verify database existence: %s", str(e))
            return {
                "status": "error",
                "component": self.name,
                "operation": "install",
                "error": f"Database check failed: {str(e)}",
                "duration": time.time() - start,
            }
        finally:
            if ssh:
                try:
                    ssh.close()
                    _logger.debug("SSH connection closed after DB check")
                except Exception as e:
                    _logger.warning("Failed to close SSH connection: %s", str(e))

        # Now install via RPC
        odoo_url = f"http://{host}:{app_config.odoo_backend_running_port}"  # Assumes RPC accessible on localhost
        try:
            for module in modules:
                module_result = self._install_single_module_rpc(
                    odoo_url=odoo_url, db_name=company_name, module_name=module
                )
                results[module] = module_result
                if module_result["status"] == "success":
                    success_count += 1

            _logger.info(
                "Module installation completed for %s: %d/%d succeeded",
                company_name,
                success_count,
                len(modules),
            )
            return {
                "status": "success",
                "component": self.name,
                "operation": "install",
                "details": results,
                "duration": time.time() - start,
            }

        except Exception as exc:
            _logger.error(
                "Module installation failed for %s: %s",
                company_name,
                str(exc),
                exc_info=True,
            )
            return {
                "status": "error",
                "component": self.name,
                "operation": "install",
                "error": str(exc),
                "duration": time.time() - start,
            }

    def _install_single_module_rpc(
        self, odoo_url: str, db_name: str, module_name: str, timeout: int = 300
    ) -> Dict[str, Any]:
        """Install a single module using Odoo's exact jsonrpc API."""
        start = time.time()
        session = requests.Session()
        retries = Retry(
            total=3, backoff_factor=1, status_forcelist=[500, 502, 503, 504]
        )
        session.mount("http://", HTTPAdapter(max_retries=retries))

        username = app_config.internal_system_user_username
        password = app_config.internal_system_user_password

        # Build Host header like your working curl: "<db>.oneclick.local.com"
        host_header = f"{db_name}.{app_config.base_domain}"

        # Apply default headers for all requests on this session (including auth)
        session.headers.update(
            {
                "Host": host_header,
                "Content-Type": "application/json",
            }
        )

        def _log_curl(url, payload, resp=None):
            """Log a cURL equivalent including Host header and, if available, response."""
            try:
                curl_cmd = (
                    f"curl --location '{url}' \\\n"
                    f"--header 'Host: {host_header}' \\\n"
                    f"--header 'Content-Type: application/json' \\\n"
                    f"-X POST \\\n"
                    f"--data '{json.dumps(payload, ensure_ascii=False)}'\n"
                )
                _logger.error("🔍 cURL Request for debugging:\n%s", curl_cmd)
                if resp is not None:
                    # safe to log resp.text; will help debugging
                    _logger.error(
                        "🔍 Response status: %s\nResponse body: %s",
                        getattr(resp, "status_code", None),
                        getattr(resp, "text", None),
                    )
            except Exception as curl_log_err:
                _logger.warning("Failed to log curl command: %s", curl_log_err)

        try:
            # Step 1: Authenticate using /web/session/authenticate (like your working curl)
            auth_url = f"{odoo_url}/web/session/authenticate"
            auth_payload = {
                "jsonrpc": "2.0",
                "method": "call",
                "params": {"db": db_name, "login": username, "password": password},
            }
            resp = session.post(auth_url, json=auth_payload, timeout=10)
            if not resp.ok:
                _log_curl(auth_url, auth_payload, resp)
                raise Exception(f"Auth failed: HTTP {resp.status_code}")

            auth_result = resp.json()
            uid = auth_result.get("result", {}).get("uid")
            if not isinstance(uid, int) or uid <= 0:
                _log_curl(auth_url, auth_payload, resp)
                raise Exception("Authentication failed: invalid credentials or DB")

            # Step 2: Search module by name (use same pattern as your working curl)
            rpc_url = f"{odoo_url}/jsonrpc"
            search_payload = {
                "jsonrpc": "2.0",
                "method": "call",
                "params": {
                    "service": "object",
                    "method": "execute_kw",
                    "args": [
                        db_name,
                        uid,
                        password,
                        "ir.module.module",
                        "search",
                        [[["name", "in", [module_name]]]],
                    ],
                    "kwargs": {"context": {"active_test": False}},
                },
            }
            resp = session.post(rpc_url, json=search_payload, timeout=10)
            if not resp.ok:
                _log_curl(rpc_url, search_payload, resp)
                raise Exception(f"Search failed: HTTP {resp.status_code}")

            search_result = resp.json()
            if "error" in search_result:
                _log_curl(rpc_url, search_payload, resp)
                raise Exception(f"Search error: {search_result['error']}")

            module_ids = search_result.get("result", [])
            if not module_ids:
                return {
                    "status": "error",
                    "action": "failed",
                    "error": f"Module '{module_name}' not found in addons path",
                    "duration": time.time() - start,
                }

            module_id = module_ids[0]

            # Step 3: Read current state
            read_payload = {
                "jsonrpc": "2.0",
                "method": "call",
                "params": {
                    "service": "object",
                    "method": "execute_kw",
                    "args": [
                        db_name,
                        uid,
                        password,
                        "ir.module.module",
                        "read",
                        [[module_id], ["name", "state", "shortdesc"]],
                    ],
                },
            }
            resp = session.post(rpc_url, json=read_payload, timeout=10)
            if not resp.ok:
                _log_curl(rpc_url, read_payload, resp)
                raise Exception(f"Read failed: HTTP {resp.status_code}")

            read_result = resp.json()
            if "error" in read_result:
                _log_curl(rpc_url, read_payload, resp)
                raise Exception(f"Read error: {read_result['error']}")

            if "result" in read_result and read_result["result"]:
                state = read_result["result"][0].get("state")
                if state == "installed":
                    _logger.info(
                        "Module %s already installed in %s", module_name, db_name
                    )
                    return {
                        "status": "success",
                        "action": "skipped",
                        "message": "Already installed",
                        "duration": time.time() - start,
                    }

            # Step 4: Install module (call button_immediate_install with module id)
            install_payload = {
                "jsonrpc": "2.0",
                "method": "call",
                "params": {
                    "service": "object",
                    "method": "execute_kw",
                    "args": [
                        db_name,
                        uid,
                        password,
                        "ir.module.module",
                        "button_immediate_install",
                        [[module_id]],
                    ],
                },
            }
            resp = session.post(rpc_url, json=install_payload, timeout=timeout)
            if not resp.ok:
                _log_curl(rpc_url, install_payload, resp)
                raise Exception(f"Install failed: HTTP {resp.status_code}")

            install_result = resp.json()
            if "error" in install_result:
                _log_curl(rpc_url, install_payload, resp)
                raise Exception(f"Install error: {install_result['error']}")

            _logger.info("Module %s installed successfully in %s", module_name, db_name)
            return {
                "status": "success",
                "action": "installed",
                "duration": time.time() - start,
            }

        except Exception as e:
            _logger.error(
                "RPC install failed for module %s in %s: %s",
                module_name,
                db_name,
                str(e),
            )
            return {
                "status": "error",
                "action": "failed",
                "error": str(e),
                "duration": time.time() - start,
            }
        finally:
            session.close()


# ------------------------------------------------------------------
#  Orchestration
# ------------------------------------------------------------------
RESOURCES = [NginxResource(), FilestoreResource(), DatabaseResource()]


def _execute_operations(
    operation_type: str,
    funcs: Dict[str, Any],
    identifier: str,
    rollback_funcs: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """
    Execute multiple resource operations SEQUENTIALLY (thread-safe).

    If any operation fails AND rollback_funcs is provided, all previously
    succeeded operations are rolled back in reverse completion order.

    Args:
        operation_type: Label for logging (e.g. "create", "clone").
        funcs: Ordered dict of {resource_name: callable} to execute.
        identifier: Company name / log label.
        rollback_funcs: Optional dict of {resource_name: callable} invoked
            (in reverse order of success) when a failure is detected.
    """
    overall_start = time.time()
    _logger.info(
        "Starting %s operations for identifier: %s", operation_type, identifier
    )
    results: Dict[str, Any] = {}
    errors: Dict[str, Any] = {}
    succeeded_names: list[str] = []  # tracks insertion order for reverse rollback

    for name, fn in funcs.items():
        try:
            result = fn()
            if result.get("status") == "success":
                results[name] = result
                succeeded_names.append(name)
                _logger.info(
                    "%s %s completed successfully for identifier: %s",
                    name,
                    operation_type,
                    identifier,
                )
            else:
                errors[name] = result.get("error")
                _logger.error(
                    "%s %s failed for identifier: %s, error: %s",
                    name,
                    operation_type,
                    identifier,
                    result.get("error"),
                )
                # Stop on first failure and rollback what already succeeded
                break
        except Exception as exc:
            errors[name] = str(exc)
            _logger.error(
                "%s %s raised an exception for identifier: %s, error: %s",
                name,
                operation_type,
                identifier,
                str(exc),
                exc_info=True,
            )
            break

    # --- Rollback ---
    if errors and rollback_funcs and succeeded_names:
        _logger.warning(
            "Failures detected during %s for %s — rolling back %s succeeded resource(s): %s",
            operation_type,
            identifier,
            len(succeeded_names),
            succeeded_names,
        )
        rollback_errors: Dict[str, str] = {}

        # Reverse order so dependencies are torn down safely
        # (e.g. nginx removed before filestore, filestore before database)
        for rb_name in reversed(succeeded_names):
            rb_fn = rollback_funcs.get(rb_name)
            if rb_fn is None:
                _logger.warning(
                    "No rollback function registered for '%s', skipping.", rb_name
                )
                continue
            try:
                rb_result = rb_fn()
                if rb_result.get("status") == "success":
                    _logger.info(
                        "Rollback of '%s' succeeded for %s", rb_name, identifier
                    )
                else:
                    rb_err = rb_result.get("error", "unknown error")
                    _logger.error(
                        "Rollback of '%s' FAILED for %s: %s",
                        rb_name,
                        identifier,
                        rb_err,
                    )
                    rollback_errors[rb_name] = rb_err
            except Exception as rb_exc:
                _logger.error(
                    "Rollback of '%s' raised an exception for %s: %s",
                    rb_name,
                    identifier,
                    str(rb_exc),
                    exc_info=True,
                )
                rollback_errors[rb_name] = str(rb_exc)

        if rollback_errors:
            _logger.critical(
                "PARTIAL ROLLBACK for %s — these resources may be orphaned: %s",
                identifier,
                rollback_errors,
            )
            errors["_rollback_failures"] = rollback_errors

    _logger.info(
        "Completed %s operations for identifier: %s, success: %s",
        operation_type,
        identifier,
        len(errors) == 0,
    )
    return {
        "operation": operation_type,
        "identifier": identifier,
        "success": len(errors) == 0,
        "results": results,
        "errors": errors,
        "total_duration": time.time() - overall_start,
    }


def onboard_new_user(
    company: str,
    master: str,
    host: str,
    user: str,
    ssh_key_path: str,
    password: str,
    login: str,
) -> Dict[str, Any]:
    """
    Provision all resources for a new company by cloning from a master.

    If any resource fails, all previously-created resources are automatically
    rolled back (deleted) in reverse creation order.

    Args:
        company (str): Target company name.
        master (str): Master template company name.
        host (str): Target host IP/DNS.
        user (str): SSH username.
        ssh_key_path (str): Path to SSH private key.
        password (str): Admin password.
        login (str): Admin login.

    Returns:
        Dict[str, Any]: Aggregated result of resource operations.
    """
    _logger.info(
        "Onboarding new user for company: %s, master: %s, host: %s",
        company,
        master,
        host,
    )

    funcs = {
        r.name: (
            lambda r=r: r.create(
                company,
                master,
                host,
                user,
                ssh_key_path,
                password=password,
                login=login,
            )
        )
        for r in RESOURCES
    }
    rollback_funcs = {
        r.name: (lambda r=r: r.delete(company, host, user, ssh_key_path))
        for r in RESOURCES
    }

    result = _execute_operations(
        "create", funcs, company, rollback_funcs=rollback_funcs
    )
    _logger.info(
        "Onboarding completed for company: %s, success: %s", company, result["success"]
    )
    return result


def cleanup_user(
    company: str, host: str, user: str, ssh_key_path: str
) -> Dict[str, Any]:
    """
    Clean up all resources associated with a company.

    Args:
        company (str): Target company name.
        host (str): Target host IP/DNS.
        user (str): SSH username.
        ssh_key_path (str): Path to SSH private key.

    Returns:
        Dict[str, Any]: Aggregated result of resource deletions.
    """
    _logger.info("Cleaning up resources for company: %s", company)
    # Deletions are best-effort — no rollback needed
    funcs = {
        r.name: (lambda r=r: r.delete(company, host, user, ssh_key_path))
        for r in RESOURCES
    }
    result = _execute_operations("delete", funcs, company)
    _logger.info(
        "Cleanup completed for company: %s, success: %s", company, result["success"]
    )
    return result


def clone_user_setup(
    source: str,
    target: str,
    host: str,
    user: str,
    ssh_key_path: str,
    password: str,
    login: str,
) -> Dict[str, Any]:
    """
    Clone all resources from one company setup to another.

    If any resource fails, all previously-cloned resources are automatically
    rolled back (deleted) in reverse clone order.

    Args:
        source (str): Source company name.
        target (str): Target company name.
        host (str): Target host IP/DNS.
        user (str): SSH username.
        ssh_key_path (str): Path to SSH private key.
        password (str): Admin password.
        login (str): Admin login.

    Returns:
        Dict[str, Any]: Aggregated result of resource cloning.
    """
    _logger.info("Cloning user setup from source: %s to target: %s", source, target)

    funcs = {
        r.name: (
            lambda r=r: r.clone(
                source, target, host, user, ssh_key_path, password=password, login=login
            )
        )
        for r in RESOURCES
    }
    rollback_funcs = {
        r.name: (lambda r=r: r.delete(target, host, user, ssh_key_path))
        for r in RESOURCES
    }

    result = _execute_operations(
        "clone", funcs, f"{source}->{target}", rollback_funcs=rollback_funcs
    )
    _logger.info(
        "Cloning completed from source: %s to target: %s, success: %s",
        source,
        target,
        result["success"],
    )
    return result


def install_modules(
    company: str, host: str, user: str, ssh_key_path: str, modules: list[str]
) -> Dict[str, Any]:
    """
    Install modules in an existing Odoo database.
    Best-effort: continues even if some modules fail.
    """
    _logger.info("Installing modules %s for company: %s", modules, company)
    funcs = {
        "module": lambda: ModuleResource().install_modules(
            company, host, user, ssh_key_path, modules
        )
    }
    result = _execute_operations("install", funcs, company)
    _logger.info(
        "Module installation completed for %s, success: %s", company, result["success"]
    )
    return result


def set_custom_domain(
    company: str, host: str, user: str, ssh_key_path: str, custom_domain: str, **kwargs
) -> Dict[str, Any]:
    """
    Set a custom domain for the given company by updating Nginx config.
    """
    _logger.info("setting custom domain %s for company: %s", custom_domain, company)
    funcs = {
        "set_custom_domain": lambda: NginxResource().update_dns(
            company_name=company,
            host=host,
            user=user,
            ssh_key_path=ssh_key_path,
            custom_domain=custom_domain,
        )
    }
    result = _execute_operations("set_dns", funcs, company)
    _logger.info("Custom domain set for %s, success: %s", company, result["success"])
    return result
