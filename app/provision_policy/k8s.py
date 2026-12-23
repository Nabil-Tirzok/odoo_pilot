"""
Orchestrator for creating, deleting, and cloning Odoo instances.

This module manages three core resources required for an Odoo deployment:
    1. Filestore (persistent volume in Kubernetes)
    2. Database (Postgres database in Kubernetes)
    3. Nginx vhost (remote SSH-managed configuration)

Each resource is encapsulated in its own class (`FilestoreResource`,
`DatabaseResource`, `NginxResource`) that implements `create`, `delete`,
and `clone` methods. These operations are idempotent and concurrency-safe.

The orchestration layer (`onboard_new_user`, `cleanup_user`,
`clone_user_setup`) runs these resource operations in parallel using
`ThreadPoolExecutor`, ensuring faster and reliable provisioning.

Key characteristics:
    - **Thread-safe Kubernetes client** (lazy, per-thread instantiation).
    - **Idempotent operations** (safe to retry).
    - **Concurrent execution** for efficiency.
    - **Centralized error aggregation** via `_execute_operations`.

Typical entrypoints:
    - `onboard_new_user(company, master)`
    - `cleanup_user(company)`
    - `clone_user_setup(source, target)`
"""

import logging
import os
import time
import threading
from typing import Dict, Any, Callable, Optional
from concurrent.futures import ThreadPoolExecutor, as_completed
import paramiko
from kubernetes import client, config, stream
from app.config import config as app_config

logger = logging.getLogger(__name__)

# ------------------------------------------------------------------
#  K8s client – thread-local, lazy, once-per-thread
# ------------------------------------------------------------------
# pylint: disable=global-statement
_KUBE_CONFIG_LOADED = False
_kube_config_lock = threading.Lock()
_thread_local = threading.local()


def get_k8s_api() -> client.CoreV1Api:
    """
    Return a thread-local Kubernetes CoreV1Api client.

    Ensures:
        - Kubeconfig is loaded once globally (thread-safe).
        - Each thread has its own CoreV1Api instance.

    Returns:
        CoreV1Api: Configured Kubernetes API client.
    """
    global _KUBE_CONFIG_LOADED
    logger.debug("Attempting to acquire kube config lock")
    with _kube_config_lock:
        if not _KUBE_CONFIG_LOADED:
            logger.info("Loading kubeconfig for the first time")
            kubeconfig_path = os.path.join(
                os.path.dirname(__file__), "..", "kubeconfig.yaml"
            )
            config.load_kube_config(config_file=kubeconfig_path)
            _KUBE_CONFIG_LOADED = True
            logger.info("Kubeconfig loaded successfully")
    if not hasattr(_thread_local, "v1_api"):
        logger.debug("Creating new CoreV1Api instance for thread")
        _thread_local.v1_api = client.CoreV1Api()
    return _thread_local.v1_api


def _warm_odoo(self, company_name: str) -> None:
    """Send a dummy GET to /web/login to force Odoo bootstrap."""
    try:
        v1 = get_k8s_api()
        pods = v1.list_namespaced_pod(
            namespace=app_config.k8s_namespace,
            label_selector=app_config.k8s_odoo_label,
            limit=1,
        )
        if not pods.items:
            logger.warning("No Odoo pod for warm-up")
            return

        odoo_pod = pods.items[0].metadata.name
        cmd = [
            "sh",
            "-c",
            (
                f"curl -s -o /dev/null -w '%{{http_code}}' "
                f"--max-time 30 "
                f"'http://localhost:${app_config.odoo_backend_running_port}/web/login'"
                f"-H 'Host: {company_name}.{app_config.base_domain}'"
            ),
        ]
        resp = stream.stream(
            v1.connect_get_namespaced_pod_exec,
            odoo_pod,
            app_config.k8s_namespace,
            command=cmd,
            stderr=True,
            stdout=True,
            stdin=False,
            tty=False,
            _request_timeout=35,
        )
        code = resp.strip()
        if code == "200":
            logger.info("Odoo warm-up succeeded")
        else:
            logger.warning("Odoo warm-up returned %s", code)
    except Exception as e:
        logger.warning("Odoo warm-up failed %s", e, exc_info=True)


# ------------------------------------------------------------------
#  Resource base
# ------------------------------------------------------------------
class Resource:
    """
    Abstract base class for system resources (filestore, database, nginx).

    Subclasses must implement:
        - create(company_name, master)
        - delete(company_name)
        - clone(source, target)

    Each method should return a result dictionary containing:
        - status ("success" or "error")
        - component (resource name)
        - operation (create/delete/clone)
        - error (if applicable)
        - duration (execution time in seconds)
    """

    name: str = ""

    def create(self, company_name: str, master: str, **kwargs) -> Dict[str, Any]: ...

    def delete(self, company_name: str) -> Dict[str, Any]: ...

    def clone(self, source: str, target: str, **kwargs) -> Dict[str, Any]: ...


# ------------------------------------------------------------------
#  1. Filestore (PVC/HostPath inside Odoo pod)
# ------------------------------------------------------------------
class FilestoreResource(Resource):
    """
    Kubernetes-managed Odoo filestore resource.

    Responsibilities:
        - Create: clone filestore from master instance via hardlinks or copy.
        - Delete: remove filestore directory from Odoo pod.
        - Clone: alias for create with source/target swapped.
    """

    name = "filestore"

    def _execute_pod_command(
        self, pod_name: str, command: list, timeout: int = 120
    ) -> tuple[int, str, str]:
        """Execute command in pod and return exit code, stdout, stderr"""
        try:
            v1 = get_k8s_api()
            logger.debug("Executing command in pod %s: %s", pod_name, " ".join(command))

            # For shell commands, we need to wrap them to capture exit codes properly
            if command[0] == "sh" and "-c" in command:
                # Already a shell command, but let's make sure we capture the exit code
                shell_cmd = command[2]  # The actual command after 'sh -c'
                wrapped_cmd = ["sh", "-c", f'({shell_cmd}); echo "EXIT_CODE:$?" >&2']
            else:
                # Wrap non-shell commands
                cmd_str = " ".join(f"'{arg}'" if " " in arg else arg for arg in command)
                wrapped_cmd = ["sh", "-c", f'({cmd_str}); echo "EXIT_CODE:$?" >&2']

            resp = stream.stream(
                v1.connect_get_namespaced_pod_exec,
                pod_name,
                app_config.k8s_namespace,
                command=wrapped_cmd,
                stderr=True,
                stdout=True,
                stdin=False,
                tty=False,
                _request_timeout=timeout,
            )

            # Parse the response - it contains both stdout and stderr mixed
            output = str(resp) if resp else ""

            # Extract exit code from stderr marker
            exit_code = 0
            stderr = ""
            stdout = output

            # Look for our exit code marker
            if "EXIT_CODE:" in output:
                lines = output.split("\n")
                for i, line in enumerate(lines):
                    if "EXIT_CODE:" in line:
                        try:
                            exit_code = int(line.split("EXIT_CODE:")[1].strip())
                            # Everything before this line is stdout, everything after might be more stderr
                            stdout = "\n".join(lines[:i])
                            stderr = (
                                "\n".join(lines[i + 1 :]) if i + 1 < len(lines) else ""
                            )
                            break
                        except (ValueError, IndexError):
                            logger.warning("Could not parse exit code from: %s", line)
                            exit_code = -1

            # Clean up output
            stdout = stdout.strip()
            stderr = stderr.strip()

            logger.debug(
                "Command result - exit_code: %s, stdout length: %d, stderr length: %d",
                exit_code,
                len(stdout),
                len(stderr),
            )

            if exit_code != 0:
                logger.warning(
                    "Command failed with exit code %d: %s", exit_code, stderr or stdout
                )

            return exit_code, stdout, stderr

        except Exception as e:
            error_msg = str(e)
            logger.error("Failed to execute command %s: %s", command, error_msg)
            return -1, "", error_msg

    def _execute_pod_command_simple(
        self, pod_name: str, command: list, timeout: int = 120
    ) -> tuple[bool, str]:
        """
        Simpler version that just returns success/failure and output
        Use this if the exit code method above doesn't work reliably
        """
        try:
            v1 = get_k8s_api()
            logger.debug("Executing command in pod %s: %s", pod_name, " ".join(command))

            resp = stream.stream(
                v1.connect_get_namespaced_pod_exec,
                pod_name,
                app_config.k8s_namespace,
                command=command,
                stderr=True,
                stdout=True,
                stdin=False,
                tty=False,
                _request_timeout=timeout,
            )

            output = str(resp) if resp else ""

            # For file operations, check common error patterns
            error_patterns = [
                "No such file or directory",
                "Permission denied",
                "cannot create directory",
                "cannot stat",
                "cp:",
                "rsync:",
                "rm:",
                "ls:",
                "du:",
                "ERROR:",
                "FATAL:",
            ]

            has_error = any(
                pattern.lower() in output.lower() for pattern in error_patterns
            )

            if has_error:
                logger.warning("Command appears to have failed: %s", output)
                return False, output

            logger.debug(
                "Command completed successfully, output length: %d", len(output)
            )
            return True, output

        except Exception as e:
            error_msg = str(e)
            logger.error("Failed to execute command %s: %s", command, error_msg)
            return False, error_msg

    def _execute_shell_test(
        self, pod_name: str, test_args: list, timeout: int = 30
    ) -> tuple[int, str, str]:
        """
        Execute a test command using shell and return clear exit code.
        Returns (exit_code, stdout, stderr) where exit_code 0 means test passed.
        """
        try:
            v1 = get_k8s_api()
            # Convert test arguments to a shell command that gives us clear output
            shell_cmd = [
                "sh",
                "-c",
                f"if {' '.join(['test'] + test_args)}; then echo 'TEST_RESULT:0'; else echo 'TEST_RESULT:1'; fi",
            ]

            resp = stream.stream(
                v1.connect_get_namespaced_pod_exec,
                pod_name,
                app_config.k8s_namespace,
                command=shell_cmd,
                stderr=True,
                stdout=True,
                stdin=False,
                tty=False,
                _request_timeout=timeout,
            )

            output = str(resp) if resp else ""

            # Parse the test result
            exit_code = 1  # Default to "test failed"
            if "TEST_RESULT:0" in output:
                exit_code = 0
            elif "TEST_RESULT:1" in output:
                exit_code = 1

            return exit_code, output.strip(), ""

        except Exception as e:
            error_msg = str(e)
            logger.error("Failed to execute test command: %s", error_msg)
            return -1, "", error_msg

    def _verify_copy_success(
        self, pod_name: str, source_path: str, target_path: str
    ) -> bool:
        """Verify that the copy operation was successful by checking file counts"""
        try:
            # Check if target directory exists and has content
            check_cmd = [
                "sh",
                "-c",
                f"[ -d '{target_path}' ] && "
                f"SOURCE_COUNT=$(find '{source_path}' -type f | wc -l) && "
                f"TARGET_COUNT=$(find '{target_path}' -type f | wc -l) && "
                f"[ $SOURCE_COUNT -eq $TARGET_COUNT ] && "
                f"[ $TARGET_COUNT -gt 0 ]",
            ]

            exit_code, stdout, stderr = self._execute_pod_command(
                pod_name, check_cmd, timeout=60
            )

            if exit_code == 0:
                logger.info(
                    "Copy verification successful: %s -> %s", source_path, target_path
                )
                return True
            else:
                logger.error(
                    "Copy verification failed: %s -> %s, stderr: %s",
                    source_path,
                    target_path,
                    stderr,
                )
                return False

        except Exception as e:
            logger.error("Error during copy verification: %s", str(e))
            return False

    def create(self, company_name: str, master: str, **kwargs) -> Dict[str, Any]:
        start = time.time()
        logger.info(
            "Starting filestore creation for company: %s, master: %s",
            company_name,
            master,
        )

        # Initialize variables outside try block to avoid unbound variable warnings
        fs_path = str(app_config.filestore_path)
        odoo_pod = None

        try:
            v1 = get_k8s_api()
            pods = v1.list_namespaced_pod(
                namespace=app_config.k8s_namespace,
                label_selector=app_config.k8s_odoo_label,
                limit=1,
            )
            if not pods.items:
                raise RuntimeError("No Odoo pod found")

            odoo_pod = pods.items[0].metadata.name
            source_path = os.path.join(fs_path, master)
            target_path = os.path.join(fs_path, company_name)

            logger.debug("Using Odoo pod: %s, filestore path: %s", odoo_pod, fs_path)

            # Enhanced idempotence checks with proper exit code handling
            logger.debug("Performing idempotence checks...")

            # Check if source exists - use proper exit code checking
            exit_code, stdout, stderr = self._execute_shell_test(
                odoo_pod, ["-d", source_path], timeout=30
            )
            if exit_code != 0:
                raise RuntimeError(
                    "Master filestore '%s' not found at path: %s", master, source_path
                )
            logger.debug("Source filestore '%s' exists at: %s", master, source_path)

            # Check if target already exists - use proper exit code checking
            exit_code, stdout, stderr = self._execute_shell_test(
                odoo_pod, ["-e", target_path], timeout=30
            )
            if exit_code == 0:  # exit code 0 means the path EXISTS
                raise RuntimeError(
                    "Target filestore '%s' already exists at path: %s",
                    company_name,
                    target_path,
                )
            logger.debug(
                "Target filestore '%s' does not exist at: %s", company_name, target_path
            )

            # Get source directory info for logging
            info_cmd = ["du", "-sh", source_path]
            success, output = self._execute_pod_command_simple(
                odoo_pod, info_cmd, timeout=30
            )
            if success:
                logger.info("Source filestore size: %s", output.strip())

            # Try different copy methods with better error detection
            copy_success = False
            method_used = ""

            # Method 1: Try hard links (cp -al) - fastest for same filesystem
            logger.debug("Attempting hardlink copy...")
            hardlink_cmd = ["cp", "-al", source_path, target_path]
            success, output = self._execute_pod_command_simple(
                odoo_pod, hardlink_cmd, timeout=120
            )

            if success:
                # Verify the copy was successful
                if self._verify_copy_success(odoo_pod, source_path, target_path):
                    copy_success = True
                    method_used = "hardlink"
                    logger.info("Hardlink copy successful for %s", company_name)
                else:
                    logger.warning(
                        "Hardlink copy completed but verification failed, cleaning up..."
                    )
                    # Clean up failed attempt
                    self._execute_pod_command_simple(
                        odoo_pod, ["rm", "-rf", target_path], timeout=60
                    )
            else:
                logger.debug("Hardlink copy failed: %s", output)

            # Method 2: Fallback to regular recursive copy (cp -r)
            if not copy_success:
                logger.debug("Attempting regular recursive copy...")
                copy_cmd = ["cp", "-r", source_path, target_path]
                success, output = self._execute_pod_command_simple(
                    odoo_pod, copy_cmd, timeout=300
                )

                if success:
                    if self._verify_copy_success(odoo_pod, source_path, target_path):
                        copy_success = True
                        method_used = "recursive_copy"
                        logger.info("Recursive copy successful for %s", company_name)
                    else:
                        # Clean up failed attempt
                        self._execute_pod_command_simple(
                            odoo_pod, ["rm", "-rf", target_path], timeout=60
                        )
                        raise RuntimeError(
                            "Copy verification failed after recursive copy"
                        )
                else:
                    logger.debug("Recursive copy failed: %s", output)

            # Method 3: Last resort - rsync if available
            if not copy_success:
                logger.debug("Attempting rsync copy...")
                # Create target directory first for rsync
                mkdir_success, mkdir_output = self._execute_pod_command_simple(
                    odoo_pod, ["mkdir", "-p", target_path], timeout=30
                )
                if mkdir_success:
                    rsync_cmd = ["rsync", "-a", f"{source_path}/", f"{target_path}/"]
                    success, output = self._execute_pod_command_simple(
                        odoo_pod, rsync_cmd, timeout=300
                    )

                    if success:
                        if self._verify_copy_success(
                            odoo_pod, source_path, target_path
                        ):
                            copy_success = True
                            method_used = "rsync"
                            logger.info("Rsync copy successful for %s", company_name)
                        else:
                            self._execute_pod_command_simple(
                                odoo_pod, ["rm", "-rf", target_path], timeout=60
                            )
                            raise RuntimeError("Copy verification failed after rsync")
                    else:
                        logger.debug("Rsync also failed: %s", output)
                else:
                    logger.debug(
                        "Failed to create target directory for rsync: %s", mkdir_output
                    )

            if not copy_success:
                raise RuntimeError(f"All copy methods failed for {company_name}")

            # Final verification with detailed info
            info_cmd = [
                "sh",
                "-c",
                f"ls -la '{target_path}' | head -5 && echo '---' && du -sh '{target_path}'",
            ]
            success, output = self._execute_pod_command_simple(
                odoo_pod, info_cmd, timeout=30
            )
            if success:
                logger.info("Target directory created successfully: %s", output)

            logger.info(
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
            logger.error(
                "Filestore creation failed for company: %s, error: %s",
                company_name,
                str(exc),
                exc_info=True,
            )

            # Cleanup on failure
            try:
                if odoo_pod:  # Only cleanup if we have a pod reference
                    target_path = os.path.join(fs_path, company_name)
                    self._execute_pod_command_simple(
                        odoo_pod, ["rm", "-rf", target_path], timeout=60
                    )
                    logger.info(
                        "Cleaned up failed filestore creation for %s", company_name
                    )
            except:
                logger.warning("Failed to cleanup after error for %s", company_name)

            return {
                "status": "error",
                "component": self.name,
                "operation": "create",
                "error": str(exc),
                "duration": time.time() - start,
            }

    def delete(self, company_name: str) -> Dict[str, Any]:
        start = time.time()
        logger.info("Starting filestore deletion for company: %s", company_name)

        # Initialize variables outside try block
        fs_path = str(app_config.filestore_path)
        odoo_pod = None

        try:
            v1 = get_k8s_api()
            pods = v1.list_namespaced_pod(
                namespace=app_config.k8s_namespace,
                label_selector=app_config.k8s_odoo_label,
                limit=1,
            )
            if not pods.items:
                raise RuntimeError("No Odoo pod found")

            odoo_pod = pods.items[0].metadata.name
            target_path = os.path.join(fs_path, company_name)

            logger.debug("Using Odoo pod: %s, filestore path: %s", odoo_pod, fs_path)

            # Check if directory exists before attempting deletion - use proper exit code checking
            exit_code, stdout, stderr = self._execute_shell_test(
                odoo_pod, ["-d", target_path], timeout=30
            )

            if exit_code != 0:
                logger.info(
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
            size_cmd = ["du", "-sh", target_path]
            success, output = self._execute_pod_command_simple(
                odoo_pod, size_cmd, timeout=30
            )
            if success:
                logger.info(
                    "Deleting filestore directory '%s' (size: %s)",
                    company_name,
                    output.strip(),
                )

            # Perform deletion
            rm_cmd = ["rm", "-rf", target_path]
            success, output = self._execute_pod_command_simple(
                odoo_pod, rm_cmd, timeout=120
            )

            if not success:
                raise RuntimeError(f"Delete command failed: {output}")

            # Verify deletion was successful - use proper exit code checking
            exit_code, stdout, stderr = self._execute_shell_test(
                odoo_pod, ["-e", target_path], timeout=30
            )

            if exit_code == 0:  # If exit code is 0, the path still exists
                raise RuntimeError(
                    "Deletion verification failed - directory still exists"
                )

            logger.info(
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
            logger.error(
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

    def clone(self, source: str, target: str, **kwargs) -> Dict[str, Any]:
        start = time.time()
        logger.info(
            "Starting filestore clone from source: %s to target: %s", source, target
        )

        # Initialize variables outside try block
        fs_path = str(app_config.filestore_path)
        odoo_pod = None

        try:
            v1 = get_k8s_api()
            pods = v1.list_namespaced_pod(
                namespace=app_config.k8s_namespace,
                label_selector=app_config.k8s_odoo_label,
                limit=1,
            )
            if not pods.items:
                raise RuntimeError("No Odoo pod found")

            odoo_pod = pods.items[0].metadata.name
            src_dir = os.path.join(fs_path, source)
            tgt_dir = os.path.join(fs_path, target)

            logger.debug("Using Odoo pod: %s, filestore path: %s", odoo_pod, fs_path)

            # Ensure source exists and target does not - use proper exit code checking
            exit_code, stdout, stderr = self._execute_shell_test(
                odoo_pod, ["-d", src_dir], timeout=30
            )
            if exit_code != 0:
                raise RuntimeError(f"Source filestore {source} not found")

            exit_code, stdout, stderr = self._execute_shell_test(
                odoo_pod, ["-e", tgt_dir], timeout=30
            )
            if exit_code == 0:  # If exit code is 0, the path exists
                raise RuntimeError(f"Target filestore '{target}' already exists")

            # Perform recursive copy
            copy_cmd = ["cp", "-r", src_dir, tgt_dir]
            success, output = self._execute_pod_command_simple(
                odoo_pod, copy_cmd, timeout=300
            )

            if not success:
                raise RuntimeError(f"Clone copy failed: {output}")

            # Verify clone was successful
            if not self._verify_copy_success(odoo_pod, src_dir, tgt_dir):
                # Clean up failed clone
                self._execute_pod_command_simple(
                    odoo_pod, ["rm", "-rf", tgt_dir], timeout=60
                )
                raise RuntimeError("Clone verification failed")

            logger.info(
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
            logger.error(
                "Filestore clone failed from source: %s to target: %s, error: %s",
                source,
                target,
                str(exc),
                exc_info=True,
            )

            # Cleanup on failure
            try:
                if odoo_pod:  # Only cleanup if we have a pod reference
                    tgt_dir = os.path.join(fs_path, target)
                    self._execute_pod_command_simple(
                        odoo_pod, ["rm", "-rf", tgt_dir], timeout=60
                    )
                    logger.info("Cleaned up failed clone for target: %s", target)
            except:
                logger.warning(
                    "Failed to cleanup after clone error for target: %s", target
                )

            return {
                "status": "error",
                "component": self.name,
                "operation": "clone",
                "error": str(exc),
                "duration": time.time() - start,
            }


# ------------------------------------------------------------------
#  2. Database (FIXED VERSION)
# ------------------------------------------------------------------
class DatabaseResource(Resource):
    name = "database"

    def create(self, company_name: str, master: str, **kwargs) -> Dict[str, Any]:
        start = time.time()
        password = kwargs.get("password")
        login = kwargs.get("login")
        logger.info(
            "Starting database creation for company: %s, master: %s",
            company_name,
            master,
        )

        # Track if we need to cleanup
        db_created = False
        password_updated = False
        warmup_completed = False

        try:
            v1 = get_k8s_api()
            pg_pod = self._get_postgres_pod(v1)

            # 1. Verify master exists FIRST
            self._verify_master_exists(v1, pg_pod, master)

            # 2. Verify target doesn't exist
            if self._database_exists(v1, pg_pod, company_name):
                raise RuntimeError(f"Database '{company_name}' already exists")

            # 3. Create database (CRITICAL STEP - must succeed)
            self._create_database(v1, pg_pod, company_name, master)
            db_created = True  # Mark as created for potential rollback

            # 4. Update password (CRITICAL STEP - must succeed)
            if password and login:
                self._update_user_password(v1, pg_pod, company_name, login, password)
                password_updated = True

            # 5. Warm up (NON-CRITICAL - can fail without rollback)
            try:
                _warm_odoo(self, company_name)
                warmup_completed = True
                logger.info("Prewarm up completed for: %s", company_name)
            except Exception as e:
                logger.warning("Odoo warm-up failed for %s: %s", company_name, str(e))
                # NON-CRITICAL: Continue since DB is usable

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
            logger.error(
                "Database creation failed for company: %s, error: %s",
                company_name,
                str(exc),
                exc_info=True,
            )
            # TRANSACTIONAL ROLLBACK: Only cleanup if needed
            if db_created:
                try:
                    self._drop_database(company_name)
                    logger.info(
                        "Rolled back database %s after creation failure", company_name
                    )
                except Exception as cleanup_exc:
                    logger.critical(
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
            raise RuntimeError(
                f"Database creation failed for {company_name}: {str(exc)}"
            ) from exc

        finally:
            # Final state logging for observability
            status = "completed" if db_created and password_updated else "rolled_back"
            logger.info(
                "Database operation for %s ended in state: %s", company_name, status
            )

    def _get_postgres_pod(self, v1) -> str:
        """Helper to get Postgres pod name with proper error handling"""
        pods = v1.list_namespaced_pod(
            namespace=app_config.k8s_namespace,
            label_selector=app_config.k8s_postgres_label,
            limit=1,
        )
        if not pods.items:
            raise RuntimeError("No Postgres pod found")
        return pods.items[0].metadata.name

    def _verify_master_exists(self, v1, pg_pod, master: str):
        """Verify master database exists before proceeding"""
        cmd = [
            "psql",
            "-U",
            app_config.odoo_pg_user,
            "-d",
            "postgres",
            "-tAc",
            f"SELECT 1 FROM pg_database WHERE datname='{master}';",
        ]
        resp = self._exec_sql(v1, pg_pod, cmd, timeout=30)
        if resp.strip() != "1":
            raise RuntimeError(f"Master database '{master}' does not exist")

    def _database_exists(self, v1, pg_pod, dbname: str) -> bool:
        """Check if database exists (idempotency check)"""
        cmd = [
            "psql",
            "-U",
            app_config.odoo_pg_user,
            "-d",
            "postgres",
            "-tAc",
            f"SELECT 1 FROM pg_database WHERE datname='{dbname}';",
        ]
        resp = self._exec_sql(v1, pg_pod, cmd, timeout=30)
        return resp.strip() == "1"

    def _create_database(self, v1, pg_pod, target: str, source: str):
        """Create database from template with proper error handling"""
        cmd = [
            "psql",
            "-U",
            app_config.odoo_pg_user,
            "-d",
            "postgres",
            "--set",
            "ON_ERROR_STOP=1",
            "-c",
            f'CREATE DATABASE "{target}" WITH TEMPLATE "{source}" OWNER "{app_config.odoo_pg_user}";',
        ]
        resp = self._exec_sql(v1, pg_pod, cmd, timeout=300)

        # Verify creation
        if not self._database_exists(v1, pg_pod, target):
            raise RuntimeError(f"Database '{target}' created but verification failed")

    def _update_user_password(self, v1, pg_pod, dbname: str, login: str, password: str):
        """Update user password with strict error handling"""
        cmd = [
            "psql",
            "-U",
            app_config.odoo_pg_user,
            "-d",
            dbname,
            "--set",
            "ON_ERROR_STOP=1",
            "-c",
            f"UPDATE res_users SET password='{password}' WHERE login='{login}';",
        ]
        resp = self._exec_sql(v1, pg_pod, cmd, timeout=60)

        # Check if update succeeded
        count_cmd = [
            "psql",
            "-U",
            app_config.odoo_pg_user,
            "-d",
            dbname,
            "-tAc",
            f"SELECT COUNT(*) FROM res_users WHERE login='{login}' AND password='{password}';",
        ]
        count_resp = self._exec_sql(v1, pg_pod, count_cmd, timeout=30)

        if count_resp.strip() != "1":
            raise RuntimeError(f"Password update failed for user {login} in {dbname}")

    def _drop_database(self, dbname: str):
        """Safely drop database with proper error handling"""
        v1 = get_k8s_api()
        pg_pod = self._get_postgres_pod(v1)

        cmd = [
            "psql",
            "-U",
            app_config.odoo_pg_user,
            "-d",
            "postgres",
            "--set",
            "ON_ERROR_STOP=1",
            "-c",
            f'DROP DATABASE IF EXISTS "{dbname}" WITH (FORCE);',
        ]
        self._exec_sql(v1, pg_pod, cmd, timeout=60)

    def _exec_sql(self, v1, pg_pod: str, command: list, timeout: int = 60):
        """Execute SQL command with proper error handling and response parsing"""
        logger.debug("Executing SQL: %s", " ".join(command))
        resp = stream.stream(
            v1.connect_get_namespaced_pod_exec,
            pg_pod,
            app_config.k8s_namespace,
            command=command,
            stderr=True,
            stdout=True,
            stdin=False,
            tty=False,
            _request_timeout=timeout,
        )

        # Check for PostgreSQL errors
        if "ERROR:" in resp or "FATAL:" in resp or "PANIC:" in resp:
            error_msg = (
                resp.split("ERROR:")[1].split("\n")[0] if "ERROR:" in resp else resp
            )
            raise RuntimeError(f"SQL execution failed: {error_msg}")

        return resp

    def delete(self, company_name: str) -> Dict[str, Any]:
        start = time.time()
        logger.info("Starting database deletion for company: %s", company_name)
        try:
            v1 = get_k8s_api()
            pg_pod = self._get_postgres_pod(v1)

            # Verify database exists first
            if not self._database_exists(v1, pg_pod, company_name):
                logger.info(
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
            self._drop_database(company_name)

            return {
                "status": "success",
                "component": self.name,
                "operation": "delete",
                "duration": time.time() - start,
            }

        except Exception as exc:
            logger.error(
                "Database deletion failed for company: %s, error: %s", company_name, exc
            )
            raise  # Re-raise for proper error propagation

    def clone(self, source: str, target: str, **kwargs) -> Dict[str, Any]:
        start = time.time()
        password = kwargs.get("password")
        login = kwargs.get("login")
        logger.info(
            "Starting database clone from source: %s to target: %s", source, target
        )

        db_created = False
        password_updated = False
        try:
            v1 = get_k8s_api()
            pg_pod = self._get_postgres_pod(v1)

            # 1. Verify source exists
            if not self._database_exists(v1, pg_pod, source):
                raise RuntimeError(f"Source database '{source}' does not exist")

            # 2. Verify target doesn't exist
            if self._database_exists(v1, pg_pod, target):
                raise RuntimeError(f"Target database '{target}' already exists")

            # 3. Create empty database first
            self._create_empty_database(v1, pg_pod, target)
            db_created = True

            # 4. Restore data
            self._restore_database(v1, pg_pod, source, target)

            # 4. Update password (CRITICAL STEP - must succeed)
            if password and login:
                self._update_user_password(v1, pg_pod, target, login, password)
                password_updated = True

            return {
                "status": "success",
                "component": self.name,
                "operation": "clone",
                "duration": time.time() - start,
                "details": {"db_created": True, "password_updated": password_updated},
            }

        except Exception as exc:
            logger.error(
                "Database clone failed from source: %s to target: %s, error: %s",
                source,
                target,
                str(exc),
                exc_info=True,
            )

            # TRANSACTIONAL ROLLBACK
            if db_created:
                try:
                    self._drop_database(target)
                    logger.info("Rolled back database %s after clone failure", target)
                except Exception as cleanup_exc:
                    logger.critical(
                        "FAILED TO ROLLBACK cloned database %s: %s",
                        target,
                        str(cleanup_exc),
                    )

            raise RuntimeError(
                f"Database clone failed from {source} to {target}: {str(exc)}"
            ) from exc

    def _create_empty_database(self, v1, pg_pod: str, dbname: str):
        """Create empty database"""
        cmd = [
            "psql",
            "-U",
            app_config.odoo_pg_user,
            "-d",
            "postgres",
            "-c",
            f'CREATE DATABASE "{dbname}" OWNER "{app_config.odoo_pg_user}";',
        ]
        self._exec_sql(v1, pg_pod, cmd, timeout=60)

    def _restore_database(self, v1, pg_pod: str, source: str, target: str):
        """Restore database with proper error handling"""
        # Using pg_dump directly in the pod for efficiency
        cmd = [
            "sh",
            "-c",
            f"pg_dump -U {app_config.odoo_pg_user} --no-owner --no-privileges --clean {source} | "
            f"psql -U {app_config.odoo_pg_user} --set ON_ERROR_STOP=1 {target}",
        ]
        self._exec_sql(v1, pg_pod, cmd, timeout=900)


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
        self, company_name: str, master: Optional[str] = None, **kwargs
    ) -> Dict[str, Any]:
        start = time.time()
        logger.info("Starting nginx vhost creation for company: %s", company_name)
        ssh = None
        try:
            ssh_host = str(app_config.nginx_host)
            ssh_user = str(app_config.odoo_pilot_user)
            ssh_key = os.path.expanduser(str(app_config.ssh_key_path))
            nginx_conf_dir: str = str(app_config.nginx_conf_folder)
            template_name: str = str(app_config.nginx_template_file_name)
            logger.debug("Connecting to nginx host: %s, user: %s", ssh_host, ssh_user)

            key = paramiko.RSAKey.from_private_key_file(ssh_key)
            ssh = paramiko.SSHClient()
            ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
            ssh.connect(
                ssh_host,
                username=ssh_user,
                pkey=key,
                timeout=15,
                banner_timeout=15,
                auth_timeout=15,
                look_for_keys=False,
                allow_agent=False,
            )

            template_path = os.path.join(nginx_conf_dir, template_name)
            conf_path = os.path.join(nginx_conf_dir, f"{company_name}.conf")

            # Fixed command with proper environment variable setting and error checking
            cmd = (
                f"export COMPANY_NAME='{company_name}' && "
                f"envsubst '$COMPANY_NAME' < {template_path} > {conf_path} && "
                f"nginx -t && "  # Test configuration before reloading
                f"sudo systemctl reload nginx"
            )

            logger.debug("Executing nginx create command: %s", cmd)
            stdin, stdout, stderr = ssh.exec_command(cmd, timeout=30)
            rc = stdout.channel.recv_exit_status()

            # Read both stdout and stderr for better error reporting
            stdout_output = stdout.read().decode()
            stderr_output = stderr.read().decode()

            if rc != 0:
                error_msg = f"Command failed with exit code {rc}. Stderr: {stderr_output}. Stdout: {stdout_output}"
                logger.error("Nginx command execution failed: %s", error_msg)
                raise RuntimeError(error_msg)

            # Log any warnings even if command succeeded
            if stderr_output.strip():
                logger.warning(
                    "Nginx command completed with warnings: %s", stderr_output
                )

            logger.info("Nginx vhost creation completed for company: %s", company_name)
            return {
                "status": "success",
                "component": self.name,
                "operation": "create",
                "duration": time.time() - start,
            }
        except Exception as exc:
            logger.error(
                "Nginx vhost creation failed for company: %s, error: %s",
                company_name,
                str(exc),
                exc_info=True,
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
                    logger.debug("SSH connection closed")
                except Exception as e:
                    logger.warning("Failed to close SSH connection: %s", str(e))

    def delete(self, company_name: str) -> Dict[str, Any]:
        start = time.time()
        logger.info("Starting nginx vhost deletion for company: %s", company_name)
        ssh = None
        try:
            ssh_host = str(app_config.nginx_host)
            ssh_user = str(app_config.odoo_pilot_user)
            ssh_key = os.path.expanduser(str(app_config.ssh_key_path))
            nginx_conf_dir = str(app_config.nginx_conf_folder)
            logger.debug("Connecting to nginx host: %s, user: %s", ssh_host, ssh_user)

            key = paramiko.RSAKey.from_private_key_file(ssh_key)
            ssh = paramiko.SSHClient()
            ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
            ssh.connect(
                ssh_host,
                username=ssh_user,
                pkey=key,
                timeout=15,
                banner_timeout=15,
                auth_timeout=15,
                look_for_keys=False,
                allow_agent=False,
            )

            conf_path = os.path.join(nginx_conf_dir, f"{company_name}.conf")

            # Added nginx -t to test configuration before reloading
            cmd = (
                f"rm -f {conf_path} && " f"nginx -t && " f"sudo systemctl reload nginx"
            )

            logger.debug("Executing nginx delete command: %s", cmd)
            stdin, stdout, stderr = ssh.exec_command(cmd, timeout=30)
            rc = stdout.channel.recv_exit_status()

            # Read both stdout and stderr for better error reporting
            stdout_output = stdout.read().decode()
            stderr_output = stderr.read().decode()

            if rc != 0:
                error_msg = f"Command failed with exit code {rc}. Stderr: {stderr_output}. Stdout: {stdout_output}"
                logger.error("Nginx delete command execution failed: %s", error_msg)
                raise RuntimeError(error_msg)

            # Log any warnings even if command succeeded
            if stderr_output.strip():
                logger.warning(
                    "Nginx delete command completed with warnings: %s", stderr_output
                )

            logger.info("Nginx vhost deletion completed for company: %s", company_name)
            return {
                "status": "success",
                "component": self.name,
                "operation": "delete",
                "duration": time.time() - start,
            }
        except Exception as exc:
            logger.error(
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
                    logger.debug("SSH connection closed")
                except Exception as e:
                    logger.warning("Failed to close SSH connection: %s", str(e))

    def clone(self, source: str, target: str, **kwargs) -> Dict[str, Any]:
        logger.info(
            "Starting nginx vhost clone from source: %s to target: %s", source, target
        )
        result = self.create(target)
        if result["status"] == "success":
            logger.info(
                "Nginx vhost clone completed from source: %s to target: %s",
                source,
                target,
            )
        return result


# ------------------------------------------------------------------
#  Orchestration
# ------------------------------------------------------------------
RESOURCES = [FilestoreResource(), DatabaseResource(), NginxResource()]


def _execute_operations(
    operation_type: str,
    funcs: Dict[str, Callable],
    identifier: str,
) -> Dict[str, Any]:
    """
    Execute multiple resource operations concurrently with thread safety.

    Args:
        operation_type (str): One of "create", "delete", or "clone".
        funcs (Dict[str, Callable]): Mapping of resource name -> callable operation.
        identifier (str): Identifier for the operation (e.g., company name).

    Returns:
        Dict[str, Any]: Aggregated result including:
            - operation (str): Operation type.
            - identifier (str): Operation target.
            - success (bool): True if all resources succeeded.
            - results (dict): Per-resource success details.
            - errors (dict): Per-resource error messages.
            - total_duration (float): Time taken in seconds.
    """
    overall_start = time.time()
    logger.info("Starting %s operations for identifier: %s", operation_type, identifier)
    results, errors = {}, {}

    with ThreadPoolExecutor(max_workers=len(RESOURCES)) as executor:
        future_to_name = {executor.submit(fn): name for name, fn in funcs.items()}
        for future in as_completed(future_to_name, timeout=1200):
            name = future_to_name[future]
            try:
                result = future.result(timeout=900)
                if result.get("status") == "success":
                    results[name] = result
                    logger.info(
                        "%s %s completed successfully for identifier: %s",
                        name,
                        operation_type,
                        identifier,
                    )
                else:
                    errors[name] = result.get("error")
                    logger.error(
                        "%s %s failed for identifier: %s, error: %s",
                        name,
                        operation_type,
                        identifier,
                        result.get("error"),
                    )
            except Exception as exc:
                errors[name] = str(exc)
                logger.error(
                    "%s %s failed for identifier: %s, error: %s",
                    name,
                    operation_type,
                    identifier,
                    str(exc),
                    exc_info=True,
                )

    logger.info(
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
    company: str, master: str, password: str, login: str
) -> Dict[str, Any]:
    """
    Provision all resources for a new company by cloning from a master.

    Args:
        company (str): Target company name.
        master (str): Master template company name.

    Returns:
        Dict[str, Any]: Aggregated result of resource operations.
    """
    logger.info("Onboarding new user for company: %s, master: %s", company, master)
    funcs = {
        r.name: (lambda r=r: r.create(company, master, password=password, login=login))
        for r in RESOURCES
    }
    result = _execute_operations("create", funcs, company)
    logger.info(
        "Onboarding completed for company: %s, success: %s", company, result["success"]
    )
    return result


def cleanup_user(company: str) -> Dict[str, Any]:
    """
    Clean up all resources associated with a company.

    Args:
        company (str): Target company name.

    Returns:
        Dict[str, Any]: Aggregated result of resource deletions.
    """
    logger.info("Cleaning up resources for company: %s", company)
    funcs = {r.name: (lambda r=r: r.delete(company)) for r in RESOURCES}
    result = _execute_operations("delete", funcs, company)
    logger.info(
        "Cleanup completed for company: %s, success: %s", company, result["success"]
    )
    return result


def clone_user_setup(
    source: str, target: str, password: str, login: str
) -> Dict[str, Any]:
    """
    Clone all resources from one company setup to another.

    Args:
        source (str): Source company name.
        target (str): Target company name.

    Returns:
        Dict[str, Any]: Aggregated result of resource cloning.
    """
    logger.info("Cloning user setup from source: %s to target: %s", source, target)
    funcs = {
        r.name: (lambda r=r: r.clone(source, target, password=password, login=login))
        for r in RESOURCES
    }
    result = _execute_operations("clone", funcs, f"{source}->{target}")
    logger.info(
        "Cloning completed from source: %s to target: %s, success: %s",
        source,
        target,
        result["success"],
    )
    return result
