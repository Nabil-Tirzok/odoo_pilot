"""
Logging configuration module for CICD Orchestrator.

Provides:
- Thread-local transaction ID support in logs
- Daily log rotation with backup retention
- Flushes logs immediately to reduce data loss risk
- Console + file logging
- Centralized setup for application-wide logging behavior

Usage:
    Call `setup_logging()` early during application startup to initialize logging.
    Use `set_txn_id(txn_id)` to attach a transaction ID to log messages for tracing.
"""

import logging
import threading
from typing import Optional
import sys
from logging.handlers import TimedRotatingFileHandler
from app.config import config as app_config
from app.enums import TXNSource
from app.utils import generate_txn_id

# Thread-local storage for txn_id
_local = threading.local()


def set_txn_id(txn_src: TXNSource | None = None, txn_id: str | None = None) -> str:
    """
    Set transaction ID for the current thread.

    This allows all log messages in this thread to include the transaction ID.
    If no txn_id is provided, a new one is generated based on the source.

    Args:
        txn_src (TXNSource): Transaction source enum.
        txn_id (str | None): Optional transaction ID. If not provided, one will be generated.
    """
    if txn_src:
        _local.txn_id = generate_txn_id(txn_src)
    elif txn_id:
        _local.txn_id = txn_id
    else:
        _local.txn_id = generate_txn_id(TXNSource.APP)
    return _local.txn_id


def _get_txn_id() -> Optional[str]:
    """
    Get transaction ID for the current thread.

    Returns:
        Optional[str]: The transaction ID if set, otherwise None.
    """
    return getattr(_local, 'txn_id', None)


class TxnIdFilter(logging.Filter):
    """
    Logging filter to inject transaction ID into log records.

    Adds the attribute 'txn_id' to each log record. If no txn_id is set,
    defaults to "none".
    """

    def filter(self, record: logging.LogRecord) -> bool:
        record.txn_id = _get_txn_id() or "none"
        return True


def setup_logging(log_directory: str):
    """
    Configure application-wide logging.

    Features:
    - Daily rotating file logs with N days of backup retention
    - Flush logs immediately after each record to reduce data loss
    - Console + file logging
    - Includes transaction ID from thread-local storage

    Usage:
        Call this function early during application startup.
    """
    class FlushTimedRotatingFileHandler(TimedRotatingFileHandler):
        """
        Custom file handler that flushes logs immediately after each record.

        Inherits from `TimedRotatingFileHandler`.
        """

        def emit(self, record):
            super().emit(record)
            self.flush()

    log_formatter = logging.Formatter(
        "%(asctime)s [%(levelname)s] [txn_id=%(txn_id)s] %(name)s: %(message)s"
    )

    # File handler
    file_handler = FlushTimedRotatingFileHandler(
        log_directory,
        when="D",
        interval=1,
        backupCount=app_config.log_backup_count,
        encoding="utf-8",
        utc=True
    )
    file_handler.setFormatter(log_formatter)
    file_handler.addFilter(TxnIdFilter())

    # Console handler
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setFormatter(log_formatter)
    console_handler.addFilter(TxnIdFilter())

    # Apply global logging configuration
    logging.basicConfig(
        level=app_config.log_level,
        handlers=[file_handler, console_handler],
        force=True
    )

    logging.getLogger(__name__).info("Logging setup complete")
