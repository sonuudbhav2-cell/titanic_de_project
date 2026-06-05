"""
src/utils/logger.py
====================
Centralized logging configuration for the entire pipeline.

WHY A SEPARATE LOGGER MODULE?
In production systems, you never scatter print() statements across your code.
print() has no timestamps, no severity levels, no file output, and no filtering.
A proper logger gives you:
  - Timestamps on every message
  - Severity levels (DEBUG, INFO, WARNING, ERROR, CRITICAL)
  - Automatic log file rotation (so logs don't fill up your disk)
  - A single place to change logging behavior for the entire project

At GE Healthcare, every pipeline action is logged so that when something
fails at 3 AM, the on-call engineer reads the logs and knows exactly
what happened, when, and why — without touching the code.
"""

import sys
from pathlib import Path
from loguru import logger


def setup_logger(log_file_path: str = "logs/pipeline.log") -> logger:
    """
    Configure and return the application logger.

    This function sets up loguru with:
    - Console output (so you see logs in your terminal in real time)
    - File output (so logs are saved permanently for auditing)
    - Automatic rotation (new log file when current one hits 10 MB)
    - Automatic retention (delete logs older than 30 days)

    Args:
        log_file_path (str): Path where the log file will be written.

    Returns:
        logger: Configured loguru logger instance.
    """

    # Remove the default loguru handler so we can configure our own
    logger.remove()

    # ----------------------------------------------------------------
    # Console Handler — shows logs in the terminal during development
    # Format: TIME | LEVEL | MODULE | MESSAGE
    # ----------------------------------------------------------------
    logger.add(
        sys.stdout,
        level="INFO",
        format=(
            "<green>{time:YYYY-MM-DD HH:mm:ss}</green> | "
            "<level>{level: <8}</level> | "
            "<cyan>{name}</cyan>:<cyan>{line}</cyan> | "
            "<level>{message}</level>"
        ),
        colorize=True,
    )

    # ----------------------------------------------------------------
    # File Handler — writes logs to disk for permanent audit trail
    # rotation="10 MB"  → starts a new log file every 10 MB
    # retention="30 days" → deletes log files older than 30 days
    # ----------------------------------------------------------------

    # Ensure the logs directory exists
    Path(log_file_path).parent.mkdir(parents=True, exist_ok=True)

    logger.add(
        log_file_path,
        level="DEBUG",          # File captures everything, including DEBUG
        format=(
            "{time:YYYY-MM-DD HH:mm:ss} | "
            "{level: <8} | "
            "{name}:{line} | "
            "{message}"
        ),
        rotation="10 MB",       # New file when current hits 10 MB
        retention="30 days",    # Auto-delete files older than 30 days
        encoding="utf-8",
    )

    logger.info("Logger initialized successfully.")
    return logger


# Create a single shared logger instance that all modules will import
# This is the Singleton pattern — one logger for the whole application
pipeline_logger = setup_logger()