"""
src/ingestion/data_loader.py
=============================
Production-grade data ingestion module for the Titanic pipeline.

RESPONSIBILITY OF THIS MODULE:
  1. Read the raw CSV file from disk
  2. Validate the file exists and is not empty
  3. Validate that expected columns are present
  4. Log every action with timestamps
  5. Capture and store ingestion metadata
  6. Return a clean pandas DataFrame to the caller

DESIGN PRINCIPLES USED:
  - Single Responsibility: this module ONLY handles ingestion
  - Defensive Programming: assume things will go wrong, handle them
  - Fail Fast: if something critical is wrong, stop immediately
    and give a clear error message rather than producing bad results
  - Configuration-Driven: no hardcoded paths or column names

REAL-WORLD CONTEXT:
  At GE Healthcare, this module would read from an SFTP server,
  an S3 bucket, or an Azure Blob Storage container instead of
  a local CSV. The validation and logging logic would be identical.
"""

import os
import hashlib
from datetime import datetime
from pathlib import Path

import pandas as pd
import yaml

from src.utils.logger import pipeline_logger as logger


# ============================================================
# CONSTANTS — Expected columns in the Titanic dataset
# In production, these would live in config.yaml
# ============================================================
EXPECTED_COLUMNS = [
    "PassengerId", "Survived", "Pclass", "Name", "Sex",
    "Age", "SibSp", "Parch", "Ticket", "Fare",
    "Cabin", "Embarked"
]


def load_config(config_path: str = "config/config.yaml") -> dict:
    """
    Load the project configuration from a YAML file.

    WHY YAML FOR CONFIG?
    YAML is human-readable and widely used in industry (Kubernetes,
    Airflow, Docker all use YAML). It separates settings from code,
    so non-technical users can change paths or thresholds without
    touching Python.

    Args:
        config_path (str): Path to the YAML configuration file.

    Returns:
        dict: Configuration parameters as a Python dictionary.

    Raises:
        FileNotFoundError: If config file does not exist.
        yaml.YAMLError: If config file has invalid YAML syntax.
    """
    logger.info(f"Loading configuration from: {config_path}")

    config_file = Path(config_path)

    if not config_file.exists():
        logger.error(f"Configuration file not found: {config_path}")
        raise FileNotFoundError(
            f"Configuration file not found at: {config_path}. "
            "Ensure config/config.yaml exists."
        )

    with open(config_file, "r", encoding="utf-8") as f:
        config = yaml.safe_load(f)

    logger.info("Configuration loaded successfully.")
    return config


def compute_file_checksum(file_path: str) -> str:
    """
    Compute the MD5 checksum of a file.

    WHY CHECKSUMS?
    A checksum is a unique fingerprint of a file's content. If someone
    accidentally modifies the raw data file, the checksum will change.
    By storing the checksum at ingestion time, you can later prove
    the raw data was not tampered with — critical for HIPAA/GDPR audits.

    Example: GE Healthcare uses checksums to verify that patient data
    files received from hospitals are bit-for-bit identical to what
    was sent — no corruption during transfer.

    Args:
        file_path (str): Path to the file to checksum.

    Returns:
        str: MD5 hex digest string (e.g., "d41d8cd98f00b204e9800998ecf8427e")
    """
    hash_md5 = hashlib.md5()

    with open(file_path, "rb") as f:
        # Read in chunks to handle large files efficiently
        # (a 10 GB file would crash if loaded all at once into memory)
        for chunk in iter(lambda: f.read(8192), b""):
            hash_md5.update(chunk)

    return hash_md5.hexdigest()


def validate_file(file_path: str) -> None:
    """
    Validate that the data file exists and is not empty.

    This is a GUARD FUNCTION — it raises an error immediately if
    something is wrong, preventing bad data from flowing downstream.

    In industry, this is called 'Fail Fast' — it is far better to
    stop the pipeline at ingestion with a clear error message than
    to let corrupted or missing data silently flow through 10 steps
    and produce a wrong report that reaches a business analyst.

    Args:
        file_path (str): Path to the data file.

    Raises:
        FileNotFoundError: If file does not exist.
        ValueError: If file is empty (0 bytes).
    """
    logger.info(f"Validating file: {file_path}")

    file = Path(file_path)

    # Check 1: Does the file exist?
    if not file.exists():
        logger.error(f"Data file not found: {file_path}")
        raise FileNotFoundError(
            f"Data file not found at: {file_path}. "
            "Please place titanic.csv in the data/raw/ folder."
        )

    # Check 2: Is the file empty?
    file_size_bytes = file.stat().st_size
    if file_size_bytes == 0:
        logger.error(f"Data file is empty: {file_path}")
        raise ValueError(
            f"Data file at {file_path} is empty (0 bytes). "
            "The file may have failed to download correctly."
        )

    file_size_kb = round(file_size_bytes / 1024, 2)
    logger.info(f"File validation passed. Size: {file_size_kb} KB")


def validate_schema(df: pd.DataFrame, expected_columns: list) -> None:
    """
    Validate that all expected columns are present in the DataFrame.

    WHY SCHEMA VALIDATION AT INGESTION?
    Data sources change over time. A vendor might rename a column,
    add new columns, or remove existing ones without telling you.
    If your pipeline assumes 'Age' exists but the new file has 'age'
    (lowercase), every downstream calculation silently breaks.

    Schema validation catches these surprises at the earliest possible
    point — before any processing begins.

    Args:
        df (pd.DataFrame): The loaded DataFrame to validate.
        expected_columns (list): List of column names that must be present.

    Raises:
        ValueError: If any expected columns are missing.
    """
    logger.info("Validating dataset schema (column names)...")

    actual_columns = set(df.columns.tolist())
    expected_set = set(expected_columns)
    missing_columns = expected_set - actual_columns

    if missing_columns:
        logger.error(f"Schema validation FAILED. Missing columns: {missing_columns}")
        raise ValueError(
            f"Dataset is missing expected columns: {missing_columns}. "
            f"Actual columns found: {actual_columns}"
        )

    logger.info(f"Schema validation passed. All {len(expected_columns)} expected columns present.")


def capture_ingestion_metadata(
    df: pd.DataFrame,
    file_path: str,
    checksum: str
) -> dict:
    """
    Capture and return metadata about this ingestion run.

    WHY CAPTURE METADATA?
    Metadata is 'data about data'. In production pipelines, every
    ingestion run is recorded in a metadata store (database or file).
    This allows engineers to answer questions like:
      - How many rows were loaded yesterday vs today?
      - Did the file size suddenly increase by 500%? (possible data issue)
      - When was the last successful ingestion?

    This metadata becomes the foundation for pipeline monitoring dashboards.

    Args:
        df (pd.DataFrame): The loaded DataFrame.
        file_path (str): Path to the source file.
        checksum (str): MD5 checksum of the file.

    Returns:
        dict: Dictionary containing ingestion run metadata.
    """
    file = Path(file_path)
    file_size_bytes = file.stat().st_size

    metadata = {
        "ingestion_timestamp":  datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "source_file":          str(file.resolve()),
        "file_name":            file.name,
        "file_size_bytes":      file_size_bytes,
        "file_size_kb":         round(file_size_bytes / 1024, 2),
        "row_count":            len(df),
        "column_count":         len(df.columns),
        "columns":              df.columns.tolist(),
        "md5_checksum":         checksum,
        "dtypes": {
            col: str(dtype)
            for col, dtype in df.dtypes.items()
        },
    }

    return metadata


def log_ingestion_summary(metadata: dict) -> None:
    """
    Print a clean, readable ingestion summary to the log.

    In industry, this summary is what a data engineer checks first
    thing in the morning to verify overnight pipeline runs succeeded.
    It is also what gets sent in automated Slack/email alerts.

    Args:
        metadata (dict): Ingestion metadata dictionary.
    """
    logger.info("=" * 55)
    logger.info("         INGESTION SUMMARY REPORT")
    logger.info("=" * 55)
    logger.info(f"  Timestamp    : {metadata['ingestion_timestamp']}")
    logger.info(f"  Source File  : {metadata['file_name']}")
    logger.info(f"  File Size    : {metadata['file_size_kb']} KB")
    logger.info(f"  Rows Loaded  : {metadata['row_count']:,}")
    logger.info(f"  Columns      : {metadata['column_count']}")
    logger.info(f"  MD5 Checksum : {metadata['md5_checksum']}")
    logger.info("=" * 55)


def load_raw_data(config_path: str = "config/config.yaml") -> tuple[pd.DataFrame, dict]:
    """
    Master ingestion function — orchestrates the complete data loading process.

    This is the PUBLIC API of the ingestion module. All other functions
    in this file are internal helpers. Callers (like main.py or the
    pipeline module) should only call this function.

    Workflow:
      1. Load configuration
      2. Validate file exists and is not empty
      3. Compute file checksum (fingerprint)
      4. Read CSV into a pandas DataFrame
      5. Validate schema (expected columns present)
      6. Capture ingestion metadata
      7. Log summary report
      8. Return DataFrame and metadata

    Args:
        config_path (str): Path to the YAML configuration file.

    Returns:
        tuple[pd.DataFrame, dict]:
            - df: Raw DataFrame ready for the next pipeline step
            - metadata: Ingestion run metadata for audit purposes

    Raises:
        FileNotFoundError: If config or data file is missing.
        ValueError: If file is empty or schema validation fails.
        Exception: For any unexpected errors during loading.
    """
    logger.info("Starting data ingestion process...")

    try:
        # ── Step 1: Load configuration ──────────────────────────────
        config = load_config(config_path)
        raw_data_path = config["paths"]["raw_data"]

        # ── Step 2: Validate the file ───────────────────────────────
        validate_file(raw_data_path)

        # ── Step 3: Compute checksum before reading ─────────────────
        logger.info("Computing file checksum...")
        checksum = compute_file_checksum(raw_data_path)
        logger.info(f"MD5 Checksum: {checksum}")

        # ── Step 4: Read the CSV into a DataFrame ───────────────────
        logger.info(f"Reading CSV file: {raw_data_path}")
        df = pd.read_csv(
            raw_data_path,
            sep=config["data"]["separator"],
            encoding=config["data"]["encoding"],
        )
        logger.info(f"CSV loaded successfully. Shape: {df.shape}")

        # ── Step 5: Validate schema ─────────────────────────────────
        validate_schema(df, EXPECTED_COLUMNS)

        # ── Step 6: Capture metadata ────────────────────────────────
        metadata = capture_ingestion_metadata(df, raw_data_path, checksum)

        # ── Step 7: Log summary ─────────────────────────────────────
        log_ingestion_summary(metadata)

        logger.info("Data ingestion completed successfully.")
        return df, metadata

    except FileNotFoundError as e:
        logger.error(f"Ingestion FAILED — File not found: {e}")
        raise

    except ValueError as e:
        logger.error(f"Ingestion FAILED — Validation error: {e}")
        raise

    except Exception as e:
        logger.critical(f"Ingestion FAILED — Unexpected error: {e}")
        raise