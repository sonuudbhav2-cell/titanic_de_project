"""
main.py — Pipeline Entry Point
===============================
This is the single entry point for the entire data engineering pipeline.
Running this file executes all pipeline steps in sequence.

In production at companies like GE Healthcare, this file would be
triggered by an orchestration tool like Apache Airflow or Prefect
on a scheduled basis (e.g., every night at midnight).
"""

import sys
from loguru import logger


def main():
    """
    Master orchestration function.
    Calls each pipeline step in the correct order.
    Steps will be added here as we build each module.
    """
    logger.info("=" * 60)
    logger.info("Titanic Data Engineering Pipeline — STARTED")
    logger.info("=" * 60)

    # Steps will be added here one by one as we build them:
    # Step 1: Data Ingestion     (coming next)
    # Step 2: EDA                (after ingestion)
    # Step 3: Data Quality       (after EDA)
    # ...and so on

    logger.info("Pipeline setup complete. Ready for Step 1: Data Ingestion.")


if __name__ == "__main__":
    main()