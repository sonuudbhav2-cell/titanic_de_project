"""
main.py — Pipeline Entry Point
================================
The single entry point for the entire Titanic Data Engineering pipeline.
Every step is called from here in the correct sequence.
"""

import sys
from src.utils.logger import pipeline_logger as logger
from src.ingestion.data_loader import load_raw_data


def main():
    """
    Master orchestration function.
    Calls each pipeline step in the correct order.
    """
    logger.info("=" * 55)
    logger.info("   Titanic Data Engineering Pipeline — STARTED")
    logger.info("=" * 55)

    # ── Step 1: Data Ingestion ───────────────────────────────────────
    logger.info("STEP 1: Data Ingestion")
    df_raw, ingestion_metadata = load_raw_data()

    # Quick sanity check — print first 5 rows to confirm data loaded
    logger.info(f"Preview of loaded data (first 3 rows):\n{df_raw.head(3)}")
    logger.info(f"DataFrame shape: {df_raw.shape}")
    logger.info(f"Column names: {df_raw.columns.tolist()}")

    # ── Step 2 onwards: Coming in next sessions ─────────────────────
    logger.info("=" * 55)
    logger.info("   Pipeline STEP 1 complete. Awaiting next step.")
    logger.info("=" * 55)


if __name__ == "__main__":
    main()