"""History (Nov 2024 - Sep 2026 files) + October from Kafka -> one silver.transactions table.

Question(s): Q7 in the workbook.

What this job must do:
  - Load the historic daily files in batch.
  - Check each day against core/control_totals.csv.
  - Prove there is no gap and no overlap with the streamed days.

Run it (inside the workspace container):
    python -m bbetl.jobs.backfill_transactions
"""
from bbetl.common.config import load_config
from bbetl.common.spark import get_spark


def main():
    cfg = load_config()
    spark = get_spark("backfill_transactions")
    # TODO: your code here
    raise NotImplementedError("Not built yet: see Q7 in the workbook")


if __name__ == "__main__":
    main()
