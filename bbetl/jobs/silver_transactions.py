"""bronze txn -> silver.transactions: typed, de-duplicated, late data handled.

Question(s): Q5 in the workbook.

What this job must do:
  - Parse JSON for schema versions 1 and 2.
  - Cast money to decimals, timestamps to timestamps.
  - Remove duplicates by business key; decide how long to wait for late events.

Run it (inside the workspace container):
    python -m bbetl.jobs.silver_transactions
"""
from bbetl.common.config import load_config
from bbetl.common.spark import get_spark


def main():
    cfg = load_config()
    spark = get_spark("silver_transactions")
    # TODO: your code here
    raise NotImplementedError("Not built yet: see Q5 in the workbook")


if __name__ == "__main__":
    main()
