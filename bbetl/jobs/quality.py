"""Reusable data quality rules, quarantine and a quality metrics table.

Question(s): Q11 in the workbook.

What this job must do:
  - Define rules as data, not code paths.
  - Split good and bad rows; record counts per rule per batch.

Run it (inside the workspace container):
    python -m bbetl.jobs.quality
"""
from bbetl.common.config import load_config
from bbetl.common.spark import get_spark


def main():
    cfg = load_config()
    spark = get_spark("quality")
    # TODO: your code here
    raise NotImplementedError("Not built yet: see Q11 in the workbook")


if __name__ == "__main__":
    main()
