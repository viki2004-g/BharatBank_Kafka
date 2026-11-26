"""Enrich transactions with branch, product, MCC and INR value (FX rate as of the transaction date).

Question(s): Q9 in the workbook.

What this job must do:
  - Stream-static joins with reference tables.
  - As-of FX join for USD/AED accounts (rates exist on working days only).

Run it (inside the workspace container):
    python -m bbetl.jobs.enrich
"""
from bbetl.common.config import load_config
from bbetl.common.spark import get_spark


def main():
    cfg = load_config()
    spark = get_spark("enrich")
    # TODO: your code here
    raise NotImplementedError("Not built yet: see Q9 in the workbook")


if __name__ == "__main__":
    main()
