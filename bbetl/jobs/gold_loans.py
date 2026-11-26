"""gold.loan_dpd: allocate EMI payments, days past due and NPA flags.

Question(s): Q13 in the workbook.

What this job must do:
  - Allocate payments to the oldest unpaid EMI first.
  - Days past due on each month end; NPA at more than 90 days.

Run it (inside the workspace container):
    python -m bbetl.jobs.gold_loans
"""
from bbetl.common.config import load_config
from bbetl.common.spark import get_spark


def main():
    cfg = load_config()
    spark = get_spark("gold_loans")
    # TODO: your code here
    raise NotImplementedError("Not built yet: see Q13 in the workbook")


if __name__ == "__main__":
    main()
