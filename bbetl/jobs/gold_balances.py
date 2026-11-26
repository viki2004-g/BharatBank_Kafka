"""gold.daily_balances and gold.amb_penalties (batch, from silver).

Question(s): Q12 in the workbook.

What this job must do:
  - End-of-day balance for every account and every day, including days without transactions.
  - Average monthly balance and the penalty slab.

Run it (inside the workspace container):
    python -m bbetl.jobs.gold_balances
"""
from bbetl.common.config import load_config
from bbetl.common.spark import get_spark


def main():
    cfg = load_config()
    spark = get_spark("gold_balances")
    # TODO: your code here
    raise NotImplementedError("Not built yet: see Q12 in the workbook")


if __name__ == "__main__":
    main()
