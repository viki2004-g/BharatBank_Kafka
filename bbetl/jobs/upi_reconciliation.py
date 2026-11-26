"""Match the UPI switch feed against core banking postings in real time.

Question(s): Q10 in the workbook.

What this job must do:
  - Stream-stream join with watermarks and a time bound.
  - Output matched, switch-only and core-only records.

Run it (inside the workspace container):
    python -m bbetl.jobs.upi_reconciliation
"""
from bbetl.common.config import load_config
from bbetl.common.spark import get_spark


def main():
    cfg = load_config()
    spark = get_spark("upi_reconciliation")
    # TODO: your code here
    raise NotImplementedError("Not built yet: see Q10 in the workbook")


if __name__ == "__main__":
    main()
