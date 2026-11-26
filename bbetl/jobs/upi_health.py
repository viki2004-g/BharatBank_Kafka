"""Real-time UPI success rate per partner bank -> bank.alerts.upi_health.

Question(s): Q15 in the workbook.

What this job must do:
  - Sliding windows on event time with a watermark.
  - Raise and clear alerts without flapping.

Run it (inside the workspace container):
    python -m bbetl.jobs.upi_health
"""
from bbetl.common.config import load_config
from bbetl.common.spark import get_spark


def main():
    cfg = load_config()
    spark = get_spark("upi_health")
    # TODO: your code here
    raise NotImplementedError("Not built yet: see Q15 in the workbook")


if __name__ == "__main__":
    main()
