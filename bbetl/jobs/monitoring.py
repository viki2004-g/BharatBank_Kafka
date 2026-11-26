"""Streaming query metrics and consumer lag -> a monitoring table.

Question(s): Q18 in the workbook.

What this job must do:
  - StreamingQueryListener or query.lastProgress.
  - Lag = latest Kafka offset - committed offset in the checkpoint.

Run it (inside the workspace container):
    python -m bbetl.jobs.monitoring
"""
from bbetl.common.config import load_config
from bbetl.common.spark import get_spark


def main():
    cfg = load_config()
    spark = get_spark("monitoring")
    # TODO: your code here
    raise NotImplementedError("Not built yet: see Q18 in the workbook")


if __name__ == "__main__":
    main()
