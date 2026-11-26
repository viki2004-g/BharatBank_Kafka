"""Fixed-width core banking extracts and reference CSVs -> bronze/silver (batch).

Question(s): Q6 in the workbook.

What this job must do:
  - Parse the fixed-width files using the layout CSVs.
  - Load reference data.
  - Make the job safe to rerun.

Run it (inside the workspace container):
    python -m bbetl.jobs.batch_extracts
"""
from bbetl.common.config import load_config
from bbetl.common.spark import get_spark


def main():
    cfg = load_config()
    spark = get_spark("batch_extracts")
    # TODO: your code here
    raise NotImplementedError("Not built yet: see Q6 in the workbook")


if __name__ == "__main__":
    main()
