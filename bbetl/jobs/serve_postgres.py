"""Load gold tables into the Postgres warehouse (bankdw) for dashboards.

Question(s): Q16 in the workbook.

What this job must do:
  - Idempotent loads (staging table + upsert).
  - Create indexes and a few views for Metabase.

Run it (inside the workspace container):
    python -m bbetl.jobs.serve_postgres
"""
from bbetl.common.config import load_config
from bbetl.common.spark import get_spark


def main():
    cfg = load_config()
    spark = get_spark("serve_postgres")
    # TODO: your code here
    raise NotImplementedError("Not built yet: see Q16 in the workbook")


if __name__ == "__main__":
    main()
