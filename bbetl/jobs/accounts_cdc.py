"""Account snapshot (30 Sep) + CDC topic -> silver.accounts (current) and SCD2 history.

Question(s): Q8 in the workbook.

What this job must do:
  - Apply inserts, updates and deletes with MERGE inside foreachBatch.
  - Handle changes that arrive out of order and twice.
  - Q8 extra: publish the latest account record to the compacted topic bank.ref.account_latest.

Run it (inside the workspace container):
    python -m bbetl.jobs.accounts_cdc
"""
from bbetl.common.config import load_config
from bbetl.common.spark import get_spark


def main():
    cfg = load_config()
    spark = get_spark("accounts_cdc")
    # TODO: your code here
    raise NotImplementedError("Not built yet: see Q8 in the workbook")


if __name__ == "__main__":
    main()
