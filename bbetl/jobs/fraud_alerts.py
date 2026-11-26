"""Real-time card fraud rules on bank.cards.live_auth -> bank.alerts.fraud.

Question(s): Q14 in the workbook.

What this job must do:
  - Impossible travel, card testing (velocity) and high-value magstripe rules.
  - Write alerts back to Kafka as JSON.

Run it (inside the workspace container):
    python -m bbetl.jobs.fraud_alerts
"""
from bbetl.common.config import load_config
from bbetl.common.spark import get_spark


def main():
    cfg = load_config()
    spark = get_spark("fraud_alerts")
    # TODO: your code here
    raise NotImplementedError("Not built yet: see Q14 in the workbook")


if __name__ == "__main__":
    main()
