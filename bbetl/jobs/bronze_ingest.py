"""Kafka topics -> bronze Delta tables, with a dead-letter path for broken messages.

Question(s): Q3, Q4 in the workbook.

What this job must do:
  - Read every source topic with Structured Streaming.
  - Keep the raw value plus Kafka metadata (topic, partition, offset, timestamp, headers).
  - Write each topic to its own bronze Delta table with its own checkpoint.
  - Q4: send messages that cannot be parsed to the DLQ (topic bank.dlq and a Delta table).

Run it (inside the workspace container):
    python -m bbetl.jobs.bronze_ingest
"""
from bbetl.common.config import load_config
from bbetl.common.spark import get_spark


def main():
    cfg = load_config()
    spark = get_spark("bronze_ingest")
    # TODO: your code here
    raise NotImplementedError("Not built yet: see Q3, Q4 in the workbook")


if __name__ == "__main__":
    main()
