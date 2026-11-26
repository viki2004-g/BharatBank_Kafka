# BharatBank Real-Time ETL: Kafka + PySpark + Delta Lake

A complete, laptop-sized data platform for the BharatBank project. The bank's source systems publish
events to **Kafka**; your **PySpark** jobs build a **Delta Lake** (bronze → silver → gold), send real-time
alerts back to Kafka, load a **Postgres** warehouse for **Metabase** dashboards, and are scheduled by **Airflow**.

The infrastructure is ready. The ETL jobs are yours to build: follow the 20 questions in the workbook
("BharatBank Real-Time ETL"), which has hints but no solutions.

```
 Source systems (producers/)            Kafka topics                    Your Spark jobs (bbetl/jobs/)        Serving
 ─────────────────────────────          ─────────────────────           ─────────────────────────────        ─────────────
 Core banking (Finacle) ──────────────► bank.core.txn ─────┐
 Core banking CDC ────────────────────► bank.core.account_cdc ──┐       bronze  ─►  silver  ─►  gold  ──────► Postgres (bankdw)
 NPCI UPI switch ─────────────────────► bank.upi.switch ───┤    ├────►  (Delta Lake in ./lake)                 └► Metabase
 Card authorisation host ─────────────► bank.cards.auth ───┤    │
 Loan system ─────────────────────────► bank.loans.emi_payments ┘       real-time rules ─────────────────────► bank.alerts.fraud
 Live card / UPI feeds (live.py) ─────► bank.cards.live_auth, bank.upi.live ──►                                bank.alerts.upi_health
 Batch files (data/raw: extracts, history, reference) ─────────────────► batch jobs                            bad records ► bank.dlq
                                                                        Airflow schedules the batch jobs
```

## What you need

- Docker Desktop (Windows/Mac) or Docker Engine + Compose v2 (Linux)
- **8 GB RAM free for Docker** for the core stack; 12–16 GB to also run Airflow and Metabase
- About 6 GB of disk for images
- The BharatBank dataset (`BharatBank_dataset.zip`)

Apple silicon (M1–M4) Macs work: every image used has an arm64 build.

## Setup (first time, about 15 minutes)

1. Unzip this kit. Open a terminal in the `BharatBank_Kafka_ETL` folder.
2. Unzip `BharatBank_dataset.zip` and copy its `data/raw` folder here, so you have
   `BharatBank_Kafka_ETL/data/raw/core/...`, `data/raw/upi_switch/...` and so on.
3. Build the Spark image (downloads Spark, the Kafka/Delta/Postgres jars and Python packages):
   ```
   docker compose build
   ```
4. Start the core stack:
   ```
   docker compose up -d
   ```
   `kafka-init` creates the topics and exits; that is normal.
5. Check everything works:
   ```
   docker compose exec workspace python -m bbetl.smoke
   ```
   You should see `ALL CHECKS PASSED` (Kafka will show 0 messages until you replay).
6. Start the bank's source systems (in a second terminal; leave it running):
   ```
   docker compose exec workspace python producers/replay.py
   ```
   This replays **October 2026** at one simulated day per minute (about 31 minutes in total).

With `make` installed, steps 3–6 are `make build`, `make up`, `make check`, `make replay`.
On Windows without `make`, use the `docker compose ...` commands shown here and in the `Makefile`.

## Web pages

| What | URL | Login |
| --- | --- | --- |
| Jupyter Lab (your workspace) | http://localhost:8888 | none |
| Kafka UI (topics, messages, consumer lag) | http://localhost:8080 | none |
| Spark master UI | http://localhost:8081 | none |
| Spark job UI (while a job runs in the workspace) | http://localhost:4040 | none |
| Airflow (profile `airflow`) | http://localhost:8088 | admin / admin |
| Metabase (profile `bi`) | http://localhost:3000 | create on first visit |
| Postgres `bankdw` (from your laptop) | localhost:5432 | bank / bank |
| Kafka (from your laptop) | localhost:9094 | none |

Inside the Docker network the addresses are `kafka:9092`, `postgres:5432` and `spark://spark-master:7077`.

## Folder layout

```
BharatBank_Kafka_ETL/
├── docker-compose.yml        the whole stack
├── docker/                   Spark image, topic creation script, Postgres init
├── conf/pipeline.yaml        topic names, paths, warehouse connection (one place for names)
├── producers/
│   ├── replay.py             replays the dataset into Kafka (the bank's source systems)
│   └── live.py               live card and UPI feeds with the current time
├── bbetl/
│   ├── common/spark.py       get_spark(): Spark session with Delta, Kafka and Postgres ready
│   ├── common/config.py      load_config()
│   ├── smoke.py              stack check
│   └── jobs/                 one file per job: empty, for you to build (each says which question)
├── dags/                     Airflow DAGs (bb_stack_check.py is a working example)
├── notebooks/                00_start_here.ipynb
├── tests/                    pytest (conftest.py gives you a `spark` fixture)
├── sql/                      put your warehouse DDL and views here
├── data/raw/                 the BharatBank dataset (you copy it here)
└── lake/                     your Delta tables and checkpoints (created by your jobs)
```

The whole folder is mounted at `/opt/project` in every Spark container, so a path like
`/opt/project/lake/silver/transactions` is the same on the workspace, the worker and Airflow's job containers.

## The source systems (producers)

`producers/replay.py` merges five sources in event-time order and plays them on a simulated clock.

| Topic | Partitions | Key | Source data | October 2026 volume |
| --- | --- | --- | --- | --- |
| bank.core.txn | 6 | account_no | core/transactions | about 67,000 |
| bank.upi.switch | 3 | account_no | upi_switch | about 37,000 |
| bank.cards.auth | 3 | card_no_hash | cards | about 6,700 |
| bank.core.account_cdc | 3 | account_no | core/account_changes | about 220 |
| bank.loans.emi_payments | 1 | loan_id | loans/emi_payments | about 1,000 |

Every message is JSON with headers `source_system`, `schema_version` and `sent_at`.
Like real upstream systems, the feed is not perfect. Expect to find things your pipeline must handle;
which things, and how many, is part of the work.

Useful options:

```
python producers/replay.py --from 2026-10-01 --to 2026-10-03 --speed 0     # three days, no waiting
python producers/replay.py --sources txn,cdc                                # only some sources
python producers/replay.py --speed 360                                      # slower: 1 day every 4 minutes
python producers/replay.py --no-chaos                                       # a clean feed (for debugging only)
python producers/replay.py --dry-run --speed 0                              # no Kafka: writes _dryrun/*.jsonl
```

Replaying the same days twice puts the same events into Kafka twice. Your pipeline should cope with that,
but if you want a clean start use the reset below.

`producers/live.py --stream cards|upi|both` writes live events stamped with the current Indian time to
`bank.cards.live_auth` and `bank.upi.live` (Q14 and Q15).

## Running your jobs

```
docker compose exec workspace bash               # a shell in the workspace
python -m bbetl.jobs.bronze_ingest               # run a job (local[*] Spark inside the workspace)
SPARK_MASTER=spark://spark-master:7077 python -m bbetl.jobs.gold_balances    # run on the Spark cluster
spark-submit --master spark://spark-master:7077 bbetl/jobs/gold_balances.py  # the spark-submit way
pytest -q                                        # tests
```

Notebooks: open http://localhost:8888, and in the first cell use `from bbetl.common.spark import get_spark`.

Keep each streaming query's checkpoint under `lake/_checkpoints/<query name>`. Never share a checkpoint between two queries.

## Airflow and Metabase

```
cp .env.example .env          # then set PROJECT_DIR to the absolute path of this folder
docker compose --profile airflow --profile bi up -d
```

Airflow does not run Spark itself: each task starts a short-lived container from the Spark image through
the `docker-proxy` service (see `dags/bb_stack_check.py`). Trigger `bb_stack_check` in the Airflow UI to
confirm it works before writing your own DAGs.

In Metabase, add a PostgreSQL database: host `postgres`, port `5432`, database `bankdw`, user `bank`, password `bank`.

## Stopping and resetting

```
docker compose stop                  # pause; everything is kept
docker compose down                  # remove containers: Kafka topics are emptied, lake/ and Postgres are kept
make reset                           # wipe Kafka, lake/ and all checkpoints, then start again
```

After `docker compose down`, Kafka starts empty but your checkpoints still remember old offsets.
Either `make reset`, or delete the affected `lake/_checkpoints/...` folders before restarting your streams.

## Troubleshooting

| Problem | Fix |
| --- | --- |
| Containers exit with code 137 | Docker is out of memory. Give it more RAM (Docker Desktop → Settings → Resources) or stop Airflow/Metabase. |
| `port is already allocated` | Something else uses that port (often 8080 or 5432). Stop it or change the left-hand port in docker-compose.yml. |
| Smoke test: `missing topics` | Run `docker compose up kafka-init` and check its logs. |
| Smoke test: dataset not found | `data/raw/reference/branches.csv` must exist in this folder. |
| Stream fails with offsets `out of range` / data loss | Kafka was recreated but the checkpoint is old. Delete that query's checkpoint folder (or `make reset`). |
| Airflow task fails with a mount error | `PROJECT_DIR` in `.env` is not the absolute path of this folder. On Windows use forward slashes. |
| Jupyter kernel dies on big reads | Use `get_spark(master="spark://spark-master:7077")` or read fewer days at a time. |
| Build fails downloading jars | Your network blocks Maven Central; retry on another network. |

## Notes

- All names, accounts and numbers are synthetic.
- Versions: Spark 3.5.3, Delta Lake 3.2.1, Kafka 3.8 (KRaft), Postgres 16, Airflow 2.10, Metabase 0.50.
