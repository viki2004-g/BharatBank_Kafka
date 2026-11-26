# Q2 - Kafka Producer Performance Review

## Objective

Evaluate Kafka producer batching, compression,
delivery guarantees and partitioning.

## Environment

- Apache Kafka 3.8.0
- Python confluent-kafka producer
- Docker Compose
- Ubuntu Virtual Machine
- Single Kafka broker

## Producer Configuration

- enable.idempotence: Prevents duplicates from producer retries.
- acks: all waits for acknowledgements from in-sync replicas.
- linger.ms: Allows additional time for batching.
- batch.size: Controls the target batch size in bytes.
- compression.type: Reduces network and storage requirements.

Removing explicit settings may change behavior depending on
client defaults. Disabling idempotence permits retry duplicates.
Reducing acknowledgements can weaken delivery durability.
Reducing batching or disabling compression can increase overhead.

## Experiment

Replay dates: 2026-10-01 to 2026-10-03
Replay speed: 0
Chaos: Disabled
Random seed: 42
Batch size: 131072 bytes
Idempotence: Enabled
Acknowledgements: all

Separate benchmark topics were used to protect original data.

## Results

| Test | Compression | Linger ms | Messages | Seconds | Msg/sec | MiB | Savings |
|------|-------------|-----------|----------|---------|---------|-----|---------|
| A | None | 0 | 16689 | 1.490 | 11200.67 | 5.894 | 0% |
| B | LZ4 | 20 | 16689 | 1.579 | 10569.35 | 1.249 | 78.80% |
| C | ZSTD | 50 | 16689 | 1.308 | 12759.17 | 0.785 | 86.68% |

Total benchmark messages: 50067

## Partitioning

Transactions and CDC use account_no as the key.
Card transactions use card_no_hash.

Consistent keys route related events to the same partition
when partitioning configuration remains unchanged.

Null keys do not guarantee per-account partitioning.

## Delivery Guarantees

Idempotence protects against producer retry duplicates.

It does not prevent upstream applications from submitting
the same business transaction multiple times.

Business-level duplicates will be removed in the Silver layer
using txn_id.

## Findings

Test C achieved the highest observed throughput and
lowest Kafka log storage consumption.

Storage reduction compared with Test A: 86.68%.

## Limitations

- One run per configuration.
- Compression and linger were changed together.
- Execution time includes replay and Docker command overhead.
- Single broker does not demonstrate replicated fault tolerance.
- Storage measurement covers Kafka record logs.
- Message counts match, but payload equality was not verified.
- Original producer remains unchanged.

## Conclusion

All three benchmark message count checks passed.

ZSTD with linger.ms=50 was the best observed configuration
for this workload.

Status: Q2 practical completed.
