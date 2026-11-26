#!/bin/sh
# Creates the BharatBank topics. Safe to run again (--if-not-exists).
set -e
BS=kafka:9092
KT=/opt/kafka/bin/kafka-topics.sh

create() {   # name partitions [extra config]
  $KT --bootstrap-server $BS --create --if-not-exists --topic "$1" --partitions "$2" --replication-factor 1 $3
}

# Source systems (filled by producers/replay.py)
create bank.core.txn           6 "--config retention.ms=1209600000"
create bank.upi.switch         3
create bank.cards.auth         3
create bank.core.account_cdc   3
create bank.loans.emi_payments 1

# Live feeds (filled by producers/live.py)
create bank.cards.live_auth    3 "--config retention.ms=86400000"
create bank.upi.live           3 "--config retention.ms=86400000"

# Written by YOUR Spark jobs
create bank.dlq                1
create bank.alerts.fraud       3
create bank.alerts.upi_health  1
create bank.ref.account_latest 3 "--config cleanup.policy=compact"

echo "Topics:"
$KT --bootstrap-server $BS --list
