#!/bin/sh
set -e

BOOTSTRAP=kafka:29092
WEEK_MS=604800000
MONTH_MS=2592000000

create() {
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "$1" --partitions "$2" --replication-factor 1 --config retention.ms="$3"
}

create crypto_trades 2 "$WEEK_MS"
create crypto_prices 1 "$WEEK_MS"
create market_data   1 "$WEEK_MS"
create dlq           1 "$MONTH_MS"

echo "Topics:"
/opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --list
