#!/usr/bin/env bash
set -euo pipefail

create_topic() {
    local topic="$1"
    local partitions="$2"
    shift 2
    /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
        --create --if-not-exists --topic "$topic" --partitions "$partitions" \
        --replication-factor 1 "$@"
}

create_topic transactions 3
create_topic transactions.enriched 3
create_topic transactions.dlq 3
create_topic transactions.enrichment-state 1 --config cleanup.policy=compact
create_topic transactions.search.dlq 1
create_topic alerts 3
create_topic minibank.public.accounts 1 --config cleanup.policy=compact
