#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

start_demo_process consumer 'org.apache.kafka.tools.consumer.ConsoleConsumer' "$CONSUMER_GROUP" \
  kafka-console-consumer.sh --bootstrap-server "$BROKER" --topic "$TOPIC" --group "$CONSUMER_GROUP"
