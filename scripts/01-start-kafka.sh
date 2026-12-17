#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

if [[ ! -r "$SERVER_CONFIG" ]]; then
  printf 'Kafka broker config is not readable: %s\n' "$SERVER_CONFIG" >&2
  exit 1
fi

cd "$KAFKA_HOME"
start_demo_process kafka 'kafka.Kafka' "$SERVER_CONFIG" kafka-server-start.sh "$SERVER_CONFIG"
