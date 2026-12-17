#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

if [[ -z "${MONGODB_URI:-}" ]]; then
  printf 'Export MONGODB_URI before starting Kafka Connect.\n' >&2
  exit 1
fi

jar="$DEMO_ROOT/plugins/mongo-kafka-connect-3.1.3-all.jar"
if [[ ! -f "$jar" ]]; then
  printf 'Download the official connector JAR to %s (see README.md).\n' "$jar" >&2
  exit 1
fi

worker_config="$DEMO_ROOT/config/connect-standalone.properties"
source_config="$DEMO_ROOT/config/mongodb-source-orders.properties"
log_config="$DEMO_ROOT/config/connect-quiet-log4j2.xml"
required_configs=("$worker_config" "$source_config")
if [[ "${CONNECT_QUIET_LOGS:-1}" == 1 ]]; then
  required_configs+=("$log_config")
fi

for config in "${required_configs[@]}"; do
  if [[ ! -f "$config" || ! -r "$config" ]]; then
    printf 'Kafka Connect config is missing or unreadable: %s\n' "$config" >&2
    exit 1
  fi
done

cd "$DEMO_ROOT"
mkdir -p "$STATE_DIR"
export LOG_DIR="$STATE_DIR"
if [[ "${CONNECT_QUIET_LOGS:-1}" == 1 ]]; then
  export KAFKA_LOG4J_OPTS="-Dlog4j2.configurationFile=config/connect-quiet-log4j2.xml"
fi

kafka_bin connect-standalone.sh "$worker_config" "$source_config"
