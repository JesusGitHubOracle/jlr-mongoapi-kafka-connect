#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

stop_demo_process consumer 'org.apache.kafka.tools.consumer.ConsoleConsumer' "$CONSUMER_GROUP"
