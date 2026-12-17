#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

kafka_bin kafka-topics.sh --bootstrap-server "$BROKER" --create --if-not-exists --topic "$TOPIC"
