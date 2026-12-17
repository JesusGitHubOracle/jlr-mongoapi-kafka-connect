#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

stop_demo_process kafka 'kafka.Kafka' "$SERVER_CONFIG"
