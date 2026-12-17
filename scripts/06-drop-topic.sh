#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

if [[ "$#" -ne 1 || "${1:-}" != --yes ]]; then
  printf 'Deleting %s removes its records. Stop Connect first, then rerun with --yes.\n' "$TOPIC" >&2
  exit 1
fi

kafka_bin kafka-topics.sh --bootstrap-server "$BROKER" --delete --if-exists --topic 'mongo[.]orders[.]cdc'
