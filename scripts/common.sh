#!/usr/bin/env bash

DEMO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
KAFKA_HOME="${KAFKA_HOME:-$DEMO_ROOT/kafka_2.13-4.3.1}"
if [[ "$KAFKA_HOME" != /* ]]; then
  KAFKA_HOME="$PWD/$KAFKA_HOME"
fi
if [[ -d "$KAFKA_HOME" ]]; then
  KAFKA_HOME="$(cd "$KAFKA_HOME" && pwd -P)"
fi
BROKER=localhost:9092
TOPIC=mongo.orders.cdc
STATE_DIR="$DEMO_ROOT/.run"
SERVER_CONFIG="${KAFKA_SERVER_CONFIG:-}"
if [[ -z "$SERVER_CONFIG" && -f "$STATE_DIR/server-config.path" ]]; then
  IFS= read -r SERVER_CONFIG < "$STATE_DIR/server-config.path" || :
fi
SERVER_CONFIG="${SERVER_CONFIG:-$KAFKA_HOME/config/server.properties}"
if [[ "$SERVER_CONFIG" != /* ]]; then
  SERVER_CONFIG="$PWD/$SERVER_CONFIG"
fi
CONSUMER_GROUP="orders-demo-$(printf '%s' "$DEMO_ROOT" | cksum | awk '{print $1}')"

kafka_bin() {
  local script="$1"
  shift
  if [[ ! -x "$KAFKA_HOME/bin/$script" ]]; then
    printf 'Missing %s/bin/%s. Set KAFKA_HOME to your Kafka installation.\n' "$KAFKA_HOME" "$script" >&2
    return 1
  fi
  exec "$KAFKA_HOME/bin/$script" "$@"
}

process_matches() {
  local cmd
  cmd="$(ps -ww -p "$1" -o command= 2>/dev/null)" || return 1
  [[ "$cmd" == *"$2"* && "$cmd" == *"$3"* ]]
}

demo_lock() {
  local name="$1" lock="$STATE_DIR/$1.lock"
  mkdir -p "$STATE_DIR"
  if ! mkdir "$lock" 2>/dev/null; then
    printf 'Cannot acquire %s lock at %s. Another start or stop may be in progress.\n' "$name" "$lock" >&2
    return 1
  fi
  trap 'rmdir "$demo_process_lock"' EXIT
  demo_process_lock="$lock"
}

read_live_pid() {
  local file="$1"
  [[ -f "$file" ]] && read -r pid < "$file" &&
    [[ "$pid" =~ ^[1-9][0-9]*$ ]] && kill -0 "$pid" 2>/dev/null
}

start_demo_process() (
  local name="$1" class="$2" marker="$3" script="$4" pid='' attempt
  shift 4
  demo_lock "$name" || return 1
  if read_live_pid "$STATE_DIR/$name.pid"; then
    if process_matches "$pid" "$class" "$marker"; then
      printf '%s is already running (PID %s).\n' "$name" "$pid"
      return
    fi
    printf '%s PID %s is alive but cannot be verified. No process was started.\n' "$name" "$pid" >&2
    return 1
  fi

  kafka_bin "$script" "$@" </dev/null >"$STATE_DIR/$name.log" 2>&1 &
  pid=$!
  printf '%s\n' "$pid" > "$STATE_DIR/$name.pid"
  for ((attempt = 0; attempt < 50; attempt++)); do
    if ! kill -0 "$pid" 2>/dev/null; then
      rm -f "$STATE_DIR/$name.pid"
      printf '%s exited during startup. Check %s/%s.log\n' "$name" "$STATE_DIR" "$name" >&2
      return 1
    fi
    if process_matches "$pid" "$class" "$marker"; then
      printf '%s launched (PID %s). Check %s/%s.log for readiness.\n' "$name" "$pid" "$STATE_DIR" "$name"
      return
    fi
    sleep 0.1
  done
  printf '%s is still starting or could not be verified (PID %s). PID file retained.\n' "$name" "$pid" >&2
  return 1
)

stop_demo_process() (
  local name="$1" class="$2" marker="$3" pid='' attempt
  demo_lock "$name" || return 1
  if ! read_live_pid "$STATE_DIR/$name.pid"; then
    rm -f "$STATE_DIR/$name.pid"
    printf 'No running %s found for this checkout.\n' "$name"
    return
  fi
  if ! process_matches "$pid" "$class" "$marker"; then
    printf '%s PID %s is alive but cannot be verified. No signal was sent.\n' "$name" "$pid" >&2
    return 1
  fi
  kill -TERM "$pid"
  for ((attempt = 0; attempt < 50; attempt++)); do
    if ! kill -0 "$pid" 2>/dev/null || [[ "$(ps -p "$pid" -o stat= 2>/dev/null)" == Z* ]]; then
      rm -f "$STATE_DIR/$name.pid"
      printf '%s stopped (PID %s).\n' "$name" "$pid"
      return
    fi
    sleep 0.1
  done
  printf '%s is still stopping (PID %s). PID file retained.\n' "$name" "$pid" >&2
  return 1
)
