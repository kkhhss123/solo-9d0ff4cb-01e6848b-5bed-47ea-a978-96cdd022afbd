#!/usr/bin/env bash
# Start/stop the local (non-Docker) origin + proxy processes.
set -u
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
export PYTHONPATH="$ROOT/pyuser/lib/python3.11/site-packages"
UV="$ROOT/pyuser/bin/uvicorn"
LOGDIR="$ROOT/runlogs"
mkdir -p "$LOGDIR"

action="${1:-status}"

list_pids() {
  # Match only the real uvicorn interpreter processes, never this shell.
  ps -eo pid=,args= | awk '/uvicorn app\.(origin|proxy)_server/ {print $1}'
}

case "$action" in
  start)
    setsid nohup "$UV" app.origin_server:app --host 127.0.0.1 --port 8080 \
      > "$LOGDIR/origin.log" 2>&1 < /dev/null &
    sleep 1
    UPSTREAM_BASE=http://127.0.0.1:8080 setsid nohup "$UV" \
      app.proxy_server:app --host 127.0.0.1 --port 8000 \
      > "$LOGDIR/proxy.log" 2>&1 < /dev/null &
    sleep 3
    curl -s http://127.0.0.1:8080/healthz && echo
    curl -s http://127.0.0.1:8000/healthz && echo
    ;;
  stop)
    for pid in $(list_pids); do kill -9 "$pid" 2>/dev/null && echo "killed $pid"; done
    ;;
  restart)
    "$0" stop
    sleep 1
    "$0" start
    ;;
  status)
    ps -eo pid=,args= | awk '/uvicorn app\.(origin|proxy)_server/ {print}'
    ;;
  *)
    echo "usage: $0 {start|stop|restart|status}" >&2
    exit 2
    ;;
esac
