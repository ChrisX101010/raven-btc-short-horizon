#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"

case "${1:-start}" in
  start)
    mkdir -p capture
    exec 9>capture/start.lock
    flock -n 9 || { echo 'Startup already in progress.'; exit 1; }
    if [[ -f capture/pid ]] && kill -0 "$(cat capture/pid)" 2>/dev/null &&
      ps -p "$(cat capture/pid)" -o args= | grep -Fq 'collector.capture run'; then
      echo "Capture already running (PID $(cat capture/pid))."
    else
      if [[ ! -x .venv/bin/python ]]; then
        /usr/bin/python3 -m venv .venv
      fi
      .venv/bin/python -m pip install --disable-pip-version-check -r requirements.txt
      nohup .venv/bin/python -m collector.capture run >>capture/collector.log 2>&1 </dev/null 9>&- &
      echo "$!" >capture/pid
    fi
    for attempt in {1..12}; do
      if .venv/bin/python -m collector.capture status >capture/start-status.txt; then
        cat capture/start-status.txt
        exit 0
      fi
      sleep 5
    done
    cat capture/start-status.txt
    tail -20 capture/collector.log
    exit 1
    ;;
  status) exec .venv/bin/python -m collector.capture status ;;
  *) echo "Usage: bash capture.sh [start|status]" >&2; exit 2 ;;
esac
