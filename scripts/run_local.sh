#!/usr/bin/env bash
set -euo pipefail

mkdir -p runtime
python -m uvicorn resilient_agents.worker.app:app --host 0.0.0.0 --port 8001 &
WORKER_PID=$!
python -m uvicorn resilient_agents.webhook.app:app --host 0.0.0.0 --port 8003 &
WEBHOOK_PID=$!
python -m uvicorn resilient_agents.coordinator.app:app --host 0.0.0.0 --port 8000 &
COORDINATOR_PID=$!
python -m uvicorn resilient_agents.frontend.app:app --host 0.0.0.0 --port 8080 &
FRONTEND_PID=$!

cleanup() {
  kill "$WORKER_PID" "$WEBHOOK_PID" "$COORDINATOR_PID" "$FRONTEND_PID" 2>/dev/null || true
}
trap cleanup EXIT

sleep 2
python scripts/demo_client.py
printf '\nDashboard: http://localhost:8080\n'
wait
