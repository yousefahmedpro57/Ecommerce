#!/usr/bin/env bash
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$PROJECT_DIR"

echo "[$(date -u '+%Y-%m-%dT%H:%M:%SZ')] Generating 50 new orders..."
curl -sf -X POST "http://localhost:8000/simulate/new-orders?n=50"

echo ""
echo "[$(date -u '+%Y-%m-%dT%H:%M:%SZ')] Triggering dag_00_master..."
docker compose exec -T airflow-scheduler airflow dags unpause dag_00_master >/dev/null 2>&1 || true
docker compose exec -T airflow-scheduler airflow dags trigger dag_00_master
echo "[$(date -u '+%Y-%m-%dT%H:%M:%SZ')] Done."
