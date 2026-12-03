#!/bin/sh
set -eu
cd "$(dirname "$0")/.."

test_project="pid2b-startup-test-$(date +%s)-$$"

compose() {
    docker compose --project-name "$test_project" --env-file .env.example -f docker-compose.yml -f - "$@" <<'YAML'
services:
  mongodb:
    ports: !reset []
  mysql:
    ports: !reset []
    configs:
      - source: slow_mysql_init
        target: /docker-entrypoint-initdb.d/zz-test-delay.sql
  warehouse-init:
    volumes:
      - ./src:/app/src:ro
  airflow:
    ports: !reset []
  dashboard:
    ports: !reset []
    volumes:
      - ./src:/app/src:ro
      - ./scripts:/app/scripts:ro
configs:
  slow_mysql_init:
    content: 'SELECT SLEEP(18);'
YAML
}

cleanup() {
    if [ "$?" -ne 0 ]; then
        compose ps -a || true
        compose logs --tail 40 warehouse-init | sed -n '/OperationalError/p'
    fi
    compose down --volumes
}
trap cleanup EXIT

compose up -d --no-build --pull never --wait --wait-timeout 120 airflow dashboard
compose exec -T airflow python -c '
import json
import time
from urllib.error import URLError
from urllib.request import urlopen

for attempt in range(30):
    try:
        with urlopen("http://localhost:8080/health", timeout=2) as response:
            health = json.load(response)
        if health["metadatabase"]["status"] == health["scheduler"]["status"] == "healthy":
            print("PASS [AIRFLOW] Basis data dan scheduler sehat.")
            break
    except URLError:
        pass
    time.sleep(2)
else:
    raise SystemExit("Airflow belum siap setelah warehouse-init selesai")
'
compose exec -T airflow airflow dags list
compose exec -T dashboard python -c 'from scripts.verify_e2e import verify_master_and_warehouse, verify_flask_dashboard; verify_master_and_warehouse(10); verify_flask_dashboard()'
