#!/bin/sh
set -eu
cd "$(dirname "$0")/.."

if [ ! -f .env ]; then
    cp .env.example .env
    echo "[INFO] .env dibuat dari .env.example untuk verifikasi lokal."
fi

echo "=== 0. Validasi konfigurasi Docker Compose & startup stack ==="
docker compose config --quiet
docker compose up --build -d
docker compose ps

echo "=== 1. [FASE 1 - INGESTION ONLY] Uji MQTT -> Kafka -> MongoDB ==="
clean_sim=
audit=
cleanup() {
    if [ -n "$clean_sim" ]; then
        docker rm -f "$clean_sim" >/dev/null 2>&1 || true
    fi
    if [ -n "$audit" ]; then
        rm -f "$audit"
    fi
    docker compose start simulator >/dev/null 2>&1 || true
}
trap cleanup EXIT
# Jalankan probe bersih tanpa tabrakan dengan simulator default yang menyisipkan data kotor
docker compose stop simulator
clean_sim=$(docker compose run -d --no-deps \
    -e SIM_PROFILE=demo -e DIRTY_MISSING_PCT=0 -e DIRTY_OUT_OF_RANGE_PCT=0 -e DIRTY_FORMAT_PCT=0 \
    simulator python -m src.simulator)
docker compose run --rm -T --no-deps simulator python -m scripts.verify_phase1 live
docker rm -f "$clean_sim" >/dev/null
clean_sim=

audit=$(mktemp)
docker compose run --rm -T --no-deps -e SIM_PROFILE=demo -e DIRTY_MISSING_PCT=100 \
    -e DIRTY_OUT_OF_RANGE_PCT=100 -e DIRTY_FORMAT_PCT=100 simulator \
    python -m src.simulator --ticks 16 > "$audit"
docker compose run --rm -T --no-deps simulator python -m scripts.verify_phase1 audit < "$audit"
rm -f "$audit"
audit=
docker compose restart kafka-mongo-writer
docker compose start simulator
docker compose exec -T simulator python -m scripts.verify_phase1 retransmit

echo "=== 2. [PIPELINE PENUH] Uji Warehouse 7 Hari, Idempotensi ETL, Spark Streaming, Airflow Terjadwal, dan Flask ==="
docker compose exec -T airflow python -c "from airflow.models import DagBag; d = DagBag(include_examples=False).get_dag('pid2b_etl'); assert d is not None and str(d.schedule_interval) == '@hourly', f'DAG tidak terjadwal: {d}'; print('PASS [AIRFLOW] pid2b_etl terjadwal @hourly')"
docker compose exec -T airflow python -m scripts.verify_e2e warehouse
docker compose exec -T airflow python -m scripts.verify_e2e idempotency
docker compose exec -T dashboard python -m scripts.verify_e2e streaming
docker compose exec -T dashboard python -m scripts.verify_e2e flask
echo "=== SEMUA VERIFIKASI SELESAI ==="
