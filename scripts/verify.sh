#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
docker compose config --quiet
docker compose up --build -d
docker compose ps
docker compose exec -T simulator python -m scripts.verify_phase1 live
audit=$(mktemp)
trap 'rm -f "$audit"' EXIT
docker compose run --rm -T --no-deps -e SIM_PROFILE=demo -e DIRTY_MISSING_PCT=100 \
    -e DIRTY_OUT_OF_RANGE_PCT=100 -e DIRTY_FORMAT_PCT=100 simulator \
    python -m src.simulator --ticks 16 > "$audit"
docker compose exec -T simulator python -m scripts.verify_phase1 audit < "$audit"
docker compose restart kafka-mongo-writer
docker compose exec -T simulator python -m scripts.verify_phase1 retransmit
