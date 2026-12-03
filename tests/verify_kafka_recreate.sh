#!/bin/sh
set -eu
cd "$(dirname "$0")/.."

project="pid2b-kafka-test-$(date +%s)-$$"

compose() {
    docker compose --project-name "$project" --env-file .env.example -f docker-compose.yml -f - "$@" <<'YAML'
services:
  kafka:
    ports: !reset []
  mongodb:
    ports: !reset []
  kafka-mongo-writer:
    volumes:
      - ./src:/app/src:ro
  simulator:
    volumes:
      - ./src:/app/src:ro
      - ./scripts:/app/scripts:ro
      - ./tests:/app/tests:ro
YAML
}

probe() {
    compose run --rm -T --no-deps simulator python -m tests.verify_kafka_storage "$1"
}

trap 'compose down --volumes' EXIT
compose up -d --wait --wait-timeout 90 --no-build --pull never kafka mongodb
probe seed
compose up -d --wait --wait-timeout 90 --no-build --pull never kafka-mongo-writer
probe initial
if [ "${1:-all}" != reuse ]; then
    compose restart kafka
    compose up -d --wait --wait-timeout 90 --no-build --pull never kafka
    probe retained
    before=$(compose ps -q kafka)
    compose up -d --force-recreate --wait --wait-timeout 90 --no-build --pull never kafka
    after=$(compose ps -q kafka)
    [ -n "$after" ] && [ "$before" != "$after" ]
    probe retained
fi
if [ "${1:-all}" != recreate ]; then
    probe reuse
fi
