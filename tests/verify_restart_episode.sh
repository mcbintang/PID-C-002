#!/bin/sh
set -eu
case "${COMPOSE_PROJECT_NAME:-}" in pid002-tdd-*|pid2b-recovery-test-*) ;; *) echo "Use a dedicated recovery test project"; exit 2;; esac
topic=$(docker compose exec -T spark-streaming printenv KAFKA_TOPIC)
[ "$topic" = pid2b-recovery-fixture ] || { echo "Set Spark KAFKA_TOPIC to pid2b-recovery-fixture"; exit 2; }
epoch=$(( $(date +%s) / 60 * 60 ))
probe() { docker compose exec -T dashboard python -m tests.verify_restart_episode "$1" "$epoch"; }
probe before
docker compose stop spark-streaming
probe expire
docker compose up -d --no-deps --force-recreate spark-streaming
probe after
probe recovered

