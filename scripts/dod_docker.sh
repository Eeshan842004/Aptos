#!/usr/bin/env bash
# Full Definition-of-Done run on Docker Compose, including kill -9 of a replica.
#   1. docker compose up -d (db, mock payment, app1, app2)
#   2. start the harness acceptance run in the background
#   3. after KILL_AFTER seconds: SIGKILL app1; after REVIVE_AFTER more: start it again
#   4. the harness waits for the recovery window and checks every invariant
set -euo pipefail
cd "$(dirname "$0")/.."
KILL_AFTER=${KILL_AFTER:-8}
REVIVE_AFTER=${REVIVE_AFTER:-30}
# NO_BUILD=1 reuses already-built images

if [ -n "${NO_BUILD:-}" ]; then BUILD_FLAG=--no-build; else BUILD_FLAG=--build; fi
docker compose up -d "$BUILD_FLAG" --wait
docker compose --profile harness run --rm -d --name omni-dod harness \
  python -m harness.run_dod --out /srv/harness/out/dod_report_docker.json
echo "harness started; chaos in ${KILL_AFTER}s"
sleep "$KILL_AFTER"
docker compose kill -s SIGKILL app1
echo "$(date +%T) app1 killed with SIGKILL"
sleep "$REVIVE_AFTER"
docker compose start app1
echo "$(date +%T) app1 restarted"
docker logs -f omni-dod
