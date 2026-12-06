#!/usr/bin/env bash
# Demonstrates the early synthesis-seat return and two-order interleaving
# against a running stack (Docker Compose or examples/run_local.sh).
#
#   docker compose up --build        # terminal 1
#   ./examples/demo_early_release.sh # terminal 2
#
# The driver itself is stdlib-only Python and can also be run directly:
#   python3 examples/demo_early_release.py \
#       --booking http://127.0.0.1:9200 \
#       --syn     http://127.0.0.1:9101 \
#       --tim     http://127.0.0.1:9102
set -euo pipefail
cd "$(dirname "$0")/.."

BOOKING=${BOOKING:-http://127.0.0.1:9200}

echo "Waiting for booking service at $BOOKING (up to 120s) ..."
for _ in $(seq 1 120); do
  if curl -fsS "$BOOKING/healthz" >/dev/null 2>&1; then
    echo "booking service is healthy."
    break
  fi
  sleep 1
done

curl -fsS "$BOOKING/healthz" >/dev/null || {
  echo "booking service never became healthy at $BOOKING" >&2
  exit 1
}

exec python3 examples/demo_early_release.py \
  --booking "$BOOKING" \
  --syn "${SYN:-http://127.0.0.1:9101}" \
  --tim "${TIM:-http://127.0.0.1:9102}"
