#!/bin/sh
set -eu

base_url=${BASE_URL:-http://127.0.0.1:8085}
body=$(curl -fsS --max-time 12 -X POST "$base_url/disposal-requests" \
    -H 'Content-Type: application/json' \
    -d '{"product_id":123456789,"warehouse_id":5,"reason":"damaged"}')
request_id=$(printf '%s\n' "$body" | sed -nE 's/.*"request_id":"([0-9a-f-]{36})".*/\1/p')
event_id=$(printf '%s\n' "$body" | sed -nE 's/.*"event_id":"([0-9a-f-]{36})".*/\1/p')
test -n "$request_id"
test -n "$event_id"

from_producer=$(docker compose exec -T producer-db psql -U vkr -d vkr -Atqc \
    "SELECT event_id, product_id, warehouse_id, reason FROM disposal_request WHERE id = '$request_id'")
test "$from_producer" = "$event_id|123456789|5|damaged"
for i in $(seq 1 30); do
    from_consumer=$(docker compose exec -T consumer-db psql -U vkr -d vkr -Atqc \
        "SELECT event_id, version, product_id, warehouse_id, reason FROM disposal_request_view WHERE request_id = '$request_id'")
    if [ "$from_consumer" = "$event_id|1|123456789|5|damaged" ]; then
        printf 'OK: request_id=%s event_id=%s found in both databases\n' "$request_id" "$event_id"
        exit 0
    fi
    sleep 1
done
printf 'Consumer did not persist request %s\n' "$request_id" >&2
exit 1

