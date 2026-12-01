#!/usr/bin/env bash
# Demonstrates per-namespace subscription adjustment on one consumer while the
# other keeps the default all-namespace scope. Requires the Compose topology
# from `docker compose up --build -d` (or set the *_URL overrides).
set -euo pipefail

producer=${PRODUCER_URL:-http://127.0.0.1:18080}
east=${EAST_URL:-http://127.0.0.1:18090}
west=${WEST_URL:-http://127.0.0.1:18100}

json_put() { curl -fsS -X PUT -H 'Content-Type: application/json' --data "$3" "$1$2"; }
json_post() { curl -fsS -X POST -H 'Content-Type: application/json' --data "$3" "$1$2"; }

json_put "$producer" /v1/peers/consumer-east '{"base_url":"http://consumer-east:8080","priority":100}'
json_put "$producer" /v1/peers/consumer-west '{"base_url":"http://consumer-west:8080","priority":100}'

# consumer-east narrows its scope before any export arrives.
json_put "$east" /v1/subscription '{"mode":"explicit","namespaces":["team-a"]}'

register() { # uid namespace name
  json_post "$producer" /v1/services "{\"uid\":\"$1\",\"namespace\":\"$2\",\"name\":\"$3\",\"generation\":1,\"ports\":[{\"name\":\"http\",\"protocol\":\"http\",\"port\":80,\"target_port\":18081}],\"endpoints\":[{\"uid\":\"$1-ep\",\"host\":\"fixture-east\",\"instance_generation\":1}]}"
}
register svc-alpha team-a alpha
register svc-beta  team-b beta

for uid in svc-alpha svc-beta; do
  json_post "$producer" /v1/exports/$uid '{"peers":["consumer-east","consumer-west"]}'
done
json_post "$producer" /v1/exchange/sync/consumer-east '{}'
json_post "$producer" /v1/exchange/sync/consumer-west '{}'

echo '--- east projects only team-a; its stream still acknowledged every sequence ---'
curl -fsS "$east/v1/imports"
curl -fsS "$east/v1/state"
echo '--- west kept the default scope and projects both namespaces ---'
curl -fsS "$west/v1/imports"

echo '--- east widens: durable team-b view backfills, original scope is untouched ---'
json_put "$east" /v1/subscription '{"mode":"explicit","namespaces":["team-a","team-b"]}'
curl -fsS "$east/v1/imports/team-b/beta"

echo '--- east narrows again: projection and probe targets disappear, backlog stays durable ---'
json_put "$east" /v1/subscription '{"mode":"explicit","namespaces":["team-b"]}'
curl -fsS "$east/v1/audit"
