#!/usr/bin/env bash
#
# Renders the shipped Grafana dashboard and the Prometheus alert list to PNG.
#
# Proving the metrics matters more than proving /health: /health is a liveness
# probe, while the Grafana dashboard and alert rules in artio-dr-deploy/ are what
# a DR team actually watches. Both are mounted here unmodified, so a blank panel
# is a real defect in a shipped asset rather than a harness artifact — which is
# how the dashboard's unprovisionable __inputs block was found.
set -uo pipefail

OUT=${1:-./screenshots}
RANGE=${RANGE:-now-30m}
# Tall enough for every panel; a short viewport silently crops the last row.
HEIGHT=${HEIGHT:-1600}
mkdir -p "$OUT"

echo "==> Grafana dashboard"
curl -s -m 180 -o "$OUT/grafana-overview.png" -w "    HTTP=%{http_code} bytes=%{size_download}\n" \
  "http://localhost:3001/render/d/artio-dr-overview/artio-dr-overview?orgId=1&from=${RANGE}&to=now&width=1500&height=${HEIGHT}&kiosk&theme=light"

echo "==> Prometheus alert rules"
# grafana-image-renderer is a generic Puppeteer service, so it can render the
# Prometheus SPA too; "-" is the image's default auth token.
docker exec artio-test-grafana curl -s -m 120 -H "X-Auth-Token: -" -o /tmp/alerts.png \
  -w "    HTTP=%{http_code} bytes=%{size_download}\n" \
  "http://renderer:8081/render?url=http%3A%2F%2Fprometheus%3A9090%2Falerts&width=1400&height=1400&deviceScaleFactor=1&renderKey=x&domain=prometheus&timeout=60"
docker cp artio-test-grafana:/tmp/alerts.png "$OUT/prometheus-alerts.png" >/dev/null 2>&1

echo "==> written to $OUT"
ls -la "$OUT"
