#!/bin/sh
set -e

# Grafana's InfluxQL queries (what the "Solar" dashboard uses) address
# InfluxDB 2 through its v1-compatibility API, which needs an explicit
# database/retention-policy mapping onto the real bucket. This runs once
# after InfluxDB is up and exits; nothing else depends on it finishing
# before InfluxDB or the collector can start.
BUCKET_ID=$(influx bucket list --org "$INFLUX_ORG" --token "$INFLUX_TOKEN" --host "$INFLUX_URL" --hide-headers | awk -v b="$INFLUX_BUCKET" '$2==b {print $1}')

influx v1 dbrp create \
    --org "$INFLUX_ORG" \
    --token "$INFLUX_TOKEN" \
    --host "$INFLUX_URL" \
    --bucket-id "$BUCKET_ID" \
    --db "$INFLUX_BUCKET" \
    --rp default \
    --default
