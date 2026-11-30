# SolarEdge + Grafana

A self-contained stack that pulls data from a SolarEdge inverter/meter via
SolarEdge's V2 API and shows it on a Grafana dashboard. Includes its own
InfluxDB and Grafana — no other services required.

## What's included

- `collector/` — polls the SolarEdge API hourly and writes production,
  consumption, import/export, and inverter telemetry straight to InfluxDB.
- InfluxDB 2 (data storage) and Grafana (dashboard), both provisioned
  automatically on first boot.
- A pre-built **Solar** dashboard: current power/energy, a running power
  timeseries, production/consumption breakdowns, year-over-year bar charts,
  top production days, and a self-sufficiency chart.

## 1. Create a SolarEdge OAuth app

Go to [developer.solaredge.com](https://developer.solaredge.com), create an
Application, and enable **Site Access**. You'll get a Client ID and Client
Secret, and you'll register a Redirect URI (any URL works — it doesn't need
to resolve to anything; `http://localhost/callback` is fine). Note your
Site ID too (visible in the SolarEdge monitoring portal URL).

## 2. Configure

```bash
cp .env.example .env
```

Fill in:
- `INFLUX_TOKEN` / `INFLUX_ADMIN_PASSWORD` / `GRAFANA_ADMIN_PASSWORD` — pick
  your own values; these just need to be set once and match between services
  (the compose file wires them up automatically).
- `SOLAREDGE_CLIENT_ID`, `SOLAREDGE_CLIENT_SECRET`, `SOLAREDGE_SITE_ID` — from
  step 1.

## 3. Start InfluxDB and Grafana

```bash
docker compose up -d influxdb influx-dbrp-init grafana
```

This creates the InfluxDB org/bucket and the InfluxDB-to-Grafana wiring.
Grafana is at `http://localhost:3000` (user `admin`, password from `.env`) —
the **Solar** dashboard is already there, just empty until the collector has
written some data.

## 4. One-time SolarEdge authorization

SolarEdge requires a human to approve access once; after that it refreshes
itself forever.

```bash
docker compose build solaredge-collector
docker compose run --rm solaredge-collector python3 bootstrap_oauth.py
```

It'll ask for the authorize URL (find a ready-made "Authorization" /
"Connect" link on your Application's page on developer.solaredge.com), your
redirect URI, and then the URL you land on after approving access in the
browser it opens. Paste that back and it's done.

## 5. Start the collector

```bash
docker compose up -d solaredge-collector
```

It polls hourly. On first run it backfills the last 3 days automatically.
Give it a few minutes, then refresh the Solar dashboard.

## Backfilling more history

To pull a specific date range (e.g. to backfill further than the automatic
3-day catch-up):

```bash
docker compose run --rm solaredge-collector python3 main.py \
  --begin "2026-01-01 00:00:00" --end "2026-02-01 00:00:00"
```

Times are UTC. This can be run repeatedly for different ranges; it's safe to
re-run over a range you've already fetched.

## Notes

- SolarEdge's free API tier has a monthly credit budget; the default hourly
  poll (plus a once-daily inverter/status/alerts poll) is designed to stay
  well under it. Don't lower `DELAY` in `collector/run.sh` without checking
  your plan's limits.
- The "Self-Sufficiency" and "Energy Flow" panels need a few full months of
  data to look meaningful; they'll be sparse at first.
