# -*- coding: utf-8 -*-

import argparse
import logging
import os
import requests
import secrets
import pytz
from collections import defaultdict
from pathlib import Path
from pythonjsonlogger import jsonlogger
from time import sleep

from datetime import datetime, timedelta, timezone

import influx_writer
import oauth

FETCH_STATE_PATH = Path("/var/lib/solaredge_collector/fetch_state.json")

API_BASE = "https://monitoringapi.solaredge.com/v2"

# update this to your local timezone
SE_TIMEZONE = pytz.timezone("America/Denver")

IDB_TIMEZONE = pytz.utc
IDB_FMT = '%Y-%m-%dT%H:%M:%SZ'

# Confirmed from SolarEdge's own API reference (2026-11-06): meters/telemetry
# at QUARTER_HOUR resolution is capped at a 12-hour window per call; requests
# over that are rejected with 400. HOUR resolution's limit (24h) isn't
# independently confirmed for inverters/telemetry specifically, but it's the
# same device-telemetry endpoint family, so it's used as the same assumption
# here -- if that turns out wrong, the chunking below just produces more,
# smaller calls instead of failing.
METER_TELEMETRY_MAX_SPAN = timedelta(hours=12)
INVERTER_TELEMETRY_MAX_SPAN = timedelta(hours=24)

# Overlap applied to the incremental fetch window so a point that landed on
# SolarEdge's side a few seconds after our last successful "to" is never
# permanently missed. write_data() dedupes on its own high-water mark, so a
# few re-sent points are harmless.
FETCH_OVERLAP = timedelta(minutes=30)

# How often (wall-clock) to pull inverter diagnostics, status, and site
# alerts -- all secondary data the power widget doesn't need, kept off the
# main hourly meter cadence to stay well inside the Free tier's
# 2,000-credit/month budget. Budget as of 2026-11-09: ~1,440/month for the
# hourly meter+power poll, +~30/month each for inverter telemetry, inverter
# status, and site alerts (all once/day) ~= 1,530/month, ~23% headroom.
INVERTER_POLL_INTERVAL = timedelta(hours=24)


def chunk_windows(begin: datetime, end: datetime, max_span: timedelta):
    """Yields (chunk_begin, chunk_end) pairs no longer than max_span, covering
    [begin, end). Needed because V2's telemetry endpoints reject a request
    that spans more than their resolution's max window with a 400, rather
    than silently truncating it."""
    current = begin
    while current < end:
        chunk_end = min(current + max_span, end)
        yield current, chunk_end
        current = chunk_end

handler = logging.StreamHandler()
handler.setFormatter(jsonlogger.JsonFormatter('%(asctime)s %(name)s %(levelname)s %(message)s'))
logger = logging.getLogger(__name__)
logger.addHandler(handler)
logger.setLevel(logging.INFO)


class InfluxKeys:
    def __init__(self, measurement, field='value'):
        self.measurement = 'sensor__%s' % measurement
        self.tags = {
            'entity_id': 'solaredge_%s' % measurement,
            'domain': 'sensor',
        }
        self.field = field


# SelfConsumption has no Basic-tier V2 source (that per-destination breakdown
# is Advanced Monitoring, Business Pro/Enterprise only) -- dropped rather
# than approximated. See project memory for the V1->V2 migration background.
power_measurements_to_keys = dict(
    Production=InfluxKeys('power_production'),
    Consumption=InfluxKeys('power_consumption'),
    FeedIn=InfluxKeys('power_feedin'),
    Purchased=InfluxKeys('power_import'),
)

energy_measurements_to_keys = dict(
    Production=InfluxKeys('energy_production'),
    Consumption=InfluxKeys('energy_consumption'),
    FeedIn=InfluxKeys('energy_feedin'),
    Purchased=InfluxKeys('energy_import'),
)

# meters/telemetry's metric keys (e.g. "consumptionPower", "importEnergy")
# -- confirmed against a live response 2026-11-06. There's no "production"
# meter on this site (production only comes from /sites/{id}/power below),
# but the prefix is kept here in case a future site/account has one.
METRIC_PREFIX_TO_TYPE = {
    "production": "Production",
    "consumption": "Consumption",
    "import": "Purchased",
    "export": "FeedIn",
}

# How long each QUARTER_HOUR interval covers, for deriving energy (Wh) from
# a power (W) reading without a second API call.
QUARTER_HOUR_FRACTION = 0.25


def _is_valid_fetch_state(data) -> bool:
    return isinstance(data, dict)


def load_fetch_state(path: Path = FETCH_STATE_PATH) -> dict:
    """Atomic read with fallback to a backup copy if the primary file is missing or corrupt."""
    import json
    bak_path = path.with_suffix(path.suffix + ".bak")
    for candidate in (path, bak_path):
        if not candidate.exists():
            continue
        try:
            with open(candidate) as f:
                data = json.load(f)
        except (json.JSONDecodeError, OSError) as e:
            logger.error("Failed to read fetch state file", extra={"path": str(candidate), "error": str(e)})
            continue
        if _is_valid_fetch_state(data):
            return data
    return {}


def save_fetch_state_atomic(state: dict, path: Path = FETCH_STATE_PATH) -> None:
    import json
    import os
    import shutil
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    bak_path = path.with_suffix(path.suffix + ".bak")
    with open(tmp_path, "w") as f:
        json.dump(state, f)
        f.flush()
        os.fsync(f.fileno())
    if path.exists():
        shutil.copyfile(path, bak_path)
    os.replace(tmp_path, path)


def _iso(dt: datetime) -> str:
    """Full ISO 8601 with a UTC offset -- V2 returns 400 without one."""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.isoformat()


def _parse_v2_timestamp(raw: str) -> datetime:
    """V2 timestamps come back in the site's local time with a UTC offset
    already attached, unlike V1's bare 'YYYY-MM-DD HH:MM:SS'."""
    dt = datetime.fromisoformat(raw)
    if dt.tzinfo is None:
        dt = SE_TIMEZONE.localize(dt)
    return dt.astimezone(IDB_TIMEZONE)


def date_in_local_timezone(dt: datetime) -> datetime:
    return dt.astimezone(SE_TIMEZONE)


def _format_timestamp(dt: datetime, fmt: str) -> str:
    return dt.strftime(fmt)


def api_get(path: str, params: dict) -> dict:
    token = oauth.get_access_token()
    resp = requests.get(
        f"{API_BASE}{path}",
        params=params,
        headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
        timeout=30,
    )
    resp.raise_for_status()
    return resp.json()


def fetch_meters_telemetry(begin: datetime, end: datetime) -> dict:
    return api_get(f"/sites/{secrets.solaredge_site_id}/meters/telemetry", {
        "from": _iso(begin),
        "to": _iso(end),
        "resolution": "QUARTER_HOUR",
    })


def fetch_site_power(begin: datetime, end: datetime) -> dict:
    """Site-level production power. There's no per-meter "production" entry
    on every site (this one has none -- production comes straight from the
    inverter, not a CT meter), so this is a separate call from
    meters/telemetry rather than folded into it."""
    return api_get(f"/sites/{secrets.solaredge_site_id}/power", {
        "from": _iso(begin),
        "to": _iso(end),
        "resolution": "QUARTER_HOUR",
    })


def fetch_inverters_telemetry(begin: datetime, end: datetime) -> dict:
    # HOUR resolution is plenty for once-daily diagnostics, and (assuming the
    # same per-resolution window limits as meters/telemetry) buys a 24h
    # window per call instead of QUARTER_HOUR's confirmed 12h cap.
    return api_get(f"/sites/{secrets.solaredge_site_id}/inverters/telemetry", {
        "from": _iso(begin),
        "to": _iso(end),
        "resolution": "HOUR",
    })


def fetch_site_inverter_status(begin: datetime, end: datetime) -> dict:
    """powerLimit/operationMode/inverterMode/temperature -- confirmed Basic
    tier (spec's x-tagGroups lists "Inverter Status" under Basic Monitoring,
    unlike the Advanced-only Per Destination endpoints). Same response shape
    as inverters/telemetry (an "inverters" dict keyed by serial, each with
    {metric: {unit, values: [{timestamp, value}]}}), so it's parsed with
    parse_inverters_telemetry() too -- see the call site in main()."""
    return api_get(f"/sites/{secrets.solaredge_site_id}/inverters/status", {
        "from": _iso(begin),
        "to": _iso(end),
        "resolution": "HOUR",
    })


def fetch_site_alerts() -> list:
    """Currently-open alerts only (only-open defaults to true) -- a
    once-daily snapshot of site health, not a historical series, so unlike
    the telemetry calls this has no incremental fetch-state bookkeeping."""
    return api_get(f"/sites/{secrets.solaredge_site_id}/alerts", {
        "only-open": "true",
        "page": 1,
        "alerts-in-page": 100,
    })


def _parse_point_list(values: list) -> list:
    points = []
    for point in values:
        ts_str = point.get("timestamp") or point.get("date")
        val = point.get("value")
        if ts_str is None or val is None:
            continue
        try:
            ts = _parse_v2_timestamp(ts_str)
        except ValueError as e:
            logger.warning("Could not parse telemetry timestamp", extra={"raw": ts_str, "error": str(e)})
            continue
        points.append({"timestamp": ts, "value": val})
    return points


def parse_meters_telemetry(raw: dict, verbose: bool) -> dict:
    """Splits the bulk meters/telemetry response into per-meter-type point
    lists of {'timestamp': datetime, 'value': float}, for both power (W) and
    energy (Wh).

    Confirmed shape (2026-11-06, live response): "meters" is a dict keyed by
    device identifier -- a real serial number for an actual meter, or a
    literal "IMPORT"/"EXPORT" string for the grid connection -- not a list.
    Each entry holds metric buckets named like "consumptionPower" /
    "consumptionEnergy" / "importPower" / etc., each {"unit", "values": [...]}.
    This site has no "production*" entries at all (see fetch_site_power).
    """
    power_points = defaultdict(list)
    energy_points = defaultdict(list)

    meters = raw.get("meters")
    if not isinstance(meters, dict):
        logger.warning("Unrecognized meters/telemetry response shape", extra={"top_level_keys": list(raw.keys())})
        return {"power": power_points, "energy": energy_points}

    for device_id, metrics in meters.items():
        if not isinstance(metrics, dict):
            continue
        for metric_key, metric_data in metrics.items():
            lower = metric_key.lower()
            if lower.endswith("power"):
                kind, prefix = "power", lower[:-len("power")]
            elif lower.endswith("energy"):
                kind, prefix = "energy", lower[:-len("energy")]
            else:
                continue

            meter_type = METRIC_PREFIX_TO_TYPE.get(prefix)
            if meter_type is None:
                logger.warning("Unrecognized meter metric", extra={"device_id": device_id, "metric_key": metric_key})
                continue

            points = _parse_point_list(metric_data.get("values", []))
            (power_points if kind == "power" else energy_points)[meter_type].extend(points)

    return {"power": power_points, "energy": energy_points}


def parse_site_power(raw: dict) -> list:
    """/sites/{id}/power's shape: {period, unit, resolution, values: [...]}."""
    return _parse_point_list(raw.get("values", []))


def derive_energy_from_power(power_points: list) -> list:
    """Integrates a QUARTER_HOUR power series (W) into interval energy (Wh)
    without a second API call -- each sample covers QUARTER_HOUR_FRACTION
    hours."""
    return [
        {"timestamp": p["timestamp"], "value": p["value"] * QUARTER_HOUR_FRACTION}
        for p in power_points
    ]


# inverters/telemetry's metric keys -> InfluxDB field names. Confirmed
# against SolarEdge's OpenAPI spec and a live response (2026-11-06).
# temperature/operationMode/inverterMode/powerLimit are NOT part of this
# endpoint -- they live on the separate /sites/{id}/inverters/status
# endpoint, which this collector doesn't call (one more credit for data
# that's diagnostic-only; not worth it for a once-daily poll). dcVoltage,
# groundFaultResistance and raw per-phase (L1/L2/L3) fields have no V2
# equivalent at all (confirmed in the migration doc).
INVERTER_METRIC_TO_FIELD = {
    "power": "total_active_power_w",
    "energy": "total_energy_wh",
    "consumedAcPower": "consumed_ac_power_w",
    "consumedAcEnergy": "consumed_ac_energy_wh",
    "voltage": "ac_voltage_v",
    "current": "ac_current_a",
    "frequency": "ac_frequency_hz",
}

# inverters/status's metric keys -> InfluxDB field names. dcVoltage and
# groundFaultResistance (previously shown on the "Inverter Technical"
# dashboard panel) still have no V2 equivalent anywhere -- confirmed against
# this spec too, not just the earlier migration research -- so those two
# fields can't be restored.
STATUS_METRIC_TO_FIELD = {
    "powerLimit": "power_limit_pct",
    "operationMode": "operation_mode",
    "inverterMode": "inverter_mode",
    "temperature": "temperature_c",
}


def parse_inverters_telemetry(raw: dict, verbose: bool) -> dict:
    """Confirmed shape (OpenAPI spec + live response, 2026-11-06): "inverters"
    is a dict keyed by serial number, each holding metric sub-objects
    (power, energy, consumedAcPower, consumedAcEnergy, voltage, current,
    frequency), each {unit, values: [{timestamp, value}]} -- same per-point
    shape as meters/telemetry.

    Returns {serial: {metric_key: [{'timestamp', 'value'}, ...]}}.
    """
    inverters = raw.get("inverters")
    if not isinstance(inverters, dict):
        logger.warning("Unrecognized inverters/telemetry response shape", extra={"top_level_keys": list(raw.keys())})
        return {}

    out = {}
    for serial, metrics in inverters.items():
        if not isinstance(metrics, dict):
            continue
        out[serial] = {
            metric_key: _parse_point_list(metric_data.get("values", []))
            for metric_key, metric_data in metrics.items()
        }
    return out


def _post_influx_points(data_points: list, log_extra: dict):
    influx_writer.write_points(data_points, log_extra)


def parse_and_write_inverter_data(inverters: dict, verbose: bool, metric_to_field: dict = INVERTER_METRIC_TO_FIELD):
    data_points = []
    for serial, metrics in inverters.items():
        # Each metric is its own timestamp-aligned series; merge them back
        # into one InfluxDB point per (serial, timestamp).
        by_timestamp = defaultdict(dict)
        for metric_key, points in metrics.items():
            field_name = metric_to_field.get(metric_key)
            if field_name is None:
                continue
            for p in points:
                by_timestamp[p["timestamp"]][field_name] = p["value"]

        for ts, fields in by_timestamp.items():
            local_dt = date_in_local_timezone(ts)
            fields = dict(fields)
            fields['year'] = local_dt.year
            fields['month'] = local_dt.month

            dp = {
                'measurement': 'inverter_telemetry',
                'tags': {'serial_number': serial, 'domain': 'sensor'},
                'time': _format_timestamp(ts, IDB_FMT),
                'fields': fields,
            }
            if verbose:
                logger.debug("Inverter data point", extra={"data_point": dp})
            data_points.append(dp)

    _post_influx_points(data_points, {"measurement": "inverter_telemetry"})


def write_data(data, measurement, tags, field_name, verbose):
    data_points = []
    for d in data:
        local_dt = date_in_local_timezone(d['timestamp'])
        month, year = local_dt.month, local_dt.year

        measurement_tags = tags.copy()
        measurement_tags['year'] = year
        measurement_tags['month'] = month

        dp = {
            "measurement": measurement,
            "tags": measurement_tags,
            "time": _format_timestamp(d['timestamp'], IDB_FMT),
            "fields": {
                field_name: d['value']
            }
        }
        if verbose:
            logger.debug("Data point", extra={"data_point": dp})

        data_points.append(dp)

    _post_influx_points(data_points, {"measurement": measurement})


def write_alerts(alerts: list, verbose: bool):
    """One InfluxDB point per currently-open alert, timestamped at poll
    time (not firstTrigger/lastTrigger) since this is a daily snapshot of
    current state, not a historical event series -- an alert open for
    several days just gets one point per day, which is fine for a "what's
    open right now" table panel."""
    now_ts = _format_timestamp(datetime.now(timezone.utc), IDB_FMT)
    data_points = []
    for alert in alerts:
        component = alert.get("component") or {}
        dp = {
            "measurement": "solaredge_alerts",
            "tags": {
                "alert_id": str(alert.get("alertId")),
                "domain": "sensor",
            },
            "time": now_ts,
            "fields": {
                "type": alert.get("type", "unknown"),
                "impact": alert.get("impact", 0),
                "status": alert.get("status", "unknown"),
                "component_name": component.get("name", ""),
                "component_serial": component.get("serialNumber", ""),
                "error_codes": ",".join(alert.get("errorCodes") or []),
                "first_trigger": alert.get("firstTrigger", ""),
                "last_trigger": alert.get("lastTrigger", ""),
            },
        }
        if verbose:
            logger.debug("Alert data point", extra={"data_point": dp})
        data_points.append(dp)

    _post_influx_points(data_points, {"measurement": "solaredge_alerts"})


def main():
    parser = argparse.ArgumentParser(
        description='Pull data from the SolarEdge V2 API and store it into an InfluxDB database.')
    parser.add_argument("--begin", type=str, default=None,
                        help="Override the incremental fetch window's start (YYYY-MM-DD[ hh:mm:ss], UTC). "
                             "Normally unnecessary -- the last successful fetch is tracked automatically.")
    parser.add_argument("--end", type=str, default=None,
                        help="Override the incremental fetch window's end (YYYY-MM-DD[ hh:mm:ss], UTC).")
    parser.add_argument("-v", "--verbose", action='store_true', help="Verbose output")
    args = parser.parse_args()

    now = datetime.now(timezone.utc)
    end = datetime.strptime(args.end, '%Y-%m-%d %H:%M:%S').replace(tzinfo=timezone.utc) if args.end else now

    fetch_state = load_fetch_state()

    if args.begin:
        begin = datetime.strptime(args.begin, '%Y-%m-%d %H:%M:%S').replace(tzinfo=timezone.utc)
    elif fetch_state.get("meters_last_to"):
        begin = datetime.fromisoformat(fetch_state["meters_last_to"]) - FETCH_OVERLAP
    else:
        # First run ever (or state was lost): catch up a few days rather
        # than defaulting to V1's old 14-day window, which would blow the
        # V2 Free-tier credit budget on a single run.
        begin = now - timedelta(days=3)
        logger.info("No prior fetch state found; backfilling last 3 days")

    # V2's QUARTER_HOUR resolution is capped at a 12h window per call
    # (confirmed from SolarEdge's own OpenAPI spec), so a multi-day backfill
    # has to be split into chunks. Only advance meters_last_to past a chunk
    # that actually succeeded, so a failure partway through a backfill
    # retries that window next run instead of silently skipping it.
    for chunk_begin, chunk_end in chunk_windows(begin, end, METER_TELEMETRY_MAX_SPAN):
        try:
            parsed = parse_meters_telemetry(fetch_meters_telemetry(chunk_begin, chunk_end), args.verbose)
        except Exception as e:
            logger.error("Failed to fetch meters telemetry from SolarEdge API", extra={
                "begin": str(chunk_begin), "end": str(chunk_end), "error": str(e)
            })
            break

        try:
            site_power_points = parse_site_power(fetch_site_power(chunk_begin, chunk_end))
            parsed["power"]["Production"] = site_power_points
            parsed["energy"]["Production"] = derive_energy_from_power(site_power_points)
        except Exception as e:
            logger.error("Failed to fetch site power from SolarEdge API", extra={
                "begin": str(chunk_begin), "end": str(chunk_end), "error": str(e)
            })
            break

        for meter_type, points in parsed["power"].items():
            if meter_type not in power_measurements_to_keys:
                continue
            influx_data = power_measurements_to_keys[meter_type]
            write_data(points, influx_data.measurement, influx_data.tags, influx_data.field, args.verbose)

        for meter_type, points in parsed["energy"].items():
            if meter_type not in energy_measurements_to_keys:
                continue
            influx_data = energy_measurements_to_keys[meter_type]
            write_data(points, influx_data.measurement, influx_data.tags, influx_data.field, args.verbose)

        fetch_state["meters_last_to"] = chunk_end.isoformat()

    # Inverter diagnostics, inverter status, and site alerts: secondary data,
    # polled far less often to stay well inside the Free tier's monthly
    # credit budget.
    last_inverter_poll = fetch_state.get("inverters_last_polled_at")
    due_for_inverter_poll = (
        not last_inverter_poll
        or now - datetime.fromisoformat(last_inverter_poll) >= INVERTER_POLL_INTERVAL
    )
    if due_for_inverter_poll:
        inverter_begin = (
            datetime.fromisoformat(fetch_state["inverters_last_to"]) - FETCH_OVERLAP
            if fetch_state.get("inverters_last_to")
            else now - timedelta(days=1)
        )
        inverter_poll_succeeded = False
        for chunk_begin, chunk_end in chunk_windows(inverter_begin, end, INVERTER_TELEMETRY_MAX_SPAN):
            try:
                inverters = parse_inverters_telemetry(fetch_inverters_telemetry(chunk_begin, chunk_end), args.verbose)
                parse_and_write_inverter_data(inverters, args.verbose)
                logger.info("Wrote inverter telemetry", extra={"inverters": len(inverters)})
            except Exception as e:
                logger.error("Failed to fetch inverter telemetry from SolarEdge API", extra={
                    "begin": str(chunk_begin), "end": str(chunk_end), "error": str(e)
                })
                break
            fetch_state["inverters_last_to"] = chunk_end.isoformat()
            inverter_poll_succeeded = True

            # Status (temperature/powerLimit/operationMode/inverterMode) is
            # bonus data on top of telemetry -- a failure here shouldn't
            # break telemetry's own backfill loop above, so it's isolated in
            # its own try/except rather than sharing telemetry's `break`.
            try:
                status = parse_inverters_telemetry(fetch_site_inverter_status(chunk_begin, chunk_end), args.verbose)
                parse_and_write_inverter_data(status, args.verbose, STATUS_METRIC_TO_FIELD)
                logger.info("Wrote inverter status", extra={"inverters": len(status)})
            except Exception as e:
                logger.error("Failed to fetch inverter status from SolarEdge API", extra={
                    "begin": str(chunk_begin), "end": str(chunk_end), "error": str(e)
                })
        # Only record "polled" on success -- otherwise a failed attempt (e.g.
        # a transient 429) would wrongly suppress retrying for a full
        # INVERTER_POLL_INTERVAL, since due_for_inverter_poll checks this.
        if inverter_poll_succeeded:
            fetch_state["inverters_last_polled_at"] = now.isoformat()

        # Alerts are a "what's open right now" snapshot, not a historical
        # series -- no fetch-state bookkeeping, just one call per due poll.
        try:
            write_alerts(fetch_site_alerts(), args.verbose)
        except Exception as e:
            logger.error("Failed to fetch site alerts from SolarEdge API", extra={"error": str(e)})

    save_fetch_state_atomic(fetch_state)
    logger.info("SolarEdge data collection complete", extra={"begin": str(begin), "end": str(end)})


if __name__ == '__main__':
    main()
