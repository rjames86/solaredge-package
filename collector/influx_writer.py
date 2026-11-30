# -*- coding: utf-8 -*-
"""
Writes SolarEdge data points straight to InfluxDB 2, replacing the central
`api` service the original Dockge-stacks collector posted to. Points keep
the same shape main.py already builds them in:
    {"measurement": str, "tags": dict, "time": "<RFC3339 UTC>", "fields": dict}
"""

import logging
import os

from influxdb_client import InfluxDBClient, Point
from influxdb_client.client.write_api import SYNCHRONOUS
from pythonjsonlogger import jsonlogger

handler = logging.StreamHandler()
handler.setFormatter(jsonlogger.JsonFormatter('%(asctime)s %(name)s %(levelname)s %(message)s'))
logger = logging.getLogger(__name__)
logger.addHandler(handler)
logger.setLevel(logging.INFO)


def _to_point(data_point: dict) -> Point:
    point = Point(data_point["measurement"]).time(data_point["time"])
    for key, value in data_point["tags"].items():
        point = point.tag(key, value)
    for key, value in data_point["fields"].items():
        point = point.field(key, value)
    return point


def write_points(data_points: list, log_extra: dict = None) -> None:
    if not data_points:
        return

    log_extra = log_extra or {}
    points = [_to_point(dp) for dp in data_points]

    try:
        with InfluxDBClient(
            url=os.environ["INFLUX_URL"],
            token=os.environ["INFLUX_TOKEN"],
            org=os.environ["INFLUX_ORG"],
        ) as client:
            with client.write_api(write_options=SYNCHRONOUS) as write_api:
                write_api.write(bucket=os.environ["INFLUX_BUCKET"], record=points)
    except Exception as e:
        logger.error("Failed to write points to InfluxDB", extra={**log_extra, "count": len(points), "error": str(e)})
