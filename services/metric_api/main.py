"""Authenticated, allowlisted queries over the card and loan metric catalog."""

from runtime import authorized as authorize, cache_key, cached
import json
import logging
import os
import re
import time
from contextlib import closing
from datetime import date
from decimal import Decimal
from typing import Annotated

import psycopg
import pymysql
import trino
from fastapi import FastAPI, Header, HTTPException, Query, Response
from prometheus_client import CONTENT_TYPE_LATEST, Histogram, generate_latest
from pydantic import BaseModel, ConfigDict, Field

from publication import plan
from catalog import query
from registry import physical_inputs, select_metrics, source_publications

log = logging.getLogger(__name__)
app = FastAPI(title="Financial Metrics", version="1")
REQUEST_LATENCY = Histogram("financial_metric_http_seconds", "Metric query latency", ["status"])


@app.middleware("http")
async def timed_requests(request, call_next):
    start = time.monotonic()
    status = 500
    try:
        response = await call_next(request)
        status = response.status_code
        return response
    finally:
        if request.url.path.startswith("/v1/metrics"):
            REQUEST_LATENCY.labels(str(status)).observe(time.monotonic() - start)


@app.get("/metrics", include_in_schema=False)
def telemetry():
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


class MetricQuery(BaseModel):
    model_config = ConfigDict(extra="forbid")
    metric_id: str
    version: int | None = Field(default=None, ge=1)
    start: date
    end: date
    as_of: date | None = None
    currency: str | None = Field(default=None, max_length=3)
    dimensions: list[str] = Field(default_factory=list, max_length=8)
    filters: dict[str, str | int | bool] = Field(default_factory=dict, max_length=8)
    allow_provisional: bool = False
    source_versions: dict[str, Annotated[int, Field(ge=0)]] = Field(default_factory=dict, max_length=16)


def quality_points(prefix, start, end):
    import boto3

    client = boto3.client("s3", endpoint_url=os.getenv("QUALITY_S3_ENDPOINT", "http://seaweedfs:8333"),
                          region_name="us-east-1")
    points = []
    for page in client.get_paginator("list_objects_v2").paginate(Bucket="lakehouse", Prefix=f"{prefix}/ds="):
        for item in page.get("Contents", []):
            key = item["Key"]
            if not key.endswith("/results.json"):
                continue
            day = date.fromisoformat(key.split("/ds=", 1)[1].split("/", 1)[0])
            if not start <= day <= end:
                continue
            result = client.get_object(Bucket="lakehouse", Key=key)
            with closing(result["Body"]) as body:
                results = json.load(body)["results"]
            points.append({"business_date": day, "numerator": sum(bool(row["success"]) for row in results),
                           "denominator": len(results), "source_version": result.get("ETag")})
    return points


def connection(engine):
    if engine == "trino":
        return trino.dbapi.connect(host=os.getenv("TRINO_HOST", "trino"), port=int(os.getenv("TRINO_PORT", "8080")),
                                  user="financial_metrics", request_timeout=30)
    if engine == "doris":
        return pymysql.connect(host=os.getenv("DORIS_HOST", "doris"), port=int(os.getenv("DORIS_PORT", "9030")),
                               user="financial_reader",
                               password=os.environ["DORIS_READER_PASSWORD"], connect_timeout=5, read_timeout=30)
    return psycopg.connect(os.environ["LOAN_READ_DSN"], connect_timeout=5, options="-c statement_timeout=30000")


def pin_delta_query(cursor, statement, metric, requested):
    versions = {}
    for _, table in physical_inputs(metric):
        schema, name = table.split(".")
        qualified = f"delta.{table}"
        if requested:
            versions[qualified] = requested[qualified]
        else:
            cursor.execute(f'SELECT max(version) FROM delta.{schema}."{name}$history"')
            version = cursor.fetchone()[0]
            if version is None:
                raise ValueError(f"No committed Delta version for {table}")
            versions[qualified] = int(version)
    if not versions:
        return statement, versions
    reference = re.compile(r"\b(" + "|".join(re.escape(table) for table in versions) + r")\b")
    return reference.sub(lambda match: f"{match[0]} FOR VERSION AS OF {versions[match[0]]}", statement), versions


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/v1/metrics")
def catalog(authorization: str | None = Header(None)):
    if not any(authorize(authorization, domain) for domain in ("card", "loan")):
        raise HTTPException(401, "Metric token required")
    try:
        return [{"id": entry.metric_id, "version": entry.version, "unit": entry.metric.unit,
                 "dimensions": entry.metric.dimensions, "owner": entry.owner, "definition_hash": entry.checksum,
                 "inputs": physical_inputs(entry.metric)}
                for entry in select_metrics() if authorize(authorization, entry.metric_id.split(".")[0])]
    except (psycopg.Error, ValueError) as err:
        raise HTTPException(503, "Metric registry unavailable") from err


@app.post("/v1/metrics/query")
def execute_query(request: MetricQuery, authorization: str | None = Header(None)):
    return execute_metric(request, authorization)


@app.get("/v1/metrics/{metric_id}")
def execute(metric_id: str, start: date, end: date, dimension: str | None = None, as_of: date | None = None,
            currency: str | None = Query(default=None, max_length=3), authorization: str | None = Header(None),
            allow_provisional: bool = False, version: int | None = Query(default=None, ge=1)):
    return execute_metric(MetricQuery(metric_id=metric_id, start=start, end=end, as_of=as_of,
                                      currency=currency, version=version, allow_provisional=allow_provisional), authorization, dimension=dimension)


def execute_metric(request, authorization, dimension=None):
    metric_id, start, end = request.metric_id, request.start, request.end
    as_of, currency = request.as_of, request.currency
    domain = metric_id.split(".")[0]
    if domain not in ("card", "loan"):
        raise HTTPException(404, "Unknown metric")
    if not authorize(authorization, domain):
        raise HTTPException(403, "Metric access denied")
    try:
        entries = select_metrics(metric_id, request.version)
    except (psycopg.Error, ValueError) as err:
        raise HTTPException(503, "Metric registry unavailable") from err
    if not entries:
        raise HTTPException(404, "Unknown metric or version")
    entry = entries[0]
    metric = entry.metric
    inputs = {f"delta.{table}" for _, table in physical_inputs(metric)} if metric.engine == "trino" else set()
    if request.source_versions and set(request.source_versions) != inputs:
        raise HTTPException(422, "Replay requires the complete registered Delta source-version set")
    tenant, source = os.getenv("LOAN_TENANT_ID"), os.getenv("LOAN_SOURCE_ID")
    def build(first, last):
        return query(metric_id, first, last, dimension, as_of, (tenant, source) if tenant and source else None,
                     currency, definition=metric, dimensions=request.dimensions, filters_by_dimension=request.filters)

    try:
        original = build(start, end)
    except ValueError as err:
        raise HTTPException(422, str(err)) from err
    try:
        publications = source_publications(metric_id, start, end) if metric.engine == "trino" else {}
        key = None
        if metric.engine == "quality":
            points = quality_points(metric.source, start, end)
        else:
            ranges = [(start, end, {})]
            if metric.engine == "trino":
                try:
                    ranges = plan(start, end, inputs, publications, request.source_versions, request.allow_provisional)
                except ValueError as err:
                    raise HTTPException(409, str(err)) from err
                key = cache_key(entry, request, dimension, publications)
                hit = cached(key)
                if hit is not None:
                    return hit
            points = []
            with closing(connection(metric.engine)) as backend:
                for first, last, versions in ranges:
                    sql, args = original if (first, last) == (start, end) else build(first, last)
                    with closing(backend.cursor()) as cursor:
                        if metric.engine == "trino":
                            sql, versions = pin_delta_query(cursor, sql, metric, versions)
                        cursor.execute(sql, args)
                        headers = [field[0] for field in cursor.description]
                        for row in cursor.fetchmany(10001 - len(points)):
                            points.append(dict(zip(headers, row), source_version=versions or None))
                    if len(points) > 10000:
                        break
    except HTTPException:
        raise
    except Exception as err:
        log.warning("Backend query failed for %s (%s)", metric_id, type(err).__name__)
        raise HTTPException(503, "Metric backend unavailable") from err
    if len(points) > 10000:
        raise HTTPException(422, "Result exceeds 10000 rows. Query a shorter period.")
    for point in points:
        numerator, denominator = point["numerator"], point.get("denominator")
        value = numerator if metric.denominator is None else None
        if metric.denominator is not None and denominator not in (None, 0) and numerator is not None:
            value = Decimal(str(numerator)) / Decimal(str(denominator))
        point["value"] = value
        publication = publications.get(point["business_date"])
        source_versions = point.get("source_version")
        if loaded_at := point.pop("source_loaded_at", None):
            point["source_version"] = {metric.source: loaded_at.isoformat()}
        published = bool(publication and source_versions and json.loads(publication[0]) == source_versions)
        point["published_at"] = publication[1] if published else None
        point["is_provisional"] = not published
        point["null_reason"] = ("missing_numerator" if numerator is None else "zero_denominator" if denominator == 0
                                else "missing_denominator") if value is None else None
        for field, item in point.items():
            if isinstance(item, Decimal):
                point[field] = str(item)
    result = {"id": metric_id, "version": entry.version, "unit": metric.unit, "as_of": as_of, "currency": currency,
            "definition_hash": entry.checksum, "grain": ["business_date", *([dimension] if dimension else request.dimensions)],
            "points": points}
    if key:
        from fastapi.encoders import jsonable_encoder
        cached(key, jsonable_encoder(result))
    return result
