"""Publish reviewed SQL definitions and resolve immutable versions from PostgreSQL."""

import argparse
import hashlib
import json
import os
import re
from dataclasses import asdict, dataclass
from pathlib import Path

import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb

from catalog import CATALOG, Metric


@dataclass(frozen=True)
class RegisteredMetric:
    metric_id: str
    version: int
    owner: str
    metric: Metric
    checksum: str


def physical_inputs(metric):
    if metric.engine == "quality":
        return [("s3", f"lakehouse/{metric.source}")]
    references = {
        f"{catalog}.{schema}.{table}"
        for catalog, schema, table in re.findall(r"\b(delta)\.(gold|silver|bronze)\.([a-z_][\w]*)\b", metric.source)
    }
    if metric.engine == "trino":
        return [("hive", table.removeprefix("delta.")) for table in sorted(references)]
    schema, platform = ("financial_rt", "doris") if metric.engine == "doris" else ("analytics", "postgres")
    tables = set(re.findall(rf"\b{schema}\.[a-z_][\w]*\b", metric.source))
    prefix = "analytics." if platform == "postgres" else ""
    return [(platform, prefix + table) for table in sorted(tables)]


def checksum(definition):
    return hashlib.sha256(json.dumps(definition, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def builtin(metric_id, metric):
    return RegisteredMetric(metric_id, 1, metric_id.split(".")[0] + "_analytics", metric, checksum(asdict(metric)))


def select_metrics(metric_id=None, version=None):
    dsn = os.getenv("METRIC_REGISTRY_DSN")
    if not dsn:
        return [builtin(key, metric) for key, metric in CATALOG.items()
                if (metric_id is None or metric_id == key) and version in (None, 1)]
    query = """SELECT d.metric_id, d.version, d.owner, d.definition_json, d.checksum
               FROM semantic.metric_definition d"""
    if version is None:
        query += " JOIN semantic.active_metric a USING (metric_id, version)"
    params = []
    if metric_id is not None:
        query += " WHERE d.metric_id = %s"
        params.append(metric_id)
        if version is not None:
            query += " AND d.version = %s"
            params.append(version)
    with psycopg.connect(dsn, connect_timeout=5, options="-c statement_timeout=5000") as db:
        rows = db.execute(query + " ORDER BY d.metric_id", params).fetchall()
    entries = []
    for key, number, owner, definition, digest in rows:
        if checksum(definition) != digest:
            raise ValueError(f"Integrity check failed for {key}@{number}")
        definition["dimensions"] = tuple(definition["dimensions"])
        entries.append(RegisteredMetric(key, number, owner, Metric(**definition), digest))
    return entries


def source_publications(metric_id, start, end):
    dsn = os.getenv("METRIC_REGISTRY_DSN")
    if not dsn:
        return {}
    with psycopg.connect(dsn, connect_timeout=5, options="-c statement_timeout=5000") as db:
        rows = db.execute("""
            SELECT business_date, source_version, published_at FROM semantic.source_publication
            WHERE metric_id = %s AND business_date BETWEEN %s AND %s
        """, (metric_id, start, end)).fetchall()
    return {day: (version, published_at) for day, version, published_at in rows}


def initialize(db, reader_password):
    db.execute("SELECT pg_advisory_xact_lock(917455210)")
    db.execute(Path(__file__).with_name("registry.sql").read_text(encoding="utf-8"))
    if not db.execute("SELECT 1 FROM pg_roles WHERE rolname = 'financial_metric_reader'").fetchone():
        db.execute("CREATE ROLE financial_metric_reader LOGIN")
    db.execute(sql.SQL("ALTER ROLE financial_metric_reader PASSWORD {}").format(sql.Literal(reader_password)))
    db.execute("GRANT USAGE ON SCHEMA semantic TO financial_metric_reader")
    db.execute("GRANT SELECT ON ALL TABLES IN SCHEMA semantic TO financial_metric_reader")
    if db.execute("SELECT 1 FROM pg_roles WHERE rolname = 'financial_publisher'").fetchone():
        db.execute("GRANT USAGE ON SCHEMA semantic TO financial_publisher")
        db.execute("GRANT SELECT, INSERT, UPDATE ON semantic.source_publication TO financial_publisher")
    for metric_id, metric in CATALOG.items():
        publish(db, builtin(metric_id, metric))
        db.execute("INSERT INTO semantic.active_metric VALUES (%s, 1) ON CONFLICT DO NOTHING", (metric_id,))


def publish(db, entry):
    key, version = entry.metric_id, entry.version
    if not re.fullmatch(r"(card|loan)\.[a-z][a-z0-9_]*", key) or version < 1 or not entry.owner.strip():
        raise ValueError("Invalid metric identity, version, or owner")
    metric = entry.metric
    if metric.engine not in {"trino", "doris", "loan", "quality"} or (
        (key.startswith("loan.")) != (metric.engine == "loan")
    ) or len(set(metric.dimensions)) != len(metric.dimensions) or any(
        not re.fullmatch(r"[a-z][a-z0-9_]*", field) for field in metric.dimensions
    ):
        raise ValueError("Invalid metric engine or dimensions")
    definition = asdict(metric)
    db.execute("""
        INSERT INTO semantic.metric_definition (metric_id, version, owner, definition_json, checksum)
        VALUES (%s, %s, %s, %s, %s) ON CONFLICT DO NOTHING
    """, (key, version, entry.owner, Jsonb(definition), entry.checksum))
    recorded = db.execute("""
        SELECT owner, checksum FROM semantic.metric_definition WHERE metric_id = %s AND version = %s
    """, (key, version)).fetchone()
    if recorded != (entry.owner, entry.checksum):
        raise ValueError(f"{key}@{version} is immutable. Publish a new version.")


def activate(db, metric_id, version):
    db.execute("SELECT pg_advisory_xact_lock(917455210)")
    changed = db.execute("""
        INSERT INTO semantic.active_metric AS active VALUES (%s, %s)
        ON CONFLICT (metric_id) DO UPDATE SET version = excluded.version
        WHERE active.version <> excluded.version RETURNING version
    """, (metric_id, version)).fetchone()
    if changed:
        db.execute("INSERT INTO semantic.metric_activation (metric_id, version) VALUES (%s, %s)", (metric_id, version))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="command", required=True)
    actions.add_parser("initialize")
    actions.add_parser("publish").add_argument("file", type=Path)
    activation = actions.add_parser("activate")
    activation.add_argument("metric_id")
    activation.add_argument("version", type=int)
    args = parser.parse_args()
    with psycopg.connect(os.environ["METRIC_REGISTRY_ADMIN_DSN"], connect_timeout=5) as db:
        if args.command == "initialize":
            initialize(db, os.environ["METRIC_REGISTRY_READER_PASSWORD"])
        elif args.command == "publish":
            record = json.loads(args.file.read_text(encoding="utf-8"))
            definition = record["definition"]
            publish(db, RegisteredMetric(record["metric_id"], record["version"], record["owner"],
                                         Metric(**definition), checksum(definition)))
        else:
            activate(db, args.metric_id, args.version)


if __name__ == "__main__":
    main()
