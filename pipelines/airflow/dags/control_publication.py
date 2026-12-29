"""Record quality-gated Airflow publications in the shared control database."""

import hashlib
import json
import os
import re
from contextlib import closing


DELTA_TABLES = {
    "lakehouse://clearing": ("gold.synthetic_clearing",),
    "lakehouse://loan-snapshot": ("gold.loan_snapshot",),
    "lakehouse://silver": ("silver.stg_transactions", "silver.stg_customers"),
    "lakehouse://gold": ("gold.fact_transaction", "gold.dim_customer", "gold.dim_card", "gold.dim_merchant",
                        "gold.label_transaction", "gold.dim_date", "gold.dim_account", "gold.fact_dispute",
                        "gold.agg_card_activity_day", "gold.agg_merchant_trade_day"),
    "lakehouse://features": ("gold.feat_card_txn_stats_daily",),
    "lakehouse://card-authorization-facts": ("gold.fact_authorization", "silver.stg_app_events"),
    "lakehouse://card-risk-facts": ("gold.fact_risk_decision", "gold.fact_fraud_alert"),
    "financial://card/metrics/v1": ("gold.fact_transaction", "gold.fact_authorization",
                                     "gold.bridge_authorization_transaction", "gold.settlement_review"),
}
SETTLEMENT_METRICS = {
    "card.settled_count": ("delta.gold.fact_transaction",),
    "card.settled_amount": ("delta.gold.fact_transaction",),
    "card.active_settled_cards": ("delta.gold.fact_transaction",),
    "card.mature_fraud_rate": ("delta.gold.fact_transaction", "delta.gold.label_transaction"),
    "card.mature_fraud_amount": ("delta.gold.fact_transaction", "delta.gold.label_transaction"),
}


def protected_customer_version():
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    prefix = "silver/stg_customers/_delta_log/"
    keys = S3Hook(aws_conn_id="lakehouse_s3").list_keys(bucket_name="lakehouse", prefix=prefix) or []
    commits = (re.fullmatch(r"([0-9]{20})\.json", key.removeprefix(prefix)) for key in keys)
    return max((int(commit[1]) for commit in commits if commit), default=None)


def delta_versions(dataset):
    versions = {}
    import trino

    with (closing(trino.dbapi.connect(host="trino", port=8080, user="financial_metrics",
                                      request_timeout=30)) as connection,
          closing(connection.cursor()) as cursor):
        tables = DELTA_TABLES[dataset]
        if dataset == "lakehouse://gold":
            tables += DELTA_TABLES["lakehouse://silver"]
        for name in tables:
            if name == "silver.stg_customers":
                version = protected_customer_version()
            else:
                schema, table = name.split(".")
                cursor.execute(f'SELECT max(version) FROM delta.{schema}."{table}$history"')
                version = cursor.fetchone()[0]
            if version is None:
                raise RuntimeError(f"Missing committed Delta version for {name}")
            versions[f"delta.{name}"] = version
    return versions


def verify_checked(dataset, versions, checked):
    if dataset in ("lakehouse://gold", "lakehouse://silver", "lakehouse://features"):
        if not checked or versions != checked:
            raise RuntimeError("Delta inputs changed during validation. Rerun the quality gate.")


def release_token(run_id, checked):
    if not checked:
        raise ValueError("Physical snapshots require control publication")
    payload = json.dumps([run_id, checked], sort_keys=True)
    return hashlib.sha256(payload.encode()).hexdigest()


def verify_stage(s3, run_id, versions, token):
    if token != release_token(run_id, versions):
        raise ValueError("Stale stage token")
    expected = {"delta." + name for layer in ("silver", "gold") for name in DELTA_TABLES["lakehouse://" + layer]}
    if set(versions) != expected:
        raise ValueError("Incomplete DP2 snapshot")
    for name in sorted(expected):
        table = name.removeprefix("delta.").replace(".", "/")
        key = f"_releases/{token}/{table}/_delta_log/00000000000000000000.json"
        if not s3.check_for_key(key, "lakehouse"):
            raise RuntimeError(f"Missing staged Delta commit for {name}")


def promote_snapshot(cursor, day, run_id, versions, token):
    if token != release_token(run_id, versions):
        raise ValueError("Staged version set differs from release")
    path = "s3a://lakehouse/_releases/" + token
    cursor.execute("""
        INSERT INTO control.snapshot_release (business_date, native_run_id, root_uri, versions)
        VALUES (%s,%s,%s,%s::jsonb) ON CONFLICT (business_date, native_run_id) DO NOTHING
    """, (day, run_id, path, json.dumps(versions)))
    cursor.execute("""SELECT root_uri,versions FROM control.snapshot_release
                      WHERE business_date=%s AND native_run_id=%s""", (day, run_id))
    if cursor.fetchone() != (path, versions):
        raise RuntimeError("Release id already points at another snapshot")


def record_publication(dataset, day, release, dag_run, *, bronze_commit=None, checked=None, staged=None):
    dsn = os.getenv("CONTROL_PUBLISH_DSN")
    if os.getenv("CONTROL_PUBLICATION_ENABLED", "false").lower() != "true" or dag_run is None:
        if dataset.rstrip("/") == "lakehouse://gold" and os.getenv("DP2_PHYSICAL_RELEASE", "false").lower() == "true":
            raise RuntimeError("Physical release requires control publication and an Airflow run")
        return {}
    if not dsn:
        raise RuntimeError("Control publication is enabled but its database connection is unconfigured")
    dataset = dataset.rstrip("/")
    import psycopg2
    from psycopg2.extras import Json

    versions = {}
    if dataset == "lakehouse://bronze":
        if not bronze_commit:
            raise RuntimeError("Missing lakeFS main commit for Bronze")
        versions["lakefs.bronze.main"] = bronze_commit
    elif dataset in DELTA_TABLES:
        versions = delta_versions(dataset)
        verify_checked(dataset, versions, checked)
        if dataset == "lakehouse://gold" and os.getenv("DP2_PHYSICAL_RELEASE", "false").lower() == "true":
            from airflow.providers.amazon.aws.hooks.s3 import S3Hook
            verify_stage(S3Hook(aws_conn_id="lakehouse_s3"), dag_run.run_id, versions, staged)
    elif dataset == "postgres://loan-warehouse/analytics/analytics/marts":
        loan_dsn = os.environ["LOAN_READ_DSN"]
        with (closing(psycopg2.connect(loan_dsn, connect_timeout=5,
                                      options="-c statement_timeout=10000")) as source_db,
              source_db.cursor() as source_cursor):
            for mart in ("mart_portfolio_health", "mart_delinquency_par", "mart_repayment_behavior"):
                source_cursor.execute(f"SELECT max(dbt_loaded_at) FROM analytics.{mart}")
                last_load = source_cursor.fetchone()[0]
                if last_load is None:
                    raise RuntimeError(f"No load timestamp for loan mart {mart}")
                versions[f"analytics.{mart}"] = last_load.isoformat()
    with closing(psycopg2.connect(dsn, connect_timeout=5)) as db, db, db.cursor() as cursor:
        if dataset in ("lakehouse://silver", "lakehouse://gold"):
            cursor.execute("SELECT pg_advisory_xact_lock(70211, %s)", (int(str(day).replace("-", "")),))
        if dataset == "lakehouse://gold":
            cursor.execute("""
                SELECT source_versions FROM control.publish_record
                WHERE dataset='lakehouse://silver' AND business_date=%s
                ORDER BY published_at DESC LIMIT 1
            """, (day,))
            approved = cursor.fetchone()
            actual = {f"delta.{t}": versions[f"delta.{t}"] for t in DELTA_TABLES["lakehouse://silver"]}
            if not approved or approved[0] != actual:
                raise RuntimeError("Gold requires an approved matching Silver snapshot for the same day")
        cursor.execute("""
            INSERT INTO control.publish_record AS publication
                (dataset, business_date, pipeline_id, native_run_id, release, quality_run_id, source_versions)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (dataset, business_date, native_run_id) DO NOTHING
        """, (dataset, day, dag_run.dag_id, dag_run.run_id, release, dag_run.run_id, Json(versions)))
        cursor.execute("""
            SELECT source_versions FROM control.publish_record
            WHERE dataset=%s AND business_date=%s AND native_run_id=%s
        """, (dataset, day, dag_run.run_id))
        recorded = cursor.fetchone()[0]
        if checked and recorded != versions:
            raise RuntimeError("Replay cannot silently replace an existing Gold release")
        if dataset == "lakehouse://gold":
            if os.getenv("DP2_PHYSICAL_RELEASE", "false").lower() == "true":
                promote_snapshot(cursor, day, dag_run.run_id, recorded, staged)
            cursor.execute("SELECT has_table_privilege(current_user, to_regclass('semantic.source_publication'), 'INSERT')")
            can_publish = cursor.fetchone()[0]
            if not can_publish and os.getenv("DP2_PHYSICAL_RELEASE", "false").lower() == "true":
                raise RuntimeError("Snapshot promotion requires the metric registry publisher grant")
            if can_publish:
                for metric_id, tables in SETTLEMENT_METRICS.items():
                    provenance = json.dumps({table: recorded[table] for table in tables}, sort_keys=True)
                    cursor.execute("""
                        INSERT INTO semantic.source_publication (metric_id,business_date,source_version)
                        VALUES (%s,%s,%s)
                        ON CONFLICT (metric_id,business_date) DO UPDATE SET source_version=excluded.source_version,
                            published_at=now()
                        WHERE semantic.source_publication.source_version <> excluded.source_version
                    """, (metric_id, day, provenance))
        return recorded


def record_quality(run, suite, day, release, result_ref, expectations, failures):
    import psycopg2

    with closing(psycopg2.connect(os.environ["CONTROL_PUBLISH_DSN"], connect_timeout=5)) as db, db, db.cursor() as cursor:
        cursor.execute("""
            INSERT INTO control.quality_run
                (pipeline_id,native_run_id,suite,business_date,suite_version,result_ref,expectations,failures)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (pipeline_id,native_run_id,suite) DO UPDATE SET result_ref=excluded.result_ref,
                expectations=excluded.expectations,failures=excluded.failures,evaluated_at=now()
        """, (run.dag_id, run.run_id, suite, day, release, result_ref, expectations, failures))
