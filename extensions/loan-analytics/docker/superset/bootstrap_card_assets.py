"""Register the card settlement, authorization and strategy dashboards."""

import os

from asset_specs import adhoc_metric
from bootstrap_superset_assets import (
    app, db, ensure_chart, ensure_dashboard, ensure_database, ensure_dataset, security_manager,
)
from sqlalchemy import text


def card_dataset(owner, database, name, sql, dimensions, measures):
    with database.get_sqla_engine() as engine, engine.connect() as conn:
        conn.execute(text(f"SELECT * FROM ({sql}) financial_dataset WHERE 1=0"))
    columns = [{"name": "business_date", "type": "DATE", "is_dttm": True},
               *({"name": field, "type": "VARCHAR"} for field in dimensions),
               *({"name": field, "type": "BIGINT"} for field in measures)]
    return ensure_dataset(database, name, sql, owner, "business_date", columns)


def assemble(owner, database, name, sql, reports):
    dataset = card_dataset(owner, database, name, sql, (), [field for _, field, _ in reports])
    charts = []
    for label, field, expression in reports:
        metric = adhoc_metric(label, expression or f"SUM({field})")
        charts.append(ensure_chart(label, "big_number_total", dataset, {
            "metric": metric, "metrics": [metric], "time_range": "No filter", "adhoc_filters": [],
            "number_format": ",.2%" if expression else ",d",
        }, owner))
    return charts


def analytical_chart(owner, dataset, title, dimension, label, expression, *, percent=False, row_limit=1500):
    options = {"metrics": [adhoc_metric(label, expression)], "time_range": "No filter",
               "adhoc_filters": [], "row_limit": row_limit, "y_axis_format": ".1%" if percent else ",d"}
    if dimension:
        options["groupby"] = [dimension]
    else:
        options.update(granularity_sqla="business_date", time_grain_sqla="P1W", groupby=[])
    return ensure_chart(title, "dist_bar" if dimension else "line", dataset, options, owner)


def publish_chart_access(charts):
    role = security_manager.find_role("Card Analyst") or security_manager.add_role("Card Analyst")
    for dataset in {chart.datasource for chart in charts}:
        permission = security_manager.add_permission_view_menu("datasource_access", dataset.perm)
        security_manager.add_permission_role(role, permission)
    for chart in charts:
        if chart.datasource.database.database_name == "Card Realtime Warehouse":
            description = "Realtime · v1 · Business date. Updates after Doris commits each Kafka load."
        else:
            description = "Offline · v1 · Business date. Updates after the published Delta batch."
        chart.description = description
    db.session.commit()

    password = os.getenv("SUPERSET_CARD_ANALYST_PASSWORD")
    if password and not security_manager.find_user(username="card_analyst"):
        user = security_manager.add_user(
            username="card_analyst", first_name="Card", last_name="Analyst",
            email="card_analyst@example.com", role=[security_manager.find_role("Gamma"), role], password=password,
        )
        if not user:
            raise RuntimeError("Unable to create the card analyst account")


def main():
    with app.app_context():
        owner = security_manager.find_user(username=os.environ.get("SUPERSET_ADMIN_USERNAME", "admin"))
        trino = ensure_database(os.environ["CARD_TRINO_URI"], "Card Delta Lake", sql_lab=False)
        doris = ensure_database(os.environ["CARD_DORIS_URI"], "Card Realtime Warehouse", sql_lab=False)
        settled = assemble(owner, trino, "card_settlement_day", """
            SELECT CAST(txn_ts AS DATE) AS business_date, count(*) AS settled_count, sum(amount_vnd) AS settled_amount
            FROM delta.gold.fact_transaction GROUP BY CAST(txn_ts AS DATE)
        """, [("Settled Payments", "settled_count", None), ("Settled Amount (VND)", "settled_amount", None)])
        auth = assemble(owner, doris, "card_authorization_day", """
            SELECT business_date, count(*) AS auth_count, sum(amount_vnd) AS auth_amount
            FROM financial_rt.dwd_card_auth_detail GROUP BY business_date
        """, [("Authorization Requests", "auth_count", None), ("Authorization Amount (VND)", "auth_amount", None)])
        channel_day = card_dataset(owner, doris, "card_authorization_channel_day", """
            SELECT business_date, channel, count(*) AS auth_count,
                   SUM(CASE WHEN received_ts > seconds_add(event_ts, 60) THEN 1 ELSE 0 END) AS late_count
            FROM financial_rt.dwd_card_auth_detail GROUP BY business_date, channel
        """, ("channel",), ("auth_count", "late_count"))
        merchant_day = card_dataset(owner, trino, "card_merchant_settlement_day", """
            SELECT CAST(txn_ts AS DATE) AS business_date, merchant_id, count(*) AS settled_count,
                   sum(amount_vnd) AS settled_amount
            FROM delta.gold.fact_transaction GROUP BY CAST(txn_ts AS DATE), merchant_id
        """, ("merchant_id",), ("settled_count", "settled_amount"))
        trade_analysis = [
            analytical_chart(owner, merchant_day, "Settlements by Business Date · Offline · v1",
                             None, "Settlements", "SUM(settled_count)"),
            analytical_chart(owner, channel_day, "Authorization Arrival > 60s · Realtime · v1", None,
                             "Late arrival rate", "SUM(late_count) / NULLIF(SUM(auth_count), 0)", percent=True),
            analytical_chart(owner, channel_day, "Authorizations by Channel · Realtime · v1",
                             "channel", "Requests", "SUM(auth_count)"),
            analytical_chart(owner, merchant_day, "Merchant Settlement Ranking · Offline · v1",
                             "merchant_id", "Amount (VND)", "SUM(settled_amount)", row_limit=15),
        ]
        ensure_dashboard("card_trade_dashboard.json", owner, settled + auth + trade_analysis, [
            {"id": "ROW-TOTALS", "default_width": 3, "default_height": 16,
             "charts": [item.slice_name for item in settled + auth]},
            {"id": "ROW-TRENDS", "default_width": 6, "default_height": 30,
             "charts": [item.slice_name for item in trade_analysis[:2]]},
            {"id": "ROW-BREAKDOWN", "default_width": 6, "default_height": 30,
             "charts": [item.slice_name for item in trade_analysis[2:]]},
        ])
        decisions = assemble(owner, doris, "card_strategy_day", """
            SELECT business_date, count(*) AS attempts,
                SUM(CASE WHEN decision = 'step_up' THEN 1 ELSE 0 END) AS step_up,
                SUM(CASE WHEN decision = 'decline' THEN 1 ELSE 0 END) AS decline
            FROM (
                SELECT business_date, decision, row_number() OVER
                    (PARTITION BY auth_id ORDER BY event_ts DESC, decision_id DESC) AS decision_rank
                FROM financial_rt.dwd_risk_decision_detail
            ) decisions WHERE decision_rank = 1 GROUP BY business_date
        """, [
            ("Scored Authorizations", "attempts", None),
            ("Strategy Step-up Rate", "step_up", "SUM(step_up) / NULLIF(SUM(attempts), 0)"),
            ("Strategy Decline Rate", "decline", "SUM(decline) / NULLIF(SUM(attempts), 0)"),
        ])
        alert_day = card_dataset(owner, doris, "card_alert_type_day", """
            SELECT business_date, coalesce(rule_id, pattern, 'unknown') AS alert_type, count(*) AS alert_count
            FROM financial_rt.dwd_fraud_alert_detail GROUP BY business_date, coalesce(rule_id, pattern, 'unknown')
        """, ("alert_type",), ("alert_count",))
        mature_day = card_dataset(owner, trino, "card_mature_fraud_day", """
            SELECT CAST(t.txn_ts AS DATE) AS business_date, count(*) AS settled_count,
                   sum(CASE WHEN l.is_fraud AND CAST(l.fraud_reported_ts AS DATE) <= current_date THEN 1 ELSE 0 END)
                       AS confirmed_count
            FROM delta.gold.fact_transaction t LEFT JOIN delta.gold.label_transaction l USING (transaction_id)
            WHERE CAST(t.txn_ts AS DATE) < current_date - INTERVAL '60' DAY GROUP BY CAST(t.txn_ts AS DATE)
        """, (), ("settled_count", "confirmed_count"))
        rule_day = card_dataset(owner, trino, "card_mature_rule_effect_day", """
            SELECT CAST(t.txn_ts AS DATE) AS business_date, r.rule_id, count(*) AS linked_alerts,
                   sum(CASE WHEN l.is_fraud AND CAST(l.fraud_reported_ts AS DATE) <= current_date THEN 1 ELSE 0 END)
                       AS confirmed_count
            FROM (
                SELECT DISTINCT auth_id, CASE WHEN rule_version = 'mature-outcome-demo-v1'
                    THEN concat(rule_id, ' [synthetic replay]') ELSE rule_id END AS rule_id
                FROM delta.gold.fact_fraud_alert WHERE rule_id IS NOT NULL
            ) r
            JOIN delta.gold.bridge_authorization_transaction b USING (auth_id)
            JOIN delta.gold.fact_transaction t ON t.transaction_id = b.transaction_id
            JOIN delta.gold.label_transaction l ON l.transaction_id = t.transaction_id
                AND l.label_as_of >= date_add('day', 60, CAST(t.txn_ts AS DATE))
            WHERE CAST(t.txn_ts AS DATE) < current_date - INTERVAL '60' DAY GROUP BY CAST(t.txn_ts AS DATE), r.rule_id
        """, ("rule_id",), ("linked_alerts", "confirmed_count"))
        risk_analysis = [
            analytical_chart(owner, alert_day, "Rule and CEP Alerts · Realtime · v1",
                             "alert_type", "Alerts", "SUM(alert_count)"),
            analytical_chart(owner, mature_day, "Mature Confirmed Fraud Rate · Offline · v1", None, "Confirmed fraud rate",
                             "CAST(SUM(confirmed_count) AS DOUBLE) / NULLIF(SUM(settled_count), 0)", percent=True),
            analytical_chart(owner, rule_day, "Confirmed Fraud Among Linked Rule Hits · Offline · v1", "rule_id",
                             "Confirmed share", "CAST(SUM(confirmed_count) AS DOUBLE) / NULLIF(SUM(linked_alerts), 0)",
                             percent=True),
        ]
        ensure_dashboard("card_risk_dashboard.json", owner, decisions + risk_analysis, [
            {"id": "ROW-STRATEGY", "default_height": 16, "charts": [item.slice_name for item in decisions]},
            {"id": "ROW-ALERTS", "default_width": 6, "default_height": 30,
             "charts": [item.slice_name for item in risk_analysis[:2]]},
            {"id": "ROW-OUTCOMES", "default_width": 8, "default_height": 24,
             "charts": [risk_analysis[-1].slice_name]},
        ])
        publish_chart_access(settled + auth + trade_analysis + decisions + risk_analysis)


if __name__ == "__main__":
    main()
