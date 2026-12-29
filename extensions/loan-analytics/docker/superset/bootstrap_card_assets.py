"""Register the card settlement, authorization and strategy dashboards."""

import os
import card_metrics_generated as shared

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
        metric = adhoc_metric(label, expression or shared.BI["card." + field])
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
        settled = assemble(owner, trino, "card_settlement_day", shared.SETTLED, [("Settled Payments", "settled_count", None), ("Settled Amount (VND)", "settled_amount", None)])
        auth = assemble(owner, doris, "card_authorization_day", shared.AUTH, [("Authorization Requests", "auth_count", None), ("Authorization Amount (VND)", "auth_amount", None)])
        channel_day = card_dataset(owner, doris, "card_authorization_channel_day", shared.BI["dataset.channel"], ("channel",), ("auth_count", "late_count"))
        merchant_day = card_dataset(owner, trino, "card_merchant_settlement_day", shared.MERCHANT, ("merchant_id",), ("settled_count", "settled_amount"))
        trade_analysis = [
            analytical_chart(owner, merchant_day, "Settlements by Business Date · Offline · v1",
                             None, "Settlements", shared.BI["card.settled_count"]),
            analytical_chart(owner, channel_day, "Authorization Arrival > 60s · Realtime · v1", None,
                             "Late arrival rate", shared.BI["card.late_count_auth_count_ratio"], percent=True),
            analytical_chart(owner, channel_day, "Authorizations by Channel · Realtime · v1",
                             "channel", "Requests", shared.BI["card.auth_count"]),
            analytical_chart(owner, merchant_day, "Merchant Settlement Ranking · Offline · v1",
                             "merchant_id", "Amount (VND)", shared.BI["card.settled_amount"], row_limit=15),
        ]
        ensure_dashboard("card_trade_dashboard.json", owner, settled + auth + trade_analysis, [
            {"id": "ROW-TOTALS", "default_width": 3, "default_height": 16,
             "charts": [item.slice_name for item in settled + auth]},
            {"id": "ROW-TRENDS", "default_width": 6, "default_height": 30,
             "charts": [item.slice_name for item in trade_analysis[:2]]},
            {"id": "ROW-BREAKDOWN", "default_width": 6, "default_height": 30,
             "charts": [item.slice_name for item in trade_analysis[2:]]},
        ])
        decisions = assemble(owner, doris, "card_strategy_day", shared.BI["dataset.strategy"], [
            ("Scored Authorizations", "attempts", None),
            ("Strategy Step-up Rate", "step_up", shared.BI["card.step_up_attempts_ratio"]),
            ("Strategy Decline Rate", "decline", shared.BI["card.decline_attempts_ratio"]),
        ])
        alert_day = card_dataset(owner, doris, "card_alert_type_day", shared.BI["dataset.alert"], ("alert_type",), ("alert_count",))
        mature_day = card_dataset(owner, trino, "card_mature_fraud_day", shared.BI["dataset.mature"], (), ("settled_count", "confirmed_count"))
        rule_day = card_dataset(owner, trino, "card_mature_rule_effect_day", shared.BI["dataset.rule"], ("rule_id",), ("linked_alerts", "confirmed_count"))
        risk_analysis = [
            analytical_chart(owner, alert_day, "Rule and CEP Alerts · Realtime · v1",
                             "alert_type", "Alerts", shared.BI["card.alert_count"]),
            analytical_chart(owner, mature_day, "Mature Confirmed Fraud Rate · Offline · v1", None, "Confirmed fraud rate",
                             shared.BI["card.confirmed_count_settled_count_ratio"], percent=True),
            analytical_chart(owner, rule_day, "Confirmed Fraud Among Linked Rule Hits · Offline · v1", "rule_id",
                             "Confirmed share", shared.BI["card.confirmed_count_linked_alerts_ratio"],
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
