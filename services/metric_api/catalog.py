"""Versioned financial metrics backed by the platform's physical marts."""

from dataclasses import dataclass
from datetime import date, timedelta


@dataclass(frozen=True)
class Metric:
    engine: str
    source: str
    day: str
    numerator: str
    unit: str
    dimensions: tuple[str, ...]
    denominator: str | None = None
    date_is_snapshot: bool = False
    requires_maturity: bool = False


def settled(expression, unit):
    return Metric("trino", "delta.gold.fact_transaction", "CAST(txn_ts AS DATE)", expression, unit,
                  ("channel", "merchant_id"))


def auth(expression, unit):
    return Metric("doris", "financial_rt.dwd_card_auth_detail", "business_date", expression, unit,
                  ("channel", "merchant_id"))


def loan(source, day, numerator, denominator, snapshot=False):
    return Metric("loan", f"analytics.{source}", day, numerator, "ratio", ("office_id", "product_id"),
                  denominator, date_is_snapshot=snapshot)


CATALOG = {
    "card.dp1_quality_pass_rate": Metric("quality", "_validation/dp1", "business_date", "passed_expectations", "ratio",
                                       (), "total_expectations"),
    "card.settled_count": settled("count(*)", "count"),
    "card.settled_amount": settled("sum(amount_vnd)", "VND"),
    "card.active_settled_cards": settled("count(DISTINCT card_id)", "count"),
    "card.authorization_count": auth("count(*)", "count"),
    "card.authorization_amount": auth("sum(amount_vnd)", "VND"),
    "card.active_authorized_cards": auth("count(DISTINCT card_id)", "count"),
    "card.mature_fraud_rate": Metric(
        "trino", "delta.gold.fact_transaction t LEFT JOIN delta.gold.label_transaction l USING(transaction_id)",
        "CAST(t.txn_ts AS DATE)", "sum(CASE WHEN l.is_fraud AND CAST(l.fraud_reported_ts AS DATE) <= {as_of} THEN 1 ELSE 0 END)",
        "ratio", ("channel", "merchant_id"), "count(*)", requires_maturity=True),
    "card.mature_fraud_amount": Metric(
        "trino", "delta.gold.fact_transaction t LEFT JOIN delta.gold.label_transaction l USING(transaction_id)",
        "CAST(t.txn_ts AS DATE)", "sum(CASE WHEN l.is_fraud AND CAST(l.fraud_reported_ts AS DATE) <= {as_of} THEN t.amount_vnd ELSE 0 END)",
        "VND", ("channel", "merchant_id"), requires_maturity=True),
    "loan.par_30_ratio": loan("mart_portfolio_health", "snapshot_date", "sum(par_outstanding_amount)",
                              "sum(gross_loan_portfolio)", True),
    "loan.npa_ratio": loan("mart_portfolio_health", "snapshot_date", "sum(npa_outstanding_amount)",
                           "sum(gross_loan_portfolio)", True),
    "loan.collection_efficiency_ratio": loan("mart_repayment_behavior", "reporting_date",
                                             "sum(actual_collected_amount)", "sum(contractually_due_amount)"),
}

DECISIONS = """(
    SELECT d.*, row_number() OVER
        (PARTITION BY auth_id ORDER BY event_ts DESC, decision_id DESC) AS decision_rank
    FROM financial_rt.dwd_risk_decision_detail d
) final_decision"""
for outcome in ("approve", "step_up", "decline"):
    CATALOG[f"card.strategy_{outcome}_rate"] = Metric(
        "doris", DECISIONS, "business_date", f"sum(CASE WHEN decision = '{outcome}' THEN 1 ELSE 0 END)", "ratio",
        ("strategy_version",), "count(*)")
CATALOG["card.scoring_coverage"] = Metric(
    "doris", f"financial_rt.dwd_card_auth_detail a LEFT JOIN {DECISIONS} ON a.auth_id = final_decision.auth_id "
             "AND final_decision.decision_rank = 1",
    "a.business_date", "count(final_decision.decision_id)", "ratio", ("channel", "merchant_id"), "count(*)")
CATALOG["card.rule_alert_rate"] = Metric(
    "doris", "financial_rt.dwd_card_auth_detail a LEFT JOIN "
             "(SELECT DISTINCT auth_id FROM financial_rt.dwd_fraud_alert_detail WHERE rule_id IS NOT NULL) r "
             "ON a.auth_id = r.auth_id",
    "a.business_date", "count(r.auth_id)", "ratio", ("channel", "merchant_id"), "count(*)")


def query(metric_id: str, start: date, end: date, dimension: str | None = None, as_of: date | None = None,
          scope: tuple[str, str] | None = None, currency: str | None = None, *,
          definition: Metric | None = None, dimensions=(), filters_by_dimension=None):
    metric = definition or CATALOG[metric_id]
    if start > end or (end - start).days > 366 or (metric.date_is_snapshot and start != end):
        raise ValueError("Invalid date range for this metric")
    dimensions = tuple(dimensions) if dimension is None else (dimension,)
    filters_by_dimension = filters_by_dimension or {}
    if len(set(dimensions)) != len(dimensions) or (
            set(dimensions) | set(filters_by_dimension)) - set(metric.dimensions):
        raise ValueError("Dimension is unavailable for this metric")
    if metric.engine == "quality":
        return None, ()
    placeholder = "?" if metric.engine == "trino" else "%s"
    args = []
    filters = [f"{metric.day} BETWEEN {placeholder} AND {placeholder}"]
    numerator = metric.numerator
    if metric.requires_maturity:
        if as_of is None or end >= as_of - timedelta(days=60):
            raise ValueError("The entire period must be more than 60 days before as_of")
        numerator = numerator.format(as_of=f"CAST({placeholder} AS DATE)")
        args.append(as_of)
    args.extend((start, end))
    if metric.engine == "loan":
        if scope is None or currency is None:
            raise ValueError("Loan metrics require a configured tenant, source and a currency")
        filters.extend(f"{name} = {placeholder}" for name in ("tenant_id", "source_id", "currency_code"))
        args.extend((*scope, currency))
    if metric.source == DECISIONS:
        filters.append("decision_rank = 1")
    for field, value in sorted(filters_by_dimension.items()):
        filters.append(f"{field} = {placeholder}")
        args.append(value)
    groups = [metric.day, *dimensions]
    selected_dimensions = ("dimension_value",) if dimension else dimensions
    select = ", ".join([f"{metric.day} AS business_date", *(
        f"{field} AS {alias}" for field, alias in zip(dimensions, selected_dimensions)
    )])
    denominator = f", {metric.denominator} AS denominator" if metric.denominator else ""
    watermark = ", max(dbt_loaded_at) AS source_loaded_at" if metric.engine == "loan" else ""
    return (f"SELECT {select}, {numerator} AS numerator{denominator}{watermark} FROM {metric.source} "
            f"WHERE {' AND '.join(filters)} GROUP BY {', '.join(groups)} ORDER BY {', '.join(groups)} LIMIT 10001", args)
