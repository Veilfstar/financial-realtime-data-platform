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


def load_metrics():
    import json
    from pathlib import Path

    definitions = json.loads(Path(__file__).with_name("metrics.json").read_text(encoding="utf8"))
    for item in definitions.values():
        item["dimensions"] = tuple(item["dimensions"])
    return {name: Metric(**item) for name, item in definitions.items()}


CATALOG = load_metrics()
DECISIONS = CATALOG["card.strategy_approve_rate"].source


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
