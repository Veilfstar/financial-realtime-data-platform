"""DP3: gold -> offline feature table `gold.feat_card_txn_stats_daily` (Layer 2 feature view), then validated.

Manual by default, using the run's business date. Set CARD_ML_FEATURE_SCHEDULE=true to subscribe
to checked versions of the `lakehouse://gold` dataset and use the business date carried by each event.

| Task | What it does |
|---|---|
| `build_features` | Spark: per card and active day L, windows over the 30/90/180 days up to L, `event_timestamp` = L + 1 day 00:00 (the night after), `created` = build time; the job re-counts 500 random rows by brute force and fails on any difference (leakage check) |
| `validate_dp3` | GE on the rows of activity on the business day: one row per card, no NULL keys / timestamps, counts >= 0, ratios in [0, 1] |
| `publish_features` | Airflow dataset event `lakehouse://features`: the feature table has a new checked version (starts `feast_materialize`) |
"""
import os
from datetime import datetime

from airflow import DAG

from common import FEATURES, GOLD, RELEASE_TAG, WAREHOUSE_BATCH_ARGS, publish, spark_job, validate

feature_schedule = [GOLD] if os.getenv("CARD_ML_FEATURE_SCHEDULE", "false").lower() == "true" else None

with DAG("dp3_gold_to_features", schedule=feature_schedule, start_date=datetime(2026, 10, 1), catchup=False, max_active_runs=1,
         default_args={**WAREHOUSE_BATCH_ARGS, "priority_weight": 10},
         doc_md=__doc__, tags=["dp3", "features", RELEASE_TAG]) as dag:
    spark_job("build_features", "build_features.py") >> validate("dp3") >> publish(FEATURES)
