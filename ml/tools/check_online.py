"""Validate Redis features against the exact DP3 snapshot served by Feast.

Backfills may encounter newer materialized rows. Require a matching offline
row at that timestamp, and reject timestamps older than the requested day.

Usage: python ml/tools/check_online.py --repo ml/feature_repo --ds 2026-10-15 [--sample 200]
"""
import argparse
import datetime as dt
import os

import pyarrow.compute as pc
import pandas as pd

FEATURES = ["txn_count_30d", "dispute_count_180d", "avg_amount_90d"]


def check_sample(data, store, day, sample):
    if sample < 1:
        raise ValueError("sample must be positive")
    timestamp = pc.field("event_timestamp")
    cards = data.to_table(columns=["card_id"], filter=timestamp == day).column("card_id").to_pandas()
    if cards.empty or cards.isna().any() or cards.duplicated().any():
        raise ValueError(f"Empty or invalid DP3 card set at {day}")
    selected = cards.sample(min(sample, len(cards)), random_state=1).tolist()
    online = store.get_online_features(
        features=[f"card_txn_stats_daily:{f}" for f in FEATURES],
        entity_rows=[{"card_id": c} for c in selected]
    ).to_df(include_event_timestamps=True).set_index("card_id")
    if not online.index.is_unique or set(online.index) != set(selected):
        raise ValueError("Missing, duplicate or unexpected online cards")
    times = online[[f"{f}__ts" for f in FEATURES]]
    if times.isna().any().any() or times.nunique(axis=1).ne(1).any():
        raise ValueError("Missing or inconsistent Feast event timestamps")
    # Feast returns epoch seconds. DP3 stores UTC wall time as Spark timestamp_ntz.
    served = pd.to_datetime(times.iloc[:, 0], unit="s", utc=True).dt.tz_localize(None)
    stale = int((served < day).sum())
    if stale:
        raise ValueError(f"{stale} stale cards for DP3 snapshot {day}")
    offline = data.to_table(
        columns=["card_id", "event_timestamp", *FEATURES],
        filter=pc.field("card_id").isin(selected) & timestamp.isin([t.to_pydatetime() for t in served.drop_duplicates()])
    ).to_pandas()
    expected = online[[]].assign(event_timestamp=served).reset_index().merge(
        offline, on=["card_id", "event_timestamp"], how="left", validate="one_to_one", indicator=True
    ).set_index("card_id")
    if expected["_merge"].ne("both").any():
        raise ValueError("No DP3 row at the timestamp served by Feast")
    actual = online.loc[expected.index, FEATURES].astype(float).round(6)
    reference = expected[FEATURES].astype(float).round(6)
    mismatch = ~(actual.eq(reference) | (actual.isna() & reference.isna()))
    if mismatch.any().any():
        raise ValueError(f"Online feature mismatch counts: {mismatch.sum().to_dict()}")
    print({"dp3_snapshot": str(day), "verified_cards": len(selected), "newer_verified": int((served > day).sum())})


def main(repo: str, ds: str, sample: int) -> None:
    from deltalake import DeltaTable
    from feast import FeatureStore

    day = dt.datetime.fromisoformat(ds) + dt.timedelta(days=1)
    opts = {"AWS_ENDPOINT_URL": "http://lakehouse-s3:8333", "AWS_REGION": "us-east-1", "AWS_ALLOW_HTTP": "true",
            "AWS_ACCESS_KEY_ID": os.environ["AWS_ACCESS_KEY_ID"], "AWS_SECRET_ACCESS_KEY": os.environ["AWS_SECRET_ACCESS_KEY"]}
    data = DeltaTable("s3://lakehouse/gold/feat_card_txn_stats_daily", storage_options=opts).to_pyarrow_dataset()
    check_sample(data, FeatureStore(repo_path=repo), day, sample)


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--repo", default="feature_repo")
    ap.add_argument("--ds", required=True)
    ap.add_argument("--sample", type=int, default=200)
    a = ap.parse_args()
    main(a.repo, a.ds, a.sample)
