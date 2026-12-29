from datetime import datetime, timedelta, timezone
from unittest.mock import Mock

import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds
import pytest

from ml.tools.check_online import FEATURES, check_sample
from pipelines.airflow.dags.authorization_checks import compare_rows, partitions_ready


DAY = datetime(2026, 10, 12)


def cursor(rows):
    result = Mock()
    result.fetchall.return_value = rows
    return result


def test_wait_for_all_partitions_and_offsets():
    full = [(0, 400, 10, 409, 400), (1, 1, 0, 0, 1)]
    for partial in ([], [(0, 1, 10, 10, 1)], full[:1], [(0, 400, 11, 410, 400), full[1]]):
        assert not partitions_ready(cursor(full), cursor(partial), DAY.date())
    assert not partitions_ready(cursor([]), cursor([]), DAY.date())
    assert partitions_ready(cursor(full), cursor(full[::-1]), DAY.date())
    with pytest.raises(ValueError, match="coordinates"):
        partitions_ready(cursor([(1, 1, None, None, 0)]), cursor(full), DAY.date())


def test_compare_detects_hidden_differences_without_logging_identifiers():
    row = ("private", 25000, "atm", "card", "merchant", 0, 22)
    assert compare_rows([row], [list(row)], DAY) == (1, 25000)
    for i, field in enumerate(("auth_id", "amount_vnd", "channel", "card_id", "merchant_id", "partition", "offset")):
        other = list(row)
        other[i] = "different"
        with pytest.raises(RuntimeError, match=field) as error:
            compare_rows([row], [other], DAY)
        assert "private" not in str(error.value)
    with pytest.raises(RuntimeError, match="duplicate"):
        compare_rows([row, row], [row, row], DAY)
    with pytest.raises(RuntimeError, match="missing Doris"):
        compare_rows([row], [], DAY)


def verify(delta=0, count=3, avg=None, mixed=False, missing=False):
    offline = ds.dataset(pa.table({
        "card_id": ["a", "a", "b"], "event_timestamp": [DAY, DAY + timedelta(days=1), DAY],
        "txn_count_30d": [3, 4, 2], "dispute_count_180d": [1, 1, 0], "avg_amount_90d": [None, 6.5, 7.0]
    }))
    epoch = int(DAY.replace(tzinfo=timezone.utc).timestamp())
    frame = pd.DataFrame({"card_id": ["b", "a"], "txn_count_30d": [2, count],
                          "dispute_count_180d": [0, 1], "avg_amount_90d": [7.0, avg]})
    for f in FEATURES:
        frame[f + "__ts"] = [epoch, epoch + delta * 86400]
    if mixed:
        frame.loc[1, FEATURES[0] + "__ts"] += 1
    store = Mock()
    response = store.get_online_features.return_value
    response.to_df.return_value = frame.iloc[:1] if missing else frame
    check_sample(offline, store, DAY, 200)
    response.to_df.assert_called_once_with(include_event_timestamps=True)


def test_valid_current_and_verified_newer_snapshot():
    verify()
    verify(1, 4, 6.5)


@pytest.mark.parametrize("args, reason", [
    ({"count": 999}, "mismatch"), ({"delta": 1, "count": 999, "avg": 6.5}, "mismatch"),
    ({"delta": -1}, "stale"), ({"delta": 2}, "No DP3"), ({"mixed": True}, "inconsistent"),
    ({"missing": True}, "Missing"), ({"avg": 1}, "mismatch"),
])
def test_reject_unverified_online_values(args, reason):
    with pytest.raises(ValueError, match=reason):
        verify(**args)


def test_sql_partial_load_then_catch_up_and_amount_corruption():
    import sqlite3
    from contextlib import closing
    from pipelines.airflow.dags.authorization_checks import compare_authorizations

    class LocalCursor:
        def __init__(self, db):
            self.cursor = db.cursor()

        def execute(self, sql, params):
            sql = sql.replace("delta.gold.", "").replace("financial_rt.", "")
            self.cursor.execute(sql.replace("CAST(? AS DATE)", "?").replace("%s", "?"), params)

        def fetchall(self):
            return self.cursor.fetchall()

        def __iter__(self):
            return iter(self.cursor)

    with closing(sqlite3.connect(":memory:")) as db:
        for table, prefix in (("fact_authorization", "kafka"), ("dwd_card_auth_detail", "source")):
            db.execute(f"""CREATE TABLE {table} (auth_id, amount_vnd, channel, card_id, merchant_id,
                         {prefix}_partition, {prefix}_offset, business_date)""")
        day = "2026-10-12"
        db.executemany("INSERT INTO fact_authorization VALUES (?, 100, 'atm', 'c', 'm', ?, ?, ?)",
                       [(str(i), i % 2, i // 2, day) for i in range(400)])
        db.execute("INSERT INTO dwd_card_auth_detail SELECT * FROM fact_authorization WHERE auth_id='0'")
        lake, replica = LocalCursor(db), LocalCursor(db)
        assert not partitions_ready(lake, replica, day)
        db.execute("INSERT INTO dwd_card_auth_detail SELECT * FROM fact_authorization WHERE auth_id!='0'")
        assert partitions_ready(lake, replica, day)
        assert compare_authorizations(lake, replica, day) == (400, 40000)
        db.execute("UPDATE dwd_card_auth_detail SET amount_vnd=999 WHERE auth_id='3'")
        assert partitions_ready(lake, replica, day)
        with pytest.raises(RuntimeError, match="amount_vnd"):
            compare_authorizations(lake, replica, day)
