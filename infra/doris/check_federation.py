"""Compare a configured external Delta catalog with Trino, without changing routing."""
import argparse
import os
import re
from contextlib import closing
from datetime import date

import pymysql
import trino


def compare(lake, replica, catalog, day, *, history=False):
    if not re.fullmatch("[a-zA-Z_][a-zA-Z_0-9]*", catalog):
        raise ValueError("Invalid catalog")
    for table, field, key in (("fact_transaction", "CAST(txn_ts AS DATE)", "transaction_id"),
                              ("fact_authorization", "business_date", "auth_id")):
        sql = (f"SELECT {key}, amount_vnd, channel FROM {{}}.gold.{table} "
               f"WHERE {field} = DATE '{day.isoformat()}' ORDER BY {key} LIMIT 100001")
        suffixes = [""]
        if history:
            lake.execute(f'SELECT version FROM delta.gold."{table}$history" ORDER BY version DESC LIMIT 2')
            commits = lake.fetchall()
            if len(commits) != 2:
                raise RuntimeError(f"Need two committed snapshots for {table}")
            suffixes = [f" FOR VERSION AS OF {int(row[0])}" for row in commits]
        previous = None
        for suffix in suffixes:
            statement = sql.replace(" WHERE ", suffix + " WHERE ")
            lake.execute(statement.format("delta"))
            replica.execute(statement.format(catalog))
            left, right = list(map(tuple, lake.fetchall())), list(map(tuple, replica.fetchall()))
            if not left or len(left) > 100000 or left != right:
                raise RuntimeError(f"{table} empty, over limit or inconsistent ({len(left)}, {len(right)})")
            if previous == left:
                raise RuntimeError(f"{table} versions have identical rows for this date, time travel unproven")
            previous = left
            print(table, day, suffix, len(left), "matched")



if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("catalog")
    parser.add_argument("day", type=date.fromisoformat)
    parser.add_argument("--history", action="store_true")
    args = parser.parse_args()
    with (closing(trino.dbapi.connect(host="127.0.0.1", port=8090, user="financial_metrics", request_timeout=30)) as lake,
          closing(pymysql.connect(host="127.0.0.1", port=19030, user="financial_reader", read_timeout=30,
                                  password=os.environ["DORIS_READER_PASSWORD"])) as replica):
        compare(lake.cursor(), replica.cursor(), args.catalog, args.day, history=args.history)
