"""Refresh complete Doris dimensions from fixed published Delta versions."""

from contextlib import closing
from itertools import zip_longest
from uuid import uuid4


DIMENSIONS = {
    "dim_card": ("card_id", "account_id", "card_type", "network", "account_type", "status"),
    "dim_merchant": ("merchant_id", "merchant_name", "mcc", "is_online", "merchant_unit", "country"),
}


def sync_dimensions(lake, target):
    for name, columns in DIMENSIONS.items():
        with closing(lake.cursor()) as source, closing(target.cursor()) as replica:
            source.execute(f'SELECT max(version) FROM delta.gold."{name}$history"')
            version = source.fetchone()[0]
            if version is None:
                raise RuntimeError(f"Delta history is empty for {name}")
            live = f"{name}_current"
            stage = f"{name}_refresh_{uuid4().hex}"
            keys = columns[0]
            fields = ", ".join(columns)
            projection = ", ".join("CAST(mcc AS VARCHAR) AS mcc" if field == "mcc" else field for field in columns)
            query = (f"SELECT {projection} FROM delta.gold.{name} FOR VERSION AS OF {int(version)} "
                     f"ORDER BY {keys}")
            insert_values = ", ".join(["%s"] * (len(columns) + 1))
            replica.execute(f"CREATE TABLE {stage} LIKE {live}")
            try:
                source.execute(query)
                rows_loaded = 0
                while batch := source.fetchmany(500):
                    replica.executemany(f"INSERT INTO {stage} ({fields}, source_version) VALUES ({insert_values})",
                                        [(*row, version) for row in batch])
                    rows_loaded += len(batch)
                if not rows_loaded:
                    raise RuntimeError(f"Refusing to publish an empty reference dimension {name}")
                source.execute(query)
                replica.execute(f"SELECT {fields}, source_version FROM {stage} ORDER BY {keys}")
                for src, copy in zip_longest(source, replica):
                    if src is None or copy is None or (*src, version) != tuple(copy):
                        raise RuntimeError(f"Delta version {version} does not match the Doris {name} staging table")
                replica.execute(f"ALTER TABLE {live} REPLACE WITH TABLE {stage} PROPERTIES ('swap' = 'true')")
                print({"table": live, "delta_version": version, "verified_rows": rows_loaded}, flush=True)
            finally:
                replica.execute(f"DROP TABLE IF EXISTS {stage}")
