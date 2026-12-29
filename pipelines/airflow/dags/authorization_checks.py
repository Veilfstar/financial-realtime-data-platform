"""Checks on deduplicated authorization facts, independent of Airflow."""

from itertools import zip_longest


def partitions_ready(lake, replica, day):
    lake.execute("""
        SELECT kafka_partition, count(*), min(kafka_offset), max(kafka_offset), count(kafka_offset)
        FROM delta.gold.fact_authorization WHERE business_date = CAST(? AS DATE)
        GROUP BY kafka_partition
    """, [day])
    replica.execute("""
        SELECT source_partition, count(*), min(source_offset), max(source_offset), count(source_offset)
        FROM financial_rt.dwd_card_auth_detail WHERE business_date = %s
        GROUP BY source_partition
    """, (day,))

    def summary(cursor):
        return {p: (n, lo, hi, valid) for p, n, lo, hi, valid in cursor.fetchall()}

    left, right = summary(lake), summary(replica)
    if None in left or None in right or any(n != valid for n, _, _, valid in (*left.values(), *right.values())):
        raise ValueError(f"Missing Kafka coordinates on {day}")
    gaps = {p: (left.get(p), right.get(p)) for p in left.keys() | right.keys() if left.get(p) != right.get(p)}
    print({"business_date": str(day), "delta_rows": sum(x[0] for x in left.values()),
           "doris_rows": sum(x[0] for x in right.values()), "partition_gaps_delta_doris": gaps})
    return bool(left) and not gaps


FIELDS = ("auth_id", "amount_vnd", "channel", "card_id", "merchant_id", "partition", "offset")


def compare_rows(lake, replica, day):
    count = amount = 0
    previous = None
    for left, right in zip_longest(lake, replica):
        if left is None or right is None:
            reason = "missing Delta row" if left is None else "missing Doris row"
        elif left[0] is None or left[0] == previous:
            reason = "null or duplicate auth_id"
        else:
            reason = ", ".join(name for name, a, b in zip(FIELDS, left, right, strict=True) if a != b)
        if reason:
            raise RuntimeError(f"Delta vs Doris mismatch on {day} after {count} matches ({reason})")
        previous = left[0]
        count += 1
        amount += left[1]
    if not count:
        raise RuntimeError(f"No authorization evidence for {day}")
    return count, amount


def compare_authorizations(lake_rows, replica_rows, day):
    lake_rows.execute("""
        SELECT auth_id, amount_vnd, channel, card_id, merchant_id, kafka_partition, kafka_offset
        FROM delta.gold.fact_authorization
        WHERE business_date = CAST(? AS DATE) ORDER BY auth_id
    """, [day])
    replica_rows.execute("""
        SELECT auth_id, amount_vnd, channel, card_id, merchant_id, source_partition, source_offset
        FROM financial_rt.dwd_card_auth_detail
        WHERE business_date = %s ORDER BY auth_id
    """, (day,))
    return compare_rows(lake_rows, replica_rows, day)
