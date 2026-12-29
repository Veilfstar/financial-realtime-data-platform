"""Replay synthetic payment lifecycle events in ledger order. Amounts are integer VND."""
from datetime import datetime, timedelta, timezone


def replay(events, cutoff_hour=0, zone=timezone.utc):
    if not 0 <= cutoff_hour <= 23:
        raise ValueError("Invalid cutoff")
    ledger, seen, rows = {}, {}, []
    for event in events:
        eid, key, op, amount = (event[k] for k in ("event_id", "payment_id", "operation", "amount_vnd"))
        if not eid or not key or type(amount) is not int or amount <= 0:
            raise ValueError("Invalid event")
        if eid in seen:
            if event != seen[eid]:
                raise ValueError("Conflicting replay")
            continue
        ts = datetime.fromisoformat(event["timestamp"])
        if ts.utcoffset() is None:
            raise ValueError("Missing timezone")
        auth, settled, reversed_vnd, previous = ledger.get(key, (0, 0, 0, ts))
        if ts < previous:
            raise ValueError("Out of order")
        delta = 0
        if op == "authorize" and key not in ledger:
            auth, state = amount, "authorized"
        elif op == "force_post" and key not in ledger:
            settled, delta, state = amount, amount, "force_posted"
        elif op == "capture" and auth and not reversed_vnd and settled + amount <= auth:
            settled += amount
            delta, state = amount, "settled" if settled == auth else "partial"
        elif op == "reverse" and reversed_vnd + amount <= settled:
            reversed_vnd += amount
            delta, state = -amount, "reversed" if reversed_vnd == settled else "partially_reversed"
        else:
            raise ValueError("Invalid transition or amount")
        seen[eid] = dict(event)
        ledger[key] = auth, settled, reversed_vnd, ts
        rows.append({**event, "state": state, "net_vnd": settled - reversed_vnd, "delta_vnd": delta,
                     "business_date": (ts.astimezone(zone) - timedelta(hours=cutoff_hour)).date().isoformat()})
    return rows


def scenario(day):
    """A deterministic batch of late, duplicate, split and forced synthetic postings."""
    start = datetime.combine(day, datetime.min.time(), timezone(timedelta(hours=7))).replace(hour=23)
    events = []
    for n, (payment, op, amount, hours) in enumerate([
        ("split", "authorize", 100000, 0), ("split", "capture", 60000, 0),
        ("split", "capture", 40000, 1), ("split", "reverse", 25000, 6),
        ("forced", "force_post", 50000, 0), ("forced", "reverse", 50000, 7),
    ]):
        events.append({"event_id": f"{day}-{n}", "payment_id": f"{day}-{payment}",
                       "timestamp": (start + timedelta(hours=hours)).isoformat(),
                       "operation": op, "amount_vnd": amount})
    return events + [dict(events[1])]


def apply(spark, day, path="s3a://lakehouse/gold/synthetic_clearing"):
    rows = replay(scenario(day), cutoff_hour=4, zone=timezone(timedelta(hours=7)))
    if len(rows) != 6 or sum(r["delta_vnd"] for r in rows) != 75000:
        raise ValueError("Clearing reconciliation failed")
    for index, row in enumerate(rows):
        row.update(batch_date=day, sequence_no=index, synthetic=True)
        row["business_date"] = datetime.fromisoformat(row["business_date"]).date()
        row["event_ts"] = datetime.fromisoformat(row.pop("timestamp"))
    data = spark.createDataFrame(rows)
    (data.write.format("delta").partitionBy("batch_date").mode("overwrite")
     .option("replaceWhere", f"batch_date = DATE '{day.isoformat()}'").save(path))
    spark.sql(f"CREATE TABLE IF NOT EXISTS gold.synthetic_clearing USING DELTA LOCATION '{path}'")


if __name__ == "__main__":
    import sys
    from datetime import date
    from pyspark.sql import SparkSession
    session = SparkSession.builder.appName("clearing_ledger").getOrCreate()
    try:
        apply(session, date.fromisoformat(sys.argv[1]))
    finally:
        session.stop()
