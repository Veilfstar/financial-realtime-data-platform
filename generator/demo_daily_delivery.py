"""Generate a dated local synthetic delivery without reseeding the banking tables."""

import argparse
import hashlib
import json
import sys
from datetime import date, timedelta

import boto3
import numpy as np
import pandas as pd
import yaml

import generate as generator
from generate_drift import world
from producer import main as send_events

sys.path.insert(0, str(generator.ROOT / "infra"))
from make_env import read_env


def prepare(business_day, rows, scale):
    config_path = generator.ROOT / "generator" / "config.yaml"
    cfg = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    if business_day <= date.fromisoformat(str(cfg["period"]["end"])):
        raise ValueError("Use a day after the archived synthetic period")
    cfg["volume"] = {name: round(value * scale) for name, value in cfg["volume"].items()}
    cards, homes, merchants, probabilities, provinces, mapping, devices = world(cfg)
    source = generator.ROOT / cfg["output_dir"] / "core_banking"
    for table, reference, key in (("cards", cards, "card_id"), ("merchants", merchants, "merchant_id")):
        known = pd.read_parquet(source / f"{table}.parquet", columns=[key])
        if not np.array_equal(np.sort(known[key].to_numpy()), np.sort(reference[key].to_numpy())):
            raise ValueError(f"The requested scale does not match the archived {table}")
    day = pd.Timestamp(business_day)
    rng = np.random.default_rng([cfg["seed"], business_day.toordinal(), 41])
    auth_rng = np.random.default_rng([cfg["seed"], business_day.toordinal(), 42])
    first = 0x2_0000_0000 + business_day.toordinal() * 100_000
    probabilities = generator.day_merchant_probs(cfg, probabilities, merchants, day)
    settlements, disputes = generator.gen_day(
        rng, cfg, day, rows, first, cards, homes, merchants, probabilities, provinces, mapping,
    )
    transactions = settlements.iloc[:rows]
    confirmed = disputes.loc[disputes.is_confirmed_fraud, "transaction_id"]
    customers = cards.set_index("card_id")._cust.reindex(transactions.card_id).to_numpy()
    authorizations = generator.gen_auths(
        auth_rng, cfg, transactions, transactions.transaction_id.isin(confirmed).to_numpy(), customers, devices,
    )
    root = generator.ROOT / "data" / "demo-daily" / business_day.isoformat()
    export_day = business_day + timedelta(days=1)
    partition = f"transactions/export_date={export_day}/"
    export = root / partition / "synthetic-part-0.parquet"
    generator.write(settlements, export)
    generator.write(authorizations, root / "stream" / "card_authorizations" / "part-0.parquet")
    return config_path, root, partition, export, {
        "scope": "synthetic", "business_date": business_day.isoformat(), "export_date": export_day.isoformat(),
        "unique_transactions": rows, "settlement_rows": len(settlements), "authorization_rows": len(authorizations),
        "settlement_sha256": hashlib.sha256(export.read_bytes()).hexdigest(),
    }


def publish(config, root, partition, export, report):
    env = read_env()
    s3 = boto3.client("s3", endpoint_url="http://127.0.0.1:8333", aws_access_key_id=env["S3_ACCESS_KEY"],
                      aws_secret_access_key=env["S3_SECRET_KEY"], region_name="us-east-1")
    bucket = "core-banking-export"
    items = s3.list_objects_v2(Bucket=bucket, Prefix=partition, MaxKeys=2).get("Contents", [])
    key = partition + export.name
    if items:
        if len(items) == 1 and items[0]["Key"] == key:
            stored = s3.head_object(Bucket=bucket, Key=key)["Metadata"]
            if stored.get("sha256") == report["settlement_sha256"]:
                return "already_published"
        raise RuntimeError("The export partition already has a different delivery")
    sent = send_events(argparse.Namespace(config=config, stream_dir=root / "stream",
                                          topic="card_authorizations", target=None, replay_from=None,
                                          limit=None, speed=150))
    if sent != report["authorization_rows"]:
        raise RuntimeError("Kafka delivery was interrupted before all authorizations were acknowledged")
    s3.put_object(Bucket=bucket, Key=key, Body=export.read_bytes(), IfNoneMatch="*",
                  Metadata={"origin": "synthetic", "sha256": report["settlement_sha256"]})
    return "published"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--day", required=True, type=date.fromisoformat)
    parser.add_argument("--rows", type=int, default=400)
    parser.add_argument("--scale", type=float, default=0.05)
    parser.add_argument("--publish", action="store_true", help="Publish to the local synthetic Kafka and S3")
    options = parser.parse_args()
    if not 1 <= options.rows <= 20_000 or not 0 < options.scale <= 1:
        parser.error("Use 1–20,000 rows and a scale in (0, 1]")
    config, root, partition, export, report = prepare(options.day, options.rows, options.scale)
    report["delivery"] = publish(config, root, partition, export, report) if options.publish else "prepared"
    (root / "manifest.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report))


if __name__ == "__main__":
    main()
