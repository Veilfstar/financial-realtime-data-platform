"""Record file checksums and row counts for a generated card source snapshot."""

import argparse
import hashlib
import json
from pathlib import Path

import pyarrow.parquet as parquet
import yaml


def main():
    root = Path(__file__).resolve().parents[1]
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--config", type=Path, default=root / "generator/config.yaml")
    cli.add_argument("--out", type=Path, required=True)
    args = cli.parse_args()
    config_bytes = args.config.read_bytes()
    config = yaml.safe_load(config_bytes)
    source = root / config["output_dir"]
    files, totals = [], {}
    for file in sorted(source.rglob("*.parquet")):
        path = file.relative_to(source)
        count = parquet.ParquetFile(file).metadata.num_rows
        with file.open("rb") as handle:
            fingerprint = hashlib.file_digest(handle, "sha256").hexdigest()
        files.append({"file": path.as_posix(), "rows": count, "sha256": fingerprint})
        totals[path.parts[0]] = totals.get(path.parts[0], 0) + count
    if not files:
        raise SystemExit(f"No Parquet files found under {source}")
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps({
        "synthetic": True, "seed": config["seed"], "period": config["period"],
        "config_sha256": hashlib.sha256(config_bytes).hexdigest(), "totals": totals, "files": files,
    }, indent=2, default=str) + "\n", encoding="utf-8")
    print({**totals, "file_count": len(files)})


if __name__ == "__main__":
    main()
