"""Build, identify, deploy, and roll back the local extension images."""

import argparse
import hashlib
import json
import re
import subprocess
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
COMPOSE = ["docker", "compose", "-f", "infra/docker-compose.yaml", "-f", "infra/compose.extensions.yaml",
           "-f", "infra/compose.loans.yaml"]
IMAGES = {"metric-api": "fraud-metric-api", "control-api": "fraud-control-api",
          "platform-exporter": "fraud-platform-exporter"}
PROFILES = [arg for profile in ("core", "batch", "control", "metrics", "doris", "monitor")
            for arg in ("--profile", profile)]


def run(args, *, capture=False):
    return subprocess.run(args, cwd=ROOT, check=True, text=True, capture_output=capture).stdout


def atomic_write(path, value):
    staged = path.with_suffix(path.suffix + ".pending")
    staged.write_text(value, encoding="utf-8")
    staged.replace(path)


def publish(version, directory):
    manifest = directory / "manifest.json"
    if manifest.exists():
        print(manifest.read_text(encoding="utf-8"))
        return
    directory.mkdir(parents=True, exist_ok=True)
    run([*COMPOSE, "--profile", "*", "build", "--build-arg", f"FINANCIAL_RELEASE_SHA={version}", *IMAGES])
    images = {}
    for image in IMAGES.values():
        tag = f"{image}:{version}"
        run(["docker", "tag", f"{image}:latest", tag])
        images[tag] = run(["docker", "image", "inspect", "--format", "{{.Id}}", tag], capture=True).strip()
    override = directory / "compose.release.json"
    tags = {service: {"image": f"{image}:{version}"} for service, image in IMAGES.items()}
    tags["metric-registry-init"] = tags["metric-api"]
    atomic_write(override, json.dumps({"services": tags}, indent=2) + "\n")
    config = run([*COMPOSE, "-f", str(override), "--profile", "*", "config", "--hash=*"], capture=True)
    record = json.dumps({"release": version, "compose_sha256": hashlib.sha256(config.encode()).hexdigest(),
                         "images": images}, indent=2) + "\n"
    atomic_write(manifest, record)
    print(record)


def activate(directory):
    record = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
    for tag, expected_digest in record["images"].items():
        digest = run(["docker", "image", "inspect", "--format", "{{.Id}}", tag], capture=True).strip()
        if digest != expected_digest:
            raise RuntimeError(f"Image digest does not match the release manifest for {tag}")
    override = directory / "compose.release.json"
    run([*COMPOSE, "-f", str(override), *PROFILES, "up", "-d", "--no-build", "--pull", "never",
         "--wait", "--wait-timeout", "180", *IMAGES])
    atomic_write(directory.parent / "current", record["release"] + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("publish", "activate", "rollback"))
    parser.add_argument("release")
    options = parser.parse_args()
    if not re.fullmatch(r"[a-f0-9]{7,64}", options.release):
        parser.error("release must be a hexadecimal source identifier")
    directory = ROOT / "data" / "releases" / options.release
    if options.action == "publish":
        publish(options.release, directory)
    else:
        activate(directory)


if __name__ == "__main__":
    main()
