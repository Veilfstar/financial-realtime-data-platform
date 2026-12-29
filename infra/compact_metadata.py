"""Render a fresh-install Compose variant with shared metadata PostgreSQL."""
from pathlib import Path
import yaml

ROOT = Path(__file__).resolve().parent
DATABASES = ("airflow-db", "metastore-db", "ml-db", "datahub-db")


def compact(config):
    services = config["services"]
    profiles = []
    passwords = {}
    for name in DATABASES:
        old = services.pop(name)
        profiles.extend(old["profiles"])
        passwords[name.replace("-", "_").upper() + "_PASSWORD"] = old["environment"]["POSTGRES_PASSWORD"]
        config["volumes"].pop(name.replace("-", "_") + "_data")
    for service in services.values():
        deps = service.get("depends_on", {})
        for name in DATABASES:
            if name in deps:
                deps["metadata-db"] = deps.pop(name)
    config["volumes"]["metadata_data"] = None
    services["metadata-db"] = {
        "image": "postgres:16-alpine", "profiles": profiles,
        "environment": {**passwords, "POSTGRES_PASSWORD": "${METADATA_ADMIN_PASSWORD:?run infra/make_env.py}"},
        "networks": {"default": {"aliases": list(DATABASES)}},
        "ports": ["127.0.0.1:5434:5432"],
        "volumes": ["metadata_data:/var/lib/postgresql/data",
                    "./conf/metadata.sql:/docker-entrypoint-initdb.d/010_metadata.sql:ro"],
        "healthcheck": {"test": ["CMD-SHELL", "pg_isready -h 127.0.0.1 -U postgres"],
                        "interval": "5s", "retries": 20},
    }
    return config


if __name__ == "__main__":
    base = yaml.safe_load((ROOT / "docker-compose.yaml").read_text(encoding="utf8"))
    (ROOT / "compose.compact.generated.yaml").write_text(
        yaml.safe_dump(compact(base), sort_keys=False), encoding="utf8")
