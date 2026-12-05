"""Prepare local Fineract demo credentials and the read-only metric connection."""

import secrets
from pathlib import Path
from urllib.parse import quote

from make_env import ENV_FILE, read_env

LOANS = Path(__file__).resolve().parents[1] / "extensions" / "loan-analytics"


def main():
    target = LOANS / ".env"
    root = read_env()
    if not target.exists():
        env = read_env(LOANS / ".env.example")
        for key in env:
            if key.endswith("_PASSWORD") or key == "SUPERSET_SECRET_KEY":
                env[key] = secrets.token_hex(24)
        env.update(SOURCE_DB_HOST="fineract-db", SOURCE_DB_HOST_PORT="5432",
                   SOURCE_DB_CONTAINER="fineract-bi-fineract-db")
        env["FBI_SHARED_SECRET_REFS"] += ",env:FBI_SRC_DEFAULT_PASSWORD"
        env["LOAN_RUNNER_TOKEN"] = root["LOAN_RUNNER_TOKEN"]
        env["CARD_TRINO_URI"] = "trino://financial_metrics@trino:8080/delta/gold"
        auth = quote(root["DORIS_READER_PASSWORD"], safe="")
        env["CARD_DORIS_URI"] = f"mysql+pymysql://financial_reader:{auth}@doris:9030/financial_rt"
        with target.open("x", encoding="utf-8", newline="\n") as output:
            output.writelines(f"{key}={value}\n" for key, value in env.items())
    env = read_env(target)
    if env.get("LOAN_RUNNER_TOKEN") != root["LOAN_RUNNER_TOKEN"]:
        raise ValueError("Loan and platform runner tokens must match")
    reader_password = quote(root["DORIS_READER_PASSWORD"], safe="")
    bi_settings = {"CARD_TRINO_URI": "trino://financial_metrics@trino:8080/delta/gold",
                   "CARD_DORIS_URI": f"mysql+pymysql://financial_reader:{reader_password}@doris:9030/financial_rt"}
    with target.open("a", encoding="utf-8", newline="\n") as config:
        config.writelines(f"{key}={value}\n" for key, value in bi_settings.items() if key not in env)
        if "SUPERSET_CARD_ANALYST_PASSWORD" not in env:
            config.write(f"SUPERSET_CARD_ANALYST_PASSWORD={secrets.token_hex(24)}\n")
    auth = f"{quote(env['WAREHOUSE_READER_USER'], safe='')}:{quote(env['WAREHOUSE_READER_PASSWORD'], safe='')}"
    settings = {
        "LOAN_READ_DSN": f"postgresql://{auth}@loan-warehouse:5432/{env['WAREHOUSE_DB_NAME']}",
        "LOAN_TENANT_ID": env["TENANT_ID"],
        "LOAN_SOURCE_ID": env.get("SOURCE_ID", "default"),
    }
    with ENV_FILE.open("a", encoding="utf-8", newline="\n") as config:
        config.writelines(f"{key}={value}\n" for key, value in settings.items() if key not in root)
    print("Fineract demo credentials and metric connection are configured.")


if __name__ == "__main__":
    main()
