"""Shared DataHub CLI and ingestion connection settings."""

from common import CODE

DATAHUB = "/opt/venvs/datahub/bin/datahub"
RECIPES = f"{CODE}/dags/datahub_recipes"
ENV = {
    "DATAHUB_GMS_URL": "{{ conn.datahub_rest_default.host }}",
    "DATAHUB_TELEMETRY_ENABLED": "false",
    "CORE_DB_HOST_PORT": "{{ conn.core_banking_db.host }}:{{ conn.core_banking_db.port }}",
    "CORE_DB_USER": "{{ conn.core_banking_db.login }}",
    "CORE_DB_PASSWORD": "{{ conn.core_banking_db.password }}",
    "KAFKA_BOOTSTRAP": "{{ conn.kafka_broker.host }}:{{ conn.kafka_broker.port }}",
    "DBT_TARGET": "{{ var.value.dbt_artifacts_dir }}/target",
}
