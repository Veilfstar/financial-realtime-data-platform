"""Publish active executable metric versions and their physical inputs to DataHub."""

import json
import os
from datetime import datetime, timezone
from urllib.request import Request, urlopen

from airflow import DAG
from airflow.decorators import task

from common import DEFAULT_ARGS, RELEASE_TAG
from physical_lineage import publish_upstreams


FINANCIAL_TERMS = {
    "authorization": ("Card Authorization", "A request to authorize payment. Count requests at authorization ID grain."),
    "settlement": ("Card Settlement", "A settled transaction. Count and value are measured at transaction ID grain."),
    "risk_signal": ("Risk Signal", "Model decisions and rule or CEP alerts are operational signals pending verification."),
    "confirmed_fraud": ("Confirmed Fraud", "Dispute-derived labels evaluated at the metric cutoff and after maturity."),
    "loan_portfolio": ("Loan Portfolio", "A tenant and source scoped lending portfolio with an explicit currency."),
    "quality_rule": ("Data Quality Rule", "A warehouse validation rule executed against a specific data publication."),
}


def glossary_key(metric_id):
    if metric_id.startswith("loan."):
        return "loan_portfolio"
    for token, key in (("quality", "quality_rule"), ("mature", "confirmed_fraud"), ("settled", "settlement"),
                       ("authorization", "authorization"), ("authorized", "authorization")):
        if token in metric_id:
            return key
    return "risk_signal"


with DAG("metric_metadata", schedule="@daily", start_date=datetime(2026, 10, 1), catchup=False, max_active_runs=1,
         default_args={**DEFAULT_ARGS, "depends_on_past": False}, tags=["governance", "metrics", RELEASE_TAG]) as dag:
    @task
    def register_active_versions():
        if os.getenv("AIRFLOW__DATAHUB__ENABLED", "true").lower() != "true":
            return
        from datahub.emitter.mce_builder import make_dataset_urn
        from datahub.emitter.mcp import MetadataChangeProposalWrapper
        from datahub.metadata.schema_classes import (
            AuditStampClass, DomainPropertiesClass, DomainsClass, GlossaryTermAssociationClass, GlossaryTermInfoClass,
            GlossaryTermsClass,
        )
        from datahub_airflow_plugin.hooks.datahub import DatahubRestHook

        emitter = DatahubRestHook("datahub_rest_default").make_emitter()
        for key, (label, definition) in FINANCIAL_TERMS.items():
            emitter.emit(MetadataChangeProposalWrapper(
                entityUrn=f"urn:li:glossaryTerm:financial.{key}",
                aspect=GlossaryTermInfoClass(name=label, definition=definition, termSource="INTERNAL"),
            ))
        actor = "urn:li:corpuser:datahub"
        audit = AuditStampClass(time=int(datetime.now(timezone.utc).timestamp() * 1000), actor=actor)
        for domain in ("CARD", "LOAN"):
            domain_urn = f"urn:li:domain:financial-{domain.lower()}"
            emitter.emit(MetadataChangeProposalWrapper(
                entityUrn=domain_urn, aspect=DomainPropertiesClass(name=f"Financial {domain.title()}"),
            ))
            request = Request("http://metric-api:8000/v1/metrics",
                              headers={"Authorization": f"Bearer {os.environ[f'{domain}_METRIC_TOKEN']}"})
            with urlopen(request, timeout=20) as response:
                metrics = json.load(response)
            for metric in metrics:
                name = f"{metric['id']}.v{metric['version']}"
                publish_upstreams("financial-metrics", name, metric["inputs"], f"Executable financial metric {name}.",
                                  properties={"definition_hash": metric["definition_hash"], "owner": metric["owner"],
                                              "unit": metric["unit"], "version": str(metric["version"])})
                urn = make_dataset_urn("financial-metrics", name, "PROD")
                term_urn = f"urn:li:glossaryTerm:financial.{glossary_key(metric['id'])}"
                emitter.emit(MetadataChangeProposalWrapper(entityUrn=urn, aspect=DomainsClass(domains=[domain_urn])))
                emitter.emit(MetadataChangeProposalWrapper(
                    entityUrn=urn, aspect=GlossaryTermsClass(terms=[GlossaryTermAssociationClass(urn=term_urn)],
                                                            auditStamp=audit),
                ))

    register_active_versions()
