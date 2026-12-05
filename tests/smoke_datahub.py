import json

from datahub.emitter.mce_builder import make_dataset_urn
from datahub.ingestion.graph.client import DataHubGraph, DatahubClientConfig
from datahub.metadata.schema_classes import AssertionRunEventClass, OwnershipClass, SchemaMetadataClass, UpstreamLineageClass


graph = DataHubGraph(DatahubClientConfig(server="http://datahub-gms:8080"))
assets = {
    ("kafka", "card_authorizations"): [],
    ("kafka", "card.cdc.accounts"): [("postgres", "core_banking.public.accounts")],
    ("kafka", "warehouse.auth.v1"): [("kafka", "card_authorizations")],
    ("doris", "financial_rt.dwd_card_auth_detail"): [("kafka", "warehouse.auth.v1")],
}

for (platform, name), inputs in assets.items():
    urn = make_dataset_urn(platform, name, "PROD")
    if not inputs:
        assert graph.exists(urn), urn
        print(json.dumps({"asset": urn, "registered": True}))
        continue
    lineage = graph.get_aspect(urn, UpstreamLineageClass)
    owner = graph.get_aspect(urn, OwnershipClass)
    expected = {make_dataset_urn(engine, dataset, "PROD") for engine, dataset in inputs}
    assert lineage and {edge.dataset for edge in lineage.upstreams} == expected, urn
    assert owner and [record.owner for record in owner.owners] == ["urn:li:corpuser:datahub"], urn
    print(json.dumps({"asset": urn, "upstreams": sorted(expected), "owner": owner.owners[0].owner}))

source = make_dataset_urn("postgres", "core_banking.public.accounts", "PROD")
schema = graph.get_aspect(source, SchemaMetadataClass)
assert schema and any(field.fieldPath == "account_id" for field in schema.fields), source
print(json.dumps({"asset": source, "columns": len(schema.fields)}))

quality = []
for urn in graph.get_urns_by_filter(entity_types=["assertion"], batch_size=50):
    result = graph.get_latest_timeseries_value(urn, AssertionRunEventClass, {})
    if result and result.result and result.result.type in ("SUCCESS", "FAILURE"):
        quality.append((urn, result.result.type))
assert any(status == "SUCCESS" for _, status in quality), quality
print(json.dumps({"quality_events": len(quality), "success": sum(status == "SUCCESS" for _, status in quality)}))
