"""Emit catalog lineage for serving components that run outside Spark."""

import os


def publish_upstreams(platform, name, inputs, description, *, properties=None):
    if os.getenv("AIRFLOW__DATAHUB__ENABLED", "true").lower() != "true":
        return
    from datahub.emitter.mce_builder import make_dataset_urn
    from datahub.emitter.mcp import MetadataChangeProposalWrapper
    from datahub.metadata.schema_classes import (
        DatasetLineageTypeClass,
        DatasetPropertiesClass,
        OwnerClass,
        OwnershipClass,
        OwnershipTypeClass,
        UpstreamClass,
        UpstreamLineageClass,
    )
    from datahub_airflow_plugin.hooks.datahub import DatahubRestHook

    emitter = DatahubRestHook("datahub_rest_default").make_emitter()
    downstream = make_dataset_urn(platform, name, "PROD")
    emitter.emit(MetadataChangeProposalWrapper(
        entityUrn=downstream, aspect=DatasetPropertiesClass(name=name, description=description,
                                                           customProperties=properties or {}),
    ))
    emitter.emit(MetadataChangeProposalWrapper(
        entityUrn=downstream, aspect=OwnershipClass(owners=[
            OwnerClass(owner="urn:li:corpuser:datahub", type=OwnershipTypeClass.TECHNICAL_OWNER),
        ]),
    ))
    emitter.emit(MetadataChangeProposalWrapper(
        entityUrn=downstream, aspect=UpstreamLineageClass(upstreams=[
            UpstreamClass(dataset=make_dataset_urn(engine, table, "PROD"), type=DatasetLineageTypeClass.TRANSFORMED)
            for engine, table in inputs
        ]),
    ))
