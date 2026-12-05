CREATE SCHEMA IF NOT EXISTS control;
CREATE TABLE IF NOT EXISTS control.operation (
    actor TEXT NOT NULL,
    request_key TEXT NOT NULL,
    action TEXT NOT NULL,
    resource TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    result JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at TIMESTAMPTZ,
    PRIMARY KEY (actor, request_key)
);
CREATE TABLE IF NOT EXISTS control.data_source (
    source_id TEXT PRIMARY KEY,
    contract_version INT NOT NULL,
    connection_ref TEXT NOT NULL,
    connector_id TEXT NOT NULL,
    registered_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
