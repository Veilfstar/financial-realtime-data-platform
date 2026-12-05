CREATE SCHEMA IF NOT EXISTS semantic;

CREATE TABLE IF NOT EXISTS semantic.metric_definition (
    metric_id text NOT NULL,
    version integer NOT NULL CHECK (version > 0),
    owner text NOT NULL,
    definition_json jsonb NOT NULL,
    checksum text NOT NULL,
    published_at timestamptz NOT NULL DEFAULT current_timestamp,
    PRIMARY KEY (metric_id, version)
);

CREATE TABLE IF NOT EXISTS semantic.active_metric (
    metric_id text PRIMARY KEY,
    version integer NOT NULL,
    FOREIGN KEY (metric_id, version) REFERENCES semantic.metric_definition (metric_id, version)
);

CREATE TABLE IF NOT EXISTS semantic.metric_activation (
    activation_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    metric_id text NOT NULL,
    version integer NOT NULL,
    activated_at timestamptz NOT NULL DEFAULT current_timestamp,
    actor text NOT NULL DEFAULT current_user,
    FOREIGN KEY (metric_id, version) REFERENCES semantic.metric_definition (metric_id, version)
);

CREATE TABLE IF NOT EXISTS semantic.source_publication (
    metric_id text NOT NULL,
    business_date date NOT NULL,
    source_version text NOT NULL,
    published_at timestamptz NOT NULL DEFAULT current_timestamp,
    PRIMARY KEY (metric_id, business_date)
);
