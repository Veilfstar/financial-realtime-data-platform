ALTER TABLE control.data_source ADD COLUMN IF NOT EXISTS source_type text NOT NULL DEFAULT 'debezium_postgres';
ALTER TABLE control.data_source ADD COLUMN IF NOT EXISTS capture_generation integer NOT NULL DEFAULT 0;
ALTER TABLE control.data_source ADD COLUMN IF NOT EXISTS desired_state text NOT NULL DEFAULT 'RUNNING';
ALTER TABLE control.data_source ADD COLUMN IF NOT EXISTS observed_state jsonb;
ALTER TABLE control.data_source ADD COLUMN IF NOT EXISTS last_observed_at timestamptz;
ALTER TABLE control.operation ADD COLUMN IF NOT EXISTS error_code text;

CREATE TABLE IF NOT EXISTS control.pipeline_run (
    pipeline_id text NOT NULL,
    native_run_id text NOT NULL,
    business_date date,
    status text NOT NULL,
    observed_at timestamptz NOT NULL DEFAULT now(),
    interval_start timestamptz,
    interval_end timestamptz,
    error_code text,
    PRIMARY KEY (pipeline_id, native_run_id)
);

CREATE TABLE IF NOT EXISTS control.publish_record (
    dataset text NOT NULL,
    business_date date NOT NULL,
    pipeline_id text NOT NULL,
    native_run_id text NOT NULL,
    release text NOT NULL,
    quality_run_id text,
    source_versions jsonb NOT NULL DEFAULT '{}',
    published_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (dataset, business_date, native_run_id)
);

CREATE INDEX IF NOT EXISTS publish_record_freshness
    ON control.publish_record (dataset, published_at DESC);

CREATE TABLE IF NOT EXISTS control.quality_run (
    pipeline_id text NOT NULL,
    native_run_id text NOT NULL,
    suite text NOT NULL,
    business_date date NOT NULL,
    suite_version text NOT NULL,
    result_ref text NOT NULL,
    expectations integer NOT NULL,
    failures integer NOT NULL,
    evaluated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (pipeline_id, native_run_id, suite)
);

CREATE TABLE IF NOT EXISTS control.stream_state (
    native_job_id text PRIMARY KEY,
    desired_state text NOT NULL,
    observed_state text,
    configuration_hash text,
    savepoint_trigger text,
    savepoint_path text,
    previous_job_id text,
    observed_at timestamptz NOT NULL DEFAULT now()
);
