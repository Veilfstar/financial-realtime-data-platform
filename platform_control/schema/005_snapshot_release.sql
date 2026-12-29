CREATE TABLE IF NOT EXISTS control.snapshot_release (
    release_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    business_date date NOT NULL,
    native_run_id text NOT NULL,
    root_uri text NOT NULL UNIQUE,
    versions jsonb NOT NULL,
    published_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (business_date, native_run_id)
);
CREATE INDEX IF NOT EXISTS snapshot_release_day ON control.snapshot_release (business_date, release_id DESC);
