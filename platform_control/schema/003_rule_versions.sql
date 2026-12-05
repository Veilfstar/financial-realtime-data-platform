CREATE SCHEMA IF NOT EXISTS risk;

CREATE TABLE IF NOT EXISTS risk.rule_version (
    version text PRIMARY KEY,
    policy jsonb NOT NULL,
    published_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS risk.active_rule (
    singleton boolean PRIMARY KEY CHECK (singleton),
    version text NOT NULL REFERENCES risk.rule_version (version)
);
