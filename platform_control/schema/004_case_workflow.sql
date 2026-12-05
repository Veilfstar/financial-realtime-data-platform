CREATE TABLE IF NOT EXISTS risk.risk_case (
    case_id uuid PRIMARY KEY,
    state text NOT NULL CHECK (state IN ('OPEN','IN_REVIEW','CONFIRMED','DISMISSED','CLOSED')),
    revision integer NOT NULL CHECK (revision >= 0),
    opened_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS risk.case_alert_link (
    alert_id text PRIMARY KEY,
    case_id uuid NOT NULL REFERENCES risk.risk_case (case_id)
);

CREATE TABLE IF NOT EXISTS risk.case_action (
    case_id uuid REFERENCES risk.risk_case (case_id),
    revision integer NOT NULL,
    actor text NOT NULL,
    action text NOT NULL,
    action_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (case_id, revision)
);

CREATE TABLE IF NOT EXISTS risk.case_feedback (
    case_id uuid PRIMARY KEY REFERENCES risk.risk_case (case_id),
    verdict text NOT NULL CHECK (verdict IN ('CONFIRMED','DISMISSED')),
    reason_code text NOT NULL,
    observed_at timestamptz NOT NULL DEFAULT now(),
    provenance text NOT NULL DEFAULT 'synthetic_case_review' CHECK (provenance = 'synthetic_case_review')
);

CREATE TABLE IF NOT EXISTS risk.case_event (
    event_id text PRIMARY KEY,
    case_id text NOT NULL,
    alert_id text NOT NULL,
    revision integer NOT NULL,
    state text NOT NULL,
    reason_code text,
    provenance text NOT NULL,
    event_time timestamptz NOT NULL DEFAULT now()
);
