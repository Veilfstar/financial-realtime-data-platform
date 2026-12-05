CREATE DATABASE IF NOT EXISTS financial_rt;
USE financial_rt;

CREATE TABLE IF NOT EXISTS dwd_card_auth_detail (
    auth_id VARCHAR(64) NOT NULL,
    card_id VARCHAR(64) NOT NULL,
    merchant_id VARCHAR(64) NOT NULL,
    amount_vnd BIGINT NOT NULL,
    channel VARCHAR(16) NOT NULL,
    geo_city VARCHAR(200),
    event_ts DATETIME(3) NOT NULL,
    received_ts DATETIME(3) NOT NULL,
    business_date DATE NOT NULL,
    source_partition INT NOT NULL,
    source_offset BIGINT NOT NULL,
    schema_version INT NOT NULL,
    row_sequence BIGINT NOT NULL
)
UNIQUE KEY(auth_id)
DISTRIBUTED BY HASH(auth_id) BUCKETS 8
PROPERTIES ("replication_num"="1", "enable_unique_key_merge_on_write"="true", "function_column.sequence_col"="row_sequence");

CREATE TABLE IF NOT EXISTS dwd_app_event_detail (
    event_id VARCHAR(64) NOT NULL,
    session_id VARCHAR(64) NOT NULL,
    app_event_type VARCHAR(64) NOT NULL,
    amount_vnd BIGINT,
    transfer_type VARCHAR(32),
    result VARCHAR(32),
    event_ts DATETIME(3) NOT NULL,
    received_ts DATETIME(3) NOT NULL,
    business_date DATE NOT NULL,
    source_partition INT NOT NULL,
    source_offset BIGINT NOT NULL,
    schema_version INT NOT NULL,
    row_sequence BIGINT NOT NULL
)
UNIQUE KEY(event_id)
DISTRIBUTED BY HASH(event_id) BUCKETS 8
PROPERTIES ("replication_num"="1", "enable_unique_key_merge_on_write"="true", "function_column.sequence_col"="row_sequence");

CREATE TABLE IF NOT EXISTS dwd_risk_decision_detail (
    decision_id VARCHAR(64) NOT NULL,
    auth_id VARCHAR(64) NOT NULL,
    card_id VARCHAR(64),
    decision VARCHAR(16) NOT NULL,
    score DOUBLE,
    model_version VARCHAR(80),
    strategy_version VARCHAR(80) NOT NULL,
    fallback BOOLEAN,
    event_ts DATETIME(3) NOT NULL,
    business_date DATE NOT NULL,
    source_partition INT NOT NULL,
    source_offset BIGINT NOT NULL,
    schema_version INT NOT NULL,
    row_sequence BIGINT NOT NULL
)
UNIQUE KEY(decision_id)
DISTRIBUTED BY HASH(decision_id) BUCKETS 8
PROPERTIES ("replication_num"="1", "enable_unique_key_merge_on_write"="true", "function_column.sequence_col"="row_sequence");

CREATE TABLE IF NOT EXISTS dwd_fraud_alert_detail (
    alert_id VARCHAR(64) NOT NULL,
    auth_id VARCHAR(64),
    session_id VARCHAR(64),
    rule_id VARCHAR(64),
    rule_version VARCHAR(64),
    pattern VARCHAR(64),
    amount_vnd BIGINT,
    event_ts DATETIME(3) NOT NULL,
    business_date DATE NOT NULL,
    source_partition INT NOT NULL,
    source_offset BIGINT NOT NULL,
    schema_version INT NOT NULL,
    row_sequence BIGINT NOT NULL
)
UNIQUE KEY(alert_id)
DISTRIBUTED BY HASH(alert_id) BUCKETS 8
PROPERTIES ("replication_num"="1", "enable_unique_key_merge_on_write"="true", "function_column.sequence_col"="row_sequence");

CREATE VIEW IF NOT EXISTS dws_card_risk_5min AS
SELECT card_id, minute_floor(event_ts, 5) AS window_start, count(*) AS auth_count, sum(amount_vnd) AS auth_amount_vnd
FROM dwd_card_auth_detail GROUP BY card_id, minute_floor(event_ts, 5);

CREATE VIEW IF NOT EXISTS dws_merchant_auth_hour AS
SELECT merchant_id, date_trunc(event_ts, 'hour') AS window_start, count(*) AS auth_count, sum(amount_vnd) AS auth_amount_vnd
FROM dwd_card_auth_detail GROUP BY merchant_id, date_trunc(event_ts, 'hour');

CREATE VIEW IF NOT EXISTS ads_trade_monitor_min AS
SELECT date_trunc(event_ts, 'minute') AS minute_start, channel, count(*) AS auth_count, sum(amount_vnd) AS auth_amount_vnd
FROM dwd_card_auth_detail GROUP BY date_trunc(event_ts, 'minute'), channel;

CREATE VIEW IF NOT EXISTS ads_risk_monitor_hour AS
SELECT date_trunc(event_ts, 'hour') AS hour_start, strategy_version, decision, count(*) AS decision_count
FROM dwd_risk_decision_detail GROUP BY date_trunc(event_ts, 'hour'), strategy_version, decision;

CREATE TABLE IF NOT EXISTS dim_card_current (
    card_id VARCHAR(64) NOT NULL,
    account_id VARCHAR(64) NOT NULL,
    card_type VARCHAR(32),
    network VARCHAR(32),
    account_type VARCHAR(32),
    status VARCHAR(32),
    source_version BIGINT NOT NULL
)
UNIQUE KEY(card_id)
DISTRIBUTED BY HASH(card_id) BUCKETS 8
PROPERTIES ("replication_num"="1", "enable_unique_key_merge_on_write"="true");

CREATE TABLE IF NOT EXISTS dim_merchant_current (
    merchant_id VARCHAR(64) NOT NULL,
    merchant_name VARCHAR(256),
    mcc VARCHAR(32),
    is_online BOOLEAN,
    merchant_unit VARCHAR(100),
    country VARCHAR(16),
    source_version BIGINT NOT NULL
)
UNIQUE KEY(merchant_id)
DISTRIBUTED BY HASH(merchant_id) BUCKETS 8
PROPERTIES ("replication_num"="1", "enable_unique_key_merge_on_write"="true");

CREATE TABLE IF NOT EXISTS dws_card_risk_5min_stream (
    card_id VARCHAR(64) NOT NULL,
    window_start DATETIME NOT NULL,
    auth_count BIGINT NOT NULL,
    auth_amount_vnd BIGINT NOT NULL,
    row_sequence BIGINT NOT NULL
)
UNIQUE KEY(card_id, window_start)
DISTRIBUTED BY HASH(card_id) BUCKETS 8
PROPERTIES ("replication_num"="1", "enable_unique_key_merge_on_write"="true", "function_column.sequence_col"="row_sequence");
