{{ config(tags=['card_events'], materialized='incremental', incremental_strategy='merge', unique_key='auth_id') }}

select
    auth_id, card_id, merchant_id, channel, amount_vnd, business_date, geo_unit,
    auth_ts, received_ts as first_received_ts, last_received_ts, kafka_partition, kafka_offset
from {{ source('silver', 'stg_authorizations') }}
