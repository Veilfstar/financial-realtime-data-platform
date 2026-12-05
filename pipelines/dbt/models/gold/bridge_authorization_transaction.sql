-- The original demo generator assigns a common counter. Keep this mapping isolated
-- from the facts so an external settlement source can provide its own relationship.
{{ config(tags=['card_link']) }}

select
    a.auth_id,
    t.transaction_id,
    a.business_date,
    'card_demo_generator_counter_v1' as link_origin
from {{ ref('fact_authorization') }} as a
join {{ ref('fact_transaction') }} as t
    on t.transaction_id = concat('txn_', substring(a.auth_id, 6))
   and a.card_id = t.card_id
   and a.merchant_id = t.merchant_id
   and a.amount_vnd = t.amount_vnd
   and a.auth_ts = cast(date_trunc('MILLISECOND', t.txn_ts) as timestamp_ntz)
where a.auth_id rlike '^auth_[0-9a-f]+$'
