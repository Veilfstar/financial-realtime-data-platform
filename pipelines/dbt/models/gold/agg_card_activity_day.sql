select
    cast(txn_ts as date) as business_date,
    card_id,
    count(*) as settled_count,
    sum(amount_vnd) as settled_amount_vnd
from {{ ref('fact_transaction') }}
group by cast(txn_ts as date), card_id
