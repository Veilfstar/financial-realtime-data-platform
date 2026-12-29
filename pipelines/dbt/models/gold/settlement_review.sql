-- One row per transaction. Candidate links are for review only.
{{ config(tags=['card_link'], materialized='table') }}

with transactions as (
    select transaction_id, txn_ts, card_id, merchant_id, amount_vnd, status
    from {{ source('silver', 'stg_transactions') }}
), candidates as (
    select t.transaction_id, a.auth_id, a.amount_vnd as authorized_vnd,
           unix_timestamp(t.txn_ts) - unix_timestamp(a.auth_ts) as lag_seconds,
           count(*) over (partition by t.transaction_id) as candidate_count,
           count(*) over (partition by a.auth_id) as transaction_count
    from transactions t
    join {{ ref('fact_authorization') }} a
      on t.card_id = a.card_id and t.merchant_id = a.merchant_id
     and a.auth_ts <= t.txn_ts
     and unix_timestamp(t.txn_ts) - unix_timestamp(a.auth_ts) <= {{ var('review_seconds', 86400) }}
     and abs(t.amount_vnd - a.amount_vnd) * 10000 <= a.amount_vnd * {{ var('review_bps', 500) }}
    where t.status = 'settled'
), summary as (
    select transaction_id, max(candidate_count) as candidates,
           max(transaction_count) as uses_of_auth, max(auth_id) as candidate_id,
           max(authorized_vnd) as authorized_vnd, max(lag_seconds) as lag_seconds
    from candidates group by transaction_id
)
select t.transaction_id, t.txn_ts, t.status, t.amount_vnd,
       coalesce(s.candidates, 0) as candidate_count,
       b.auth_id as confirmed_auth_id,
       case when b.auth_id is null and s.candidates = 1 then s.candidate_id end as review_auth_id,
       case when s.candidates = 1 then t.amount_vnd - s.authorized_vnd end as difference_vnd,
       case when s.candidates = 1 then s.lag_seconds end as lag_seconds,
       case when t.status = 'reversed' then 'reversed'
            when t.status <> 'settled' or t.status is null then 'unknown_status'
            when b.auth_id is not null then 'confirmed'
            when s.transaction_id is null then 'unmatched'
            when s.candidates > 1 then 'ambiguous'
            when s.uses_of_auth > 1 then 'shared_authorization'
            else 'tolerance_review' end as review_status
from transactions t
left join {{ ref('bridge_authorization_transaction') }} b on b.transaction_id = t.transaction_id
left join summary s on s.transaction_id = t.transaction_id
