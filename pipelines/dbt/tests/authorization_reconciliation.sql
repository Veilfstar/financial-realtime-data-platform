{{ config(tags=['card_events']) }}

with actual as (
    select auth_id, amount_vnd, business_date
    from {{ ref('fact_authorization') }}
), expected as (
    select auth_id, amount_vnd, business_date
    from {{ source('silver', 'stg_authorizations') }}
)
select coalesce(a.auth_id, e.auth_id) as auth_id
from actual a
full outer join expected e on a.auth_id = e.auth_id
where a.auth_id is null or e.auth_id is null
   or not (a.amount_vnd <=> e.amount_vnd)
   or not (a.business_date <=> e.business_date)
