-- Trino. A single tenant/source scope per report, with no customer identity inference.
with loans as (
    select business_date, currency,
           sum(cast(json_extract_scalar(payload, '$.gross_loan_portfolio') as decimal(38, 6))) as portfolio,
           sum(cast(json_extract_scalar(payload, '$.npa_outstanding_amount') as decimal(38, 6))) as npa
    from delta.gold.loan_snapshot
    where mart = 'portfolio_health' and tenant_id = ? and source_id = ? and currency = ?
    group by business_date, currency
), cards as (
    select cast(txn_ts as date) as business_date, sum(amount_vnd) as card_volume_vnd
    from delta.gold.fact_transaction group by 1
)
select l.*, c.card_volume_vnd from loans l
left join cards c on c.business_date = l.business_date order by l.business_date
