select account_id, customer_id, account_type, open_ts, status, credit_limit
from {{ card_reference('accounts') }}
