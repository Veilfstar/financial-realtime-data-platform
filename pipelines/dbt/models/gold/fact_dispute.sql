select dispute_id, transaction_id, reported_ts, reason_code, is_confirmed_fraud
from {{ card_reference('disputes') }}
