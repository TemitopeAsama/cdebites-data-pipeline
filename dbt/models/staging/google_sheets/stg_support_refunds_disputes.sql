select
    ticket_id,
    order_id,
    lower(trim(reason)) as reason,
    cast(nullif(trim(refund_amount), '') as decimal(12, 2)) as refund_amount,
    lower(trim(status)) as status,
    timezone('UTC', cast(nullif(trim(created_at), '') as timestamptz)) as created_at,

    ingested_at,
    run_id,
    source_system,
    source_object,
    logical_date,
    attempt_number
from ({{ latest_snapshot('google_sheets', 'support_refunds_disputes') }}) as source_data
