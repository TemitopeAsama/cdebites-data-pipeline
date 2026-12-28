select
    payments.payment_id,
    payments.order_id,
    orders.user_id,
    orders.restaurant_id,

    cast(strftime(cast(payments.created_at as date), '%Y%m%d') as integer) as date_key,

    hour(payments.created_at) * 100 + minute(payments.created_at) as time_key,

    payments.payment_method,
    payments.payment_status,
    payments.currency,
    payments.amount,
    payments.provider_txn_ref,
    payments.attempt_number,

    payments.payment_status = 'succeeded' as is_successful,
    payments.payment_status = 'failed' as is_failed,
    payments.attempt_number > 1 as is_retry,

    case
        when payments.payment_status = 'succeeded' then payments.amount else 0
    end as successful_payment_amount,

    payments.created_at,
    payments.updated_at

from {{ ref('stg_payments') }} payments
left join {{ ref('fct_orders') }} orders using (order_id)
