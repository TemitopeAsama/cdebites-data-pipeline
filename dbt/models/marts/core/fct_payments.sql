-- A retry in Airflow doesn't mean the customer tried to pay twice.
with
    payments as (
        select
            *,
            row_number() over (
                partition by order_id order by created_at, payment_id
            ) as payment_attempt_number
        from {{ ref('stg_payments') }}
    )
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
    payments.attempt_number as ingestion_attempt_number,
    payments.payment_attempt_number,

    payments.payment_status = 'succeeded' as is_successful,
    payments.payment_status = 'failed' as is_failed,
    payments.payment_attempt_number > 1 as is_retry,

    case
        when payments.payment_status = 'succeeded' then payments.amount else 0
    end as successful_payment_amount,

    payments.created_at,
    payments.updated_at

from payments
left join {{ ref('fct_orders') }} orders using (order_id)
