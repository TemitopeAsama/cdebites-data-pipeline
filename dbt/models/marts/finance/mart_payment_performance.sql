select
    date_key,
    cast(created_at as date) as payment_date,
    payment_method,
    currency,

    count(*) as total_attempts,
    count(distinct order_id) as distinct_orders,

    count(*) filter (where is_successful) as successful_attempts,

    count(*) filter (where is_failed) as failed_attempts,

    sum(amount) as total_attempted_amount,
    sum(successful_payment_amount) as successful_payment_amount,

    coalesce(sum(amount) filter (where is_failed), 0) as failed_payment_amount,

    round(
        100.0 * count(*) filter (where is_successful) / nullif(count(*), 0), 2
    ) as payment_success_rate_pct

from {{ ref('fct_payments') }}
group by 1, 2, 3, 4
