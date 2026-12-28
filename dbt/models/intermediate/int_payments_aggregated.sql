with
    payments as (select * from {{ ref('stg_payments') }}),

    aggregated as (

        select
            order_id,
            count(*) as payment_attempt_count,
            count(distinct currency) as currency_count,

            case when count(distinct currency) = 1 then max(currency) end as currency,

            first(created_at order by created_at) as first_payment_at,
            max(created_at) as last_payment_at

        from payments
        group by order_id

    )

select *
from aggregated
