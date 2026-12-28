with
    performance as (

        select
            user_id,

            count(*) as total_orders,

            count(*) filter (where is_delivered) as delivered_orders,

            count(*) filter (where is_cancelled) as cancelled_orders,

            count(*) filter (where has_promotion) as promotional_orders,

            count(distinct restaurant_id) filter (
                where is_delivered
            ) as distinct_restaurants,

            min(placed_at) as first_order_at,
            max(placed_at) as last_order_at,

            sum(total_amount) filter (where is_delivered) as total_customer_spend,

            sum(discount_amount) filter (where is_delivered) as total_discounts,

            round(avg(total_amount) filter (where is_delivered), 2) as avg_order_value

        from {{ ref('fct_orders') }}
        group by user_id

    )

select
    users.user_id,
    users.city,
    users.signup_date,
    users.account_status,

    performance.* exclude (user_id),

    coalesce(performance.delivered_orders, 0) > 1 as is_repeat_customer,

    round(
        100.0 * performance.promotional_orders / nullif(performance.total_orders, 0), 2
    ) as promotional_order_rate_pct,

    case
        when coalesce(performance.delivered_orders, 0) = 0
        then 'No completed orders'
        when performance.delivered_orders = 1
        then 'One-time customer'
        else 'Repeat customer'
    end as customer_segment

from {{ ref('dim_users') }} users
left join performance using (user_id)
