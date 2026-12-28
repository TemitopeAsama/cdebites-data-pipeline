select
    date_key,
    cast(placed_at as date) as order_date,

    count(*) as total_orders,
    count(distinct user_id) as unique_customers,

    count(*) filter (where is_delivered) as delivered_orders,

    count(*) filter (where is_cancelled) as cancelled_orders,

    count(*) filter (where not is_delivered and not is_cancelled) as outstanding_orders,

    round(
        100.0 * count(*) filter (where is_delivered) / nullif(count(*), 0), 2
    ) as delivery_completion_rate_pct,

    round(
        100.0 * count(*) filter (where is_cancelled) / nullif(count(*), 0), 2
    ) as cancellation_rate_pct,

    round(
        avg(delivery_duration_minutes) filter (where is_delivered), 2
    ) as avg_delivery_duration_minutes,

    round(
        avg(preparation_duration_minutes) filter (where is_delivered), 2
    ) as avg_preparation_duration_minutes,

    round(
        avg(transit_duration_minutes) filter (where is_delivered), 2
    ) as avg_transit_duration_minutes,

    round(
        median(delivery_duration_minutes) filter (where is_delivered), 2
    ) as median_delivery_duration_minutes,

    round(avg(total_amount) filter (where is_delivered), 2) as avg_delivered_order_value

from {{ ref('fct_orders') }}
group by 1, 2
