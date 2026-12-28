with
    performance as (

        select
            restaurant_id,

            count(*) as total_orders,
            count(distinct user_id) as unique_customers,

            count(*) filter (where is_delivered) as delivered_orders,

            count(*) filter (where is_cancelled) as cancelled_orders,

            count(*) filter (
                where not is_delivered and not is_cancelled
            ) as outstanding_orders,

            round(
                100.0 * count(*) filter (where is_cancelled) / nullif(count(*), 0), 2
            ) as cancellation_rate_pct,

            round(
                100.0 * count(*) filter (where is_delivered) / nullif(count(*), 0), 2
            ) as delivery_completion_rate_pct,

            round(
                avg(preparation_duration_minutes) filter (where is_delivered), 2
            ) as avg_preparation_minutes,

            round(
                avg(delivery_duration_minutes) filter (where is_delivered), 2
            ) as avg_delivery_minutes,

            round(avg(total_amount) filter (where is_delivered), 2) as avg_order_value,

            sum(total_quantity) filter (where is_delivered) as total_items_sold

        from {{ ref('fct_orders') }}
        group by restaurant_id

    )

select
    restaurants.restaurant_id,
    restaurants.restaurant_name,
    restaurants.city,
    restaurants.cuisine_type,
    restaurants.is_active,

    restaurants.avg_prep_time_mins as reference_preparation_minutes,

    performance.* exclude (restaurant_id),

    round(
        performance.avg_preparation_minutes - restaurants.avg_prep_time_mins, 2
    ) as preparation_time_variance_minutes

from {{ ref('dim_restaurants') }} restaurants
left join performance using (restaurant_id)
