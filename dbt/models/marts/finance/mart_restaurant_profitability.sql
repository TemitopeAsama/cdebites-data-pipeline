with
    financials as (

        select
            restaurant_id,

            count(*) as total_orders,
            count(*) filter (where is_delivered) as delivered_orders,

            sum(subtotal_amount) filter (where is_delivered) as gross_merchandise_value,

            sum(commission_amount) filter (where is_delivered) as commission_revenue,

            sum(estimated_platform_revenue) as platform_revenue,

            sum(discount_amount) filter (where is_delivered) as total_discounts,

            sum(approved_refund_amount) filter (where is_delivered) as approved_refunds,

            sum(allocated_base_cost) as allocated_delivery_cost,

            sum(estimated_contribution_before_delivery) as contribution_before_delivery,

            sum(estimated_contribution_profit) as covered_contribution_profit,

            count(estimated_contribution_profit) as orders_with_profit_estimate

        from {{ ref('fct_orders') }}
        group by restaurant_id

    )

select
    restaurants.restaurant_id,
    restaurants.restaurant_name,
    restaurants.city,
    restaurants.cuisine_type,
    restaurants.is_active,

    financials.* exclude (restaurant_id),

    round(
        100.0
        * financials.orders_with_profit_estimate
        / nullif(financials.delivered_orders, 0),
        2
    ) as profit_coverage_pct

from {{ ref('dim_restaurants') }} restaurants
left join financials using (restaurant_id)
