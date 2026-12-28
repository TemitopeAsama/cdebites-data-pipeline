select
    date_key,
    cast(placed_at as date) as order_date,

    count(*) as total_orders,
    count(*) filter (where is_delivered) as delivered_orders,

    sum(subtotal_amount) filter (where is_delivered) as gross_merchandise_value,

    sum(total_amount) filter (where is_delivered) as delivered_order_value,

    sum(commission_amount) filter (where is_delivered) as commission_revenue,

    sum(delivery_fee) filter (where is_delivered) as delivery_fee_revenue,

    sum(estimated_platform_revenue) as platform_revenue,

    sum(discount_amount) filter (where is_delivered) as total_discounts,

    sum(approved_refund_amount) filter (where is_delivered) as approved_refunds,

    sum(allocated_base_cost) as allocated_delivery_cost,

    sum(estimated_contribution_before_delivery) as contribution_before_delivery,

    sum(estimated_contribution_profit) as covered_contribution_profit,

    count(estimated_contribution_profit) as orders_with_profit_estimate,

    round(
        100.0
        * count(estimated_contribution_profit)
        / nullif(count(*) filter (where is_delivered), 0),
        2
    ) as profit_coverage_pct

from {{ ref('fct_orders') }}
group by 1, 2
