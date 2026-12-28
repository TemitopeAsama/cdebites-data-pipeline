with
    performance as (

        select
            campaign_promo_id,

            count(*) as total_promotional_orders,
            count(distinct user_id) as unique_customers,

            count(*) filter (where is_delivered) as delivered_orders,

            count(*) filter (where is_cancelled) as cancelled_orders,

            count(*) filter (
                where not meets_minimum_subtotal
            ) as minimum_subtotal_violations,

            count(*) filter (
                where not is_within_campaign_period
            ) as campaign_period_violations,

            sum(discount_amount) as total_recorded_discounts,

            sum(discount_amount) filter (
                where is_delivered
            ) as delivered_order_discounts,

            sum(subtotal_amount) filter (where is_delivered) as gross_merchandise_value,

            sum(estimated_platform_revenue) as platform_revenue,

            round(avg(total_amount) filter (where is_delivered), 2) as avg_order_value,

            sum(estimated_contribution_profit) as covered_contribution_profit,

            count(estimated_contribution_profit) as orders_with_profit_estimate

        from {{ ref('fct_orders') }}
        where campaign_promo_id is not null
        group by campaign_promo_id

    )

select
    promotions.*,
    performance.* exclude (campaign_promo_id),

    round(
        100.0
        * performance.delivered_orders
        / nullif(performance.total_promotional_orders, 0),
        2
    ) as delivery_completion_rate_pct,

    round(
        100.0
        * performance.minimum_subtotal_violations
        / nullif(performance.total_promotional_orders, 0),
        2
    ) as minimum_subtotal_violation_rate_pct,

    round(
        100.0
        * performance.orders_with_profit_estimate
        / nullif(performance.delivered_orders, 0),
        2
    ) as profit_coverage_pct

from {{ ref('dim_promotions') }} promotions
left join performance using (campaign_promo_id)
