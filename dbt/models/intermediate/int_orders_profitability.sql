with
    orders as (select * from {{ ref('int_orders_enriched') }}),

    commissions as (select * from {{ ref('int_orders_commissions') }}),

    delivery_costs as (select * from {{ ref('int_orders_delivery_costs') }}),

    financials as (

        select
            orders.order_id,
            orders.restaurant_id,
            orders.courier_id,
            orders.user_id,
            orders.order_status,
            orders.placed_at,
            orders.delivered_at,
            orders.subtotal_amount,
            orders.total_amount,
            orders.delivery_fee,
            orders.discount_amount,
            orders.approved_refund_amount,

            commissions.commission_pct,
            commissions.commission_amount,

            delivery_costs.allocated_base_cost,
            coalesce(delivery_costs.has_shift_coverage, false) as has_shift_coverage,

            case
                when orders.delivered_at is not null
                then commissions.commission_amount + orders.delivery_fee
            end as estimated_platform_revenue

        from orders
        left join commissions using (order_id)
        left join delivery_costs using (order_id)

    )

select
    *,

    estimated_platform_revenue
    - discount_amount
    - approved_refund_amount as estimated_contribution_before_delivery,

    case
        when has_shift_coverage
        then
            estimated_platform_revenue
            - discount_amount
            - approved_refund_amount
            - allocated_base_cost
    end as estimated_contribution_profit

from financials
