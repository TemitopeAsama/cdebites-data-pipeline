with
    orders as (select * from {{ ref('int_orders_enriched') }}),

    profitability as (select * from {{ ref('int_orders_profitability') }}),

    promotions as (select * from {{ ref('int_orders_promotions') }})

select
    orders.order_id,
    orders.user_id,
    orders.restaurant_id,
    orders.courier_id,
    promotions.campaign_promo_id,

    cast(strftime(cast(orders.placed_at as date), '%Y%m%d') as integer) as date_key,
    hour(orders.placed_at) * 100 + minute(orders.placed_at) as time_key,

    orders.order_status,
    orders.promo_code,

    orders.placed_at,
    orders.preparing_at,
    orders.picked_up_at,
    orders.delivered_at,
    orders.cancelled_at,

    orders.order_item_count,
    orders.total_quantity,
    orders.subtotal_amount,
    orders.delivery_fee,
    orders.discount_amount,
    orders.total_amount,

    coalesce(orders.payment_attempt_count, 0) as payment_attempt_count,
    orders.approved_refund_amount,
    orders.pending_refund_amount,

    profitability.commission_amount,
    profitability.estimated_platform_revenue,
    profitability.allocated_base_cost,
    profitability.estimated_contribution_before_delivery,
    profitability.estimated_contribution_profit,
    profitability.has_shift_coverage,

    date_diff('second', orders.placed_at, orders.delivered_at)
    / 60.0 as delivery_duration_minutes,

    -- Pickup can happen a few minutes after the food is ready.
    date_diff('second', orders.preparing_at, orders.picked_up_at)
    / 60.0 as preparation_duration_minutes,

    date_diff('second', orders.picked_up_at, orders.delivered_at)
    / 60.0 as transit_duration_minutes,

    promotions.expected_discount_amount,
    promotions.meets_minimum_subtotal,
    promotions.is_within_campaign_period,

    orders.delivered_at is not null as is_delivered,
    orders.cancelled_at is not null as is_cancelled,
    orders.promo_code is not null as has_promotion

from orders
left join profitability using (order_id)
left join promotions using (order_id)
