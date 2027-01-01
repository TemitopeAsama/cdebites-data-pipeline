with
    orders as (select * from {{ ref('stg_orders') }}),

    order_items as (select * from {{ ref('int_order_items_aggregated') }}),

    payments as (select * from {{ ref('int_payments_aggregated') }}),

    refunds as (select * from {{ ref('int_refunds_aggregated') }}),

    enriched as (

        select
            orders.*,

            coalesce(order_items.order_item_count, 0) as order_item_count,
            coalesce(order_items.total_quantity, 0) as total_quantity,
            order_items.items_subtotal,
            order_items.expected_items_subtotal,
            order_items.distinct_category_count,

            payments.* exclude (order_id),

            coalesce(refunds.total_ticket_count, 0) as total_ticket_count,
            coalesce(refunds.approved_refund_count, 0) as approved_refund_count,
            coalesce(refunds.pending_refund_count, 0) as pending_refund_count,
            coalesce(refunds.approved_refund_amount, 0) as approved_refund_amount,
            coalesce(refunds.pending_refund_amount, 0) as pending_refund_amount,

            orders.subtotal_amount
            + orders.delivery_fee
            - orders.discount_amount as expected_total_amount,

            orders.subtotal_amount - order_items.items_subtotal as subtotal_discrepancy

        -- Joining three items to two payment attempts directly would give us six rows.
        from orders
        left join order_items using (order_id)
        left join payments using (order_id)
        left join refunds using (order_id)

    )

select *
from enriched
