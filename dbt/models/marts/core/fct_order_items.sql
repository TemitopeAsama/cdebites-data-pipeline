select
    items.order_item_id,
    items.order_id,
    orders.user_id,
    orders.restaurant_id,
    orders.date_key,
    orders.time_key,
    orders.order_status,
    orders.is_delivered,

    items.item_name,
    items.item_category,
    items.quantity,
    items.unit_price,
    items.line_total,

    items.quantity * items.unit_price as expected_line_total,

    items.line_total - (items.quantity * items.unit_price) as line_total_discrepancy,

    items.created_at

from {{ ref('stg_order_items') }} items
left join {{ ref('fct_orders') }} orders using (order_id)
