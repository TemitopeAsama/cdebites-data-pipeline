with
    order_items as (select * from {{ ref('stg_order_items') }}),

    aggregated as (

        select
            order_id,
            count(*) as order_item_count,
            sum(quantity) as total_quantity,
            sum(line_total) as items_subtotal,
            sum(quantity * unit_price) as expected_items_subtotal,
            count(distinct item_category) as distinct_category_count
        from order_items
        group by order_id

    )

select *
from aggregated
