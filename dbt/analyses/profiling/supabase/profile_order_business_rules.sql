-- An order can have a bad total and a missing courier. Count both.
select
    order_status,
    count(*) as total_orders,

    count(*) filter (
        where
            subtotal_amount < 0
            or delivery_fee < 0
            or discount_amount < 0
            or total_amount < 0
    ) as negative_amounts,

    -- A cent can disappear when a percentage discount gets rounded.
    count(*) filter (
        where
            abs(total_amount - (subtotal_amount + delivery_fee - discount_amount))
            > 0.01
    ) as amount_mismatches,

    count(*) filter (
        where
            preparing_at < placed_at
            or picked_up_at < preparing_at
            or delivered_at < picked_up_at
            or cancelled_at < placed_at
    ) as invalid_timestamp_sequences,

    count(*) filter (
        where delivered_at is not null and cancelled_at is not null
    ) as conflicting_outcomes,

    count(*) filter (
        where delivered_at is not null and courier_id is null
    ) as delivered_without_courier

from {{ source('supabase', 'orders') }}

group by order_status
order by order_status
