-- Compare violation counts by order status. An order can contribute to more than one
-- count.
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

    -- Allow a difference of up to 0.01 when reconciling the total after fees and
    -- discounts.
    count(*) filter (
        where
            abs(total_amount - (subtotal_amount + delivery_fee - discount_amount))
            > 0.01
    ) as amount_mismatches,

    -- Check the sequence only where both timestamps in a comparison are present.
    count(*) filter (
        where
            preparing_at < placed_at
            or picked_up_at < preparing_at
            or delivered_at < picked_up_at
            or cancelled_at < placed_at
    ) as invalid_timestamp_sequences,

    -- Delivery and cancellation are mutually exclusive outcomes.
    count(*) filter (
        where delivered_at is not null and cancelled_at is not null
    ) as conflicting_outcomes,

    count(*) filter (
        where delivered_at is not null and courier_id is null
    ) as delivered_without_courier

from {{ source('supabase', 'orders') }}

group by order_status
order by order_status
