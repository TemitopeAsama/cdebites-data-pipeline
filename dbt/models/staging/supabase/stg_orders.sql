with source_data as ({{ latest_snapshot('supabase', 'orders') }})

select
    order_id,
    user_id,
    restaurant_id,
    courier_id,
    upper(trim(promo_code)) as promo_code,
    lower(trim(order_status)) as order_status,

    delivery_latitude,
    delivery_longitude,

    cast(subtotal_amount as decimal(12, 2)) as subtotal_amount,
    cast(delivery_fee as decimal(12, 2)) as delivery_fee,
    cast(discount_amount as decimal(12, 2)) as discount_amount,
    cast(total_amount as decimal(12, 2)) as total_amount,

    placed_at,
    preparing_at,
    picked_up_at,
    case
        when typeof(delivered_at) = 'TIMESTAMP WITH TIME ZONE'
        then timezone('UTC', cast(delivered_at as timestamptz))
        else cast(delivered_at as timestamp)
    end as delivered_at,
    cancelled_at,
    updated_at,

    ingested_at,
    run_id,
    source_system,
    source_object,
    logical_date,
    attempt_number

from source_data
