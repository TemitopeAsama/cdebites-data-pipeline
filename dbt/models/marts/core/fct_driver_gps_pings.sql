select
    gps.ping_id,
    gps.courier_id,
    gps.order_id,

    cast(strftime(gps.ping_timestamp, '%Y%m%d') as integer) as date_key,

    hour(gps.ping_timestamp) * 100 + minute(gps.ping_timestamp) as time_key,

    gps.ping_timestamp,
    gps.received_at,
    gps.latitude,
    gps.longitude,
    gps.speed_kmh,
    gps.heading_deg,
    gps.accuracy_m,
    gps.battery_pct,
    gps.courier_status,

    date_diff('second', gps.ping_timestamp, gps.received_at) as latency_seconds,

    orders.order_status,
    orders.is_delivered,

    orders.order_id is not null as has_matching_order,

    coalesce(gps.courier_id = orders.courier_id, false) as has_matching_courier,

    coalesce(
        gps.courier_status = 'delivered' and not orders.is_delivered, false
    ) as has_delivery_status_mismatch

from {{ ref('stg_driver_gps_pings') }} gps
left join {{ ref('fct_orders') }} orders on gps.order_id = orders.order_id
