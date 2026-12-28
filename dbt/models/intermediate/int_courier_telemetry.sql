select
    order_id,
    courier_id,

    count(*) as total_pings,

    count(*) filter (where courier_status = 'delivering') as delivering_pings,

    count(*) filter (where courier_status = 'delivered') as delivered_pings,

    min(ping_timestamp) as first_ping_at,
    max(ping_timestamp) as last_ping_at,

    date_diff(
        'second', min(ping_timestamp), max(ping_timestamp)
    ) as tracking_duration_seconds,

    round(avg(speed_kmh), 2) as avg_speed_kmh,
    max(speed_kmh) as max_speed_kmh,

    round(avg(accuracy_m), 2) as avg_accuracy_m,
    max(accuracy_m) as max_accuracy_m,

    min(battery_pct) as min_battery_pct,

    round(
        avg(date_diff('second', ping_timestamp, received_at)), 2
    ) as avg_latency_seconds,

    count(*) filter (where courier_status = 'delivered')
    > 0 as has_delivery_confirmation

from {{ ref('stg_driver_gps_pings') }}
group by order_id, courier_id
