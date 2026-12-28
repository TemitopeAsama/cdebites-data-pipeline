with
    ping_metrics as (

        select
            courier_id,

            count(*) as total_pings,

            round(avg(speed_kmh), 2) as avg_speed_kmh,
            max(speed_kmh) as max_speed_kmh,

            round(avg(accuracy_m), 2) as avg_accuracy_m,
            max(accuracy_m) as max_accuracy_m,

            min(battery_pct) as min_battery_pct,

            round(avg(latency_seconds), 2) as avg_latency_seconds,

            max(latency_seconds) as max_latency_seconds,

            count(*) filter (where has_delivery_status_mismatch) as status_mismatches

        from {{ ref('fct_driver_gps_pings') }}
        group by courier_id

    ),

    order_metrics as (

        select
            courier_id,

            count(*) as tracked_orders,

            count(*) filter (where has_delivery_confirmation) as gps_confirmed_orders,

            round(avg(total_pings), 2) as avg_pings_per_order,

            round(
                avg(tracking_duration_seconds) / 60.0, 2
            ) as avg_tracking_duration_minutes

        from {{ ref('int_courier_telemetry') }}
        group by courier_id

    )

select
    couriers.courier_id,
    couriers.city,
    couriers.vehicle_type,

    ping_metrics.* exclude (courier_id),
    order_metrics.* exclude (courier_id),

    round(
        100.0
        * order_metrics.gps_confirmed_orders
        / nullif(order_metrics.tracked_orders, 0),
        2
    ) as gps_confirmation_rate_pct

from {{ ref('dim_couriers') }} couriers
left join ping_metrics using (courier_id)
left join order_metrics using (courier_id)
