with
    orders as (

        select
            courier_id,

            count(*) as assigned_orders,

            count(*) filter (where is_delivered) as delivered_orders,

            count(*) filter (where is_cancelled) as cancelled_orders,

            round(
                avg(delivery_duration_minutes) filter (where is_delivered), 2
            ) as avg_delivery_minutes,

            round(
                avg(transit_duration_minutes) filter (where is_delivered), 2
            ) as avg_transit_minutes

        from {{ ref('fct_orders') }}
        where courier_id is not null
        group by courier_id

    ),

    shifts as (

        select
            courier_id,
            count(*) as total_shifts,
            sum(shift_duration_hours) as total_shift_hours,
            sum(base_shift_cost) as total_base_cost,
            sum(total_allocated_cost) as allocated_cost,
            sum(unallocated_base_cost) as unallocated_cost,
            sum(delivered_order_count) as matched_deliveries

        from {{ ref('fct_courier_shifts') }}
        group by courier_id

    )

select
    couriers.courier_id,
    couriers.city,
    couriers.vehicle_type,

    orders.* exclude (courier_id),
    shifts.* exclude (courier_id),

    round(
        100.0 * orders.delivered_orders / nullif(orders.assigned_orders, 0), 2
    ) as delivery_completion_rate_pct,

    round(
        shifts.matched_deliveries / nullif(shifts.total_shift_hours, 0), 2
    ) as matched_deliveries_per_hour,

    round(
        100.0
        * coalesce(shifts.matched_deliveries, 0)
        / nullif(orders.delivered_orders, 0),
        2
    ) as shift_coverage_pct

from {{ ref('dim_couriers') }} couriers
left join orders using (courier_id)
left join shifts using (courier_id)
