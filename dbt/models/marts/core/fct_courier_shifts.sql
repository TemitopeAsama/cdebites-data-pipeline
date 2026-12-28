with
    shifts as (select * from {{ ref('int_courier_shift_costs') }}),

    deliveries as (

        select
            shift_id,
            count(*) as delivered_order_count,
            sum(allocated_base_cost) as total_allocated_cost

        from {{ ref('int_orders_delivery_costs') }}
        where has_shift_coverage
        group by shift_id

    )

select
    shifts.shift_id,
    shifts.courier_id,

    cast(
        strftime(cast(shifts.shift_start_ts as date), '%Y%m%d') as integer
    ) as date_key,

    hour(shifts.shift_start_ts) * 100 + minute(shifts.shift_start_ts) as time_key,

    shifts.city,
    shifts.vehicle_type,
    shifts.shift_start_ts,
    shifts.shift_end_ts,
    shifts.shift_duration_hours,
    shifts.base_hourly_rate,
    shifts.peak_bonus_per_order,
    shifts.base_shift_cost,

    coalesce(deliveries.delivered_order_count, 0) as delivered_order_count,

    coalesce(deliveries.total_allocated_cost, 0) as total_allocated_cost,

    shifts.base_shift_cost
    - coalesce(deliveries.total_allocated_cost, 0) as unallocated_base_cost,

    round(
        coalesce(deliveries.delivered_order_count, 0)
        / nullif(shifts.shift_duration_hours, 0),
        2
    ) as deliveries_per_hour,

    coalesce(deliveries.delivered_order_count, 0) > 0 as has_matched_deliveries

from shifts
left join deliveries using (shift_id)
