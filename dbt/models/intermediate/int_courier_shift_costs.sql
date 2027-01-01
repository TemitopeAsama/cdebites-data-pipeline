with
    shifts as (select * from {{ ref('stg_courier_shifts_incentives') }}),

    shift_costs as (

        select
            shift_id,
            courier_id,
            city,
            vehicle_type,
            shift_start_ts,
            shift_end_ts,
            base_hourly_rate,
            peak_bonus_per_order,

            date_diff('second', shift_start_ts, shift_end_ts)
            / 3600.0 as shift_duration_hours

        from shifts

    )

select
    *,
    cast(
        round(shift_duration_hours * base_hourly_rate, 2) as decimal(14, 2)
    ) as base_shift_cost
from shift_costs
