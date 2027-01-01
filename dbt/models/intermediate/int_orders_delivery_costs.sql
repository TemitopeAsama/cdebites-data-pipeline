with
    orders as (select * from {{ ref('stg_orders') }} where delivered_at is not null),

    shifts as (select * from {{ ref('int_courier_shift_costs') }}),

    matched as (

        select
            orders.order_id,
            orders.courier_id,
            orders.delivered_at,
            shifts.shift_id,
            shifts.base_shift_cost,
            shifts.peak_bonus_per_order

        from orders
        left join
            shifts
            on orders.courier_id = shifts.courier_id
            and orders.delivered_at >= shifts.shift_start_ts
            and orders.delivered_at < shifts.shift_end_ts

    ),

    allocated as (

        select
            *,
            case
                when shift_id is not null then count(*) over (partition by shift_id)
            end as shift_order_count,
            row_number() over (
                partition by shift_id order by delivered_at, order_id
            ) as delivery_number,
            cast(round(base_shift_cost * 100) as bigint) as shift_cents

        from matched

    )

select
    * exclude (shift_cents, delivery_number),
    -- An €8 shift split three ways costs €2.67, €2.67 and €2.66.
    cast(
        (
            divide(shift_cents, shift_order_count) + case
                when delivery_number <= shift_cents % shift_order_count then 1 else 0
            end
        )
        * 0.01 as decimal(14, 2)
    ) as allocated_base_cost,

    shift_id is not null as has_shift_coverage

from allocated
