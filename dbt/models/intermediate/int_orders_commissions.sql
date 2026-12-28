with
    orders as (select * from {{ ref('stg_orders') }}),

    contracts as (select * from {{ ref('stg_restaurant_commission_contracts') }}),

    matched as (

        select
            orders.order_id,
            orders.restaurant_id,
            contracts.contract_id,
            contracts.commission_pct,
            contracts.effective_from,
            contracts.effective_to,
            orders.subtotal_amount,

            count(contracts.contract_id) over (
                partition by orders.order_id
            ) as matching_contract_count

        from orders

        left join
            contracts
            on orders.restaurant_id = contracts.restaurant_id
            and cast(orders.placed_at as date) >= contracts.effective_from
            and (
                cast(orders.placed_at as date) <= contracts.effective_to
                or contracts.effective_to is null
            )

    )

select *, round(subtotal_amount * commission_pct / 100, 2) as commission_amount
from matched
