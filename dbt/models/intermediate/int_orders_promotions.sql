with
    orders as (select * from {{ ref('stg_orders') }}),

    promotions as (select * from {{ ref('stg_marketing_campaign_promos') }})

select
    orders.order_id,
    orders.user_id,
    orders.restaurant_id,
    orders.placed_at,
    orders.order_status,
    orders.promo_code,
    orders.subtotal_amount,
    orders.discount_amount,

    promotions.campaign_promo_id,
    promotions.campaign_name,
    promotions.discount_type,
    promotions.discount_value,
    promotions.target_city,

    promotions.campaign_promo_id is not null as has_matching_campaign,

    cast(orders.placed_at as date)
    between promotions.start_date and promotions.end_date as is_within_campaign_period,

    orders.subtotal_amount >= promotions.min_order_subtotal as meets_minimum_subtotal,

    case
        when promotions.discount_type = 'percentage'
        then round(orders.subtotal_amount * promotions.discount_value / 100, 2)
        when promotions.discount_type = 'fixed_amount'
        then promotions.discount_value
    end as expected_discount_amount

from orders
left join promotions using (promo_code)

where orders.promo_code is not null
-- Match a reused code to the nearest campaign, even if it expired yesterday.
qualify
    row_number() over (
        partition by orders.order_id
        order by
            greatest(
                promotions.start_date - cast(orders.placed_at as date),
                cast(orders.placed_at as date) - promotions.end_date,
                0
            ),
            promotions.start_date desc,
            promotions.campaign_promo_id
    )
    = 1
