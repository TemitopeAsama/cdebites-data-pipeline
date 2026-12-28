select
    campaign_promo_id,
    campaign_name,
    promo_code,
    discount_type,
    discount_value,
    min_order_subtotal,
    start_date,
    end_date,
    target_city,
    date_diff('day', start_date, end_date) + 1 as campaign_duration_days

from {{ ref('stg_marketing_campaign_promos') }}
