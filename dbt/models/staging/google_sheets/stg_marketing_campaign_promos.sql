select
    campaign_promo_id,
    trim(campaign_name) as campaign_name,
    upper(trim(promo_code)) as promo_code,
    lower(trim(discount_type)) as discount_type,
    cast(discount_value as decimal(12, 4)) as discount_value,
    cast(min_order_subtotal as decimal(12, 2)) as min_order_subtotal,
    cast(start_date as date) as start_date,
    cast(end_date as date) as end_date,
    trim(target_city) as target_city,

    ingested_at,
    run_id,
    source_system,
    source_object,
    logical_date,
    attempt_number

from {{ source('google_sheets', 'marketing_campaign_promos') }}
