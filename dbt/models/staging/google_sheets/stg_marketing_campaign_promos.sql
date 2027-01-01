select
    campaign_promo_id,
    trim(campaign_name) as campaign_name,
    upper(trim(promo_code)) as promo_code,
    lower(trim(discount_type)) as discount_type,
    cast(nullif(trim(discount_value), '') as decimal(12, 4)) as discount_value,
    cast(nullif(trim(min_order_subtotal), '') as decimal(12, 2)) as min_order_subtotal,
    cast(nullif(trim(start_date), '') as date) as start_date,
    cast(nullif(trim(end_date), '') as date) as end_date,
    trim(target_city) as target_city,

    ingested_at,
    run_id,
    source_system,
    source_object,
    logical_date,
    attempt_number

from ({{ latest_snapshot('google_sheets', 'marketing_campaign_promos') }}) as snapshot
