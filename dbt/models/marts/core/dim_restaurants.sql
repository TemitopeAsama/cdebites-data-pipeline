select
    restaurant_id,
    restaurant_name,
    cuisine_type,
    city,
    street_address,
    latitude,
    longitude,
    avg_prep_time_mins,
    is_active,
    created_at,
    cast(created_at as date) as onboarding_date

from {{ ref('stg_restaurants') }}
