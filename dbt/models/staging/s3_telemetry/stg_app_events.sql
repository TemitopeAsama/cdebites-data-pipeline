select
    event_id,
    session_id,
    user_id,
    restaurant_id,
    order_id,
    event_name,
    event_timestamp,
    event_properties,
    promo_code,
    trim(city) as city,
    lower(trim(device_platform)) as device_platform,
    app_version,

    source_file,
    ingested_at,
    run_id,
    source_system,
    source_object,
    logical_date,
    attempt_number

from {{ source('s3_telemetry', 'app_events') }}
