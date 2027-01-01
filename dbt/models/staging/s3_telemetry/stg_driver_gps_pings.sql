with
    source_data as (select * from {{ source('s3_telemetry', 'driver_gps_pings') }}),

    deduplicated as (

        select *
        from source_data

        -- A later copy would make the original ping look slower than it was.
        qualify
            row_number() over (
                partition by ping_id order by received_at asc, ingested_at asc
            )
            = 1

    )

select
    ping_id,
    courier_id,
    order_id,
    ping_timestamp,
    received_at,
    latitude,
    longitude,
    speed_kmh,

    case when heading_deg = 360 then 0 else heading_deg end as heading_deg,

    accuracy_m,
    lower(trim(courier_status)) as courier_status,
    battery_pct,

    source_file,
    ingested_at,
    run_id,
    source_system,
    source_object,
    logical_date,
    attempt_number

from deduplicated
