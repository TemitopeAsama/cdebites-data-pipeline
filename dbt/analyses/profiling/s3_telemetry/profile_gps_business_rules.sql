-- Count violations independently. A single ping can fail several checks.
-- Use the column profile to check missing readings, which range comparisons skip.
select
    count(*) as total_rows,

    count(*) filter (
        where latitude not between -90 and 90
        or longitude not between -180 and 180
    ) as invalid_coordinates,

    count(*) filter (
        where speed_kmh < 0
    ) as negative_speed,

    count(*) filter (
        where heading_deg < 0
        or heading_deg >= 360
    ) as invalid_heading,

    count(*) filter (
        where battery_pct not between 0 and 100
    ) as invalid_battery_level,

    count(*) filter (
        where accuracy_m < 0
    ) as invalid_accuracy,

    -- A negative delay can indicate clock skew between the device and the receiver.
    count(*) filter (
        where received_at < ping_timestamp
    ) as negative_reception_latency

from {{ source('s3_telemetry', 'driver_gps_pings') }}