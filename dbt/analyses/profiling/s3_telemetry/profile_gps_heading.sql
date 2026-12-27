-- Break down headings outside [0, 360) by value to spot recurring codes such as 360.
-- A null heading has no direction to evaluate and is excluded.
select
    heading_deg,
    count(*) as occurrence_count

from {{ source('s3_telemetry', 'driver_gps_pings') }}

where heading_deg < 0
    or heading_deg >= 360

group by heading_deg
order by heading_deg