-- How often do we get 360° instead of 0° for north?
select heading_deg, count(*) as occurrence_count

from {{ source('s3_telemetry', 'driver_gps_pings') }}

where heading_deg < 0 or heading_deg >= 360

group by heading_deg
order by heading_deg
