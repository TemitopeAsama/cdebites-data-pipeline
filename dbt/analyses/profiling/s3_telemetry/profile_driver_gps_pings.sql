-- Start with a column profile to check the types and completeness of GPS measurements.
{{ profile_source(source('s3_telemetry', 'driver_gps_pings')) }}

union all by name

-- Count excess occurrences of non-null ping IDs separately from missing IDs.
select
    'key_checks' as section,
    count(*) as total_rows,
    count(ping_id) as non_null_ids,
    count(distinct ping_id) as unique_ids,
    count(*) filter (where ping_id is null) as null_ids,
    count(ping_id) - count(distinct ping_id) as duplicate_ids
from {{ source('s3_telemetry', 'driver_gps_pings') }}
