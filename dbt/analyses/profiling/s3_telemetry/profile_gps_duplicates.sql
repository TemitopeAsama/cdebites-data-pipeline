-- Compare repeated ping IDs across files and reception times to distinguish replays
-- from changed readings.
with
    duplicate_groups as (

        select
            ping_id,
            count(*) as occurrence_count,
            count(distinct source_file) as file_count,
            count(distinct received_at) as reception_count,
            -- Exclude delivery metadata so a retransmission can have the same payload.
            count(
                distinct(
                    courier_id,
                    order_id,
                    ping_timestamp,
                    latitude,
                    longitude,
                    speed_kmh,
                    heading_deg,
                    accuracy_m,
                    courier_status,
                    battery_pct
                )
            ) as payload_count

        from {{ source('s3_telemetry', 'driver_gps_pings') }}

        group by ping_id
        having count(*) > 1

    )

-- Each row counts ID groups sharing the same pattern. A payload count above one means
-- the readings differ.
select
    occurrence_count,
    file_count,
    reception_count,
    payload_count,
    count(*) as affected_ids
from duplicate_groups
group by all
