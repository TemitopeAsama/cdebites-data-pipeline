with source_data as (select * from {{ source('supabase', 'couriers') }})

select
    courier_id,
    trim(full_name) as full_name,
    phone_number,
    trim(city) as city,
    lower(trim(vehicle_type)) as vehicle_type,
    created_at,

    ingested_at,
    run_id,
    source_system,
    source_object,
    logical_date,
    attempt_number

from source_data
