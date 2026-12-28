-- Profile the courier columns, then append quality checks and city-level counts by
-- section.
{{ profile_source(source('supabase', 'couriers')) }}

union all by name

-- Check key uniqueness and missing attributes. Empty strings still count as populated.
select
    'quality_checks' as section,
    count(*) as row_count,
    count(distinct courier_id) as unique_ids,
    count(*) - count(courier_id) as null_ids,
    count(courier_id) - count(distinct courier_id) as duplicate_ids,
    count(*) - count(full_name) as null_names,
    count(*) - count(phone_number) as null_phones,
    count(*) - count(city) as null_cities,
    count(*) - count(vehicle_type) as null_vehicles,
    count(*) - count(created_at) as null_created_at
from {{ source('supabase', 'couriers') }}

union all by name

-- Count rows with a courier ID in each city and vehicle group, including repeated IDs.
select
    'category_distribution' as section,
    city,
    vehicle_type,
    count(courier_id) as courier_ids
from {{ source('supabase', 'couriers') }}
group by city, vehicle_type
order by
    city,
    vehicle_type

    -- NOTES:
    -- - All 15 columns have a null percentage of zero.
    -- - There are approximately four cities and three vehicle types.
