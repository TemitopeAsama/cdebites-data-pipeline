select
    courier_id,
    city,
    vehicle_type,
    created_at,
    cast(created_at as date) as registration_date

from {{ ref('stg_couriers') }}
