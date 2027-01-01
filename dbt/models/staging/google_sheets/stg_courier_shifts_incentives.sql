select
    shift_id,
    courier_id,
    trim(city) as city,
    lower(trim(vehicle_type)) as vehicle_type,
    timezone(
        'UTC', cast(nullif(trim(shift_start_ts), '') as timestamptz)
    ) as shift_start_ts,
    timezone(
        'UTC', cast(nullif(trim(shift_end_ts), '') as timestamptz)
    ) as shift_end_ts,
    cast(nullif(trim(base_hourly_rate), '') as decimal(12, 2)) as base_hourly_rate,
    cast(
        nullif(trim(peak_bonus_per_order), '') as decimal(12, 2)
    ) as peak_bonus_per_order,

    ingested_at,
    run_id,
    source_system,
    source_object,
    logical_date,
    attempt_number

from ({{ latest_snapshot('google_sheets', 'courier_shifts_incentives') }}) as snapshot
