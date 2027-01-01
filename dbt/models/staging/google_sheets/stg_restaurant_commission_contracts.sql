select
    contract_id,
    restaurant_id,
    trim(restaurant_name) as restaurant_name,
    cast(nullif(trim(commission_pct), '') as decimal(12, 4)) as commission_pct,
    cast(nullif(trim(onboarding_fee), '') as decimal(12, 2)) as onboarding_fee,
    cast(nullif(trim(effective_from), '') as date) as effective_from,
    cast(nullif(trim(effective_to), '') as date) as effective_to,

    ingested_at,
    run_id,
    source_system,
    source_object,
    logical_date,
    attempt_number

from
    (
        {{ latest_snapshot('google_sheets', 'restaurant_commission_contracts') }}
    ) as snapshot
