-- A missing shift time or hourly rate leaves us without a delivery cost.
{{ profile_source(source('google_sheets', 'courier_shifts_incentives')) }}
