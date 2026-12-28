-- Check how the sheet stores shift IDs and incentive values before calculating
-- courier payouts.
{{ profile_source(source('google_sheets', 'courier_shifts_incentives')) }}
