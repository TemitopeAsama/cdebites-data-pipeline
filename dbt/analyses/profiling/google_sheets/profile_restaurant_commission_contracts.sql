-- A blank end date means the restaurant’s contract is still open.
{{ profile_source(source('google_sheets', 'restaurant_commission_contracts')) }}
