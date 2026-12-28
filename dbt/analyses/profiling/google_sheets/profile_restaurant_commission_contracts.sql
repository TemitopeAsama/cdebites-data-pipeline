-- Inspect contract fields for missing values before applying commission terms to
-- restaurant orders.
{{ profile_source(source('google_sheets', 'restaurant_commission_contracts')) }}
