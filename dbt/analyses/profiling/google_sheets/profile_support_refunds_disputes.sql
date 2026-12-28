-- Check which ticket fields are populated before using support records to reconcile
-- refunds.
{{ profile_source(source('google_sheets', 'support_refunds_disputes')) }}
