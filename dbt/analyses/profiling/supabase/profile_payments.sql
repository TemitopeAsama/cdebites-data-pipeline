-- Check payment fields at the payment-record level. Multiple payments can reference
-- the same order.
{{ profile_source(source('supabase', 'payments')) }}
