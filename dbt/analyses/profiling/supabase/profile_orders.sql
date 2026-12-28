-- Inspect order amounts and lifecycle timestamps. Use the status breakdown in
-- profile_order_business_rules to investigate gaps.
{{ profile_source(source('supabase', 'orders')) }}
