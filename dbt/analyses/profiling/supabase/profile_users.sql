-- Check user ID cardinality and missing attributes before grouping orders by customer.
{{ profile_source(source('supabase', 'users')) }}
