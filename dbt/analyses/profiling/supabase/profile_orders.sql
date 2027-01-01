-- We expect cancelled orders to have no delivery time.
{{ profile_source(source('supabase', 'orders')) }}
