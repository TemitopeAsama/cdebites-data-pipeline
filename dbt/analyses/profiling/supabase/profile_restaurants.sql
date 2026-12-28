-- Inspect restaurant attributes for missing values before joining them to orders by
-- restaurant ID.
{{ profile_source(source('supabase', 'restaurants')) }}
