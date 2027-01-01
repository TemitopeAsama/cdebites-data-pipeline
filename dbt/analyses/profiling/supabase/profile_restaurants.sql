-- The operations report uses each restaurant’s average prep time as its baseline.
{{ profile_source(source('supabase', 'restaurants')) }}
