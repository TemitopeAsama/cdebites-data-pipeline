-- How much of the customer data can we break down by city and account status?
{{ profile_source(source('supabase', 'users')) }}
