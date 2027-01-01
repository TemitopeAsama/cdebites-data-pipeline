-- One order can have a failed card payment and a successful retry.
{{ profile_source(source('supabase', 'payments')) }}
