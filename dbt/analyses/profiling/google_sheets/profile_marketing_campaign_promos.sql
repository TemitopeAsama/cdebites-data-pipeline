-- Check campaign and promo columns for sparse values and unexpected types before
-- attributing discounts.
{{ profile_source(source('google_sheets', 'marketing_campaign_promos')) }}
