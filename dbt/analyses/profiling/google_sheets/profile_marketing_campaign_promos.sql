-- Do we have dates and a minimum spend for every promo code?
{{ profile_source(source('google_sheets', 'marketing_campaign_promos')) }}
