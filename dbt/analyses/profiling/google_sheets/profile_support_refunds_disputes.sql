-- Only approved refunds reduce what we earned on an order.
{{ profile_source(source('google_sheets', 'support_refunds_disputes')) }}
