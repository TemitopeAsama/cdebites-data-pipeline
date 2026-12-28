-- Profile individual line items before aggregating them to orders. An order ID can
-- span several items.
{{ profile_source(source('supabase', 'order_items')) }}
