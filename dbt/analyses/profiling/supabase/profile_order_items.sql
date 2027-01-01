-- An order can have several lines. Each line should have its own order_item_id.
{{ profile_source(source('supabase', 'order_items')) }}
