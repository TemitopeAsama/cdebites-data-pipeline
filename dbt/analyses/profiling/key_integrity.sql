-- Compare candidate keys across all bronze files. A repeated ID may come from multiple snapshots.
-- Each entry specifies the source, table and key column for one output row.
{% set datasets = [
    ('supabase', 'couriers', 'courier_id'),
    ('supabase', 'restaurants', 'restaurant_id'),
    ('supabase', 'users', 'user_id'),
    ('supabase', 'orders', 'order_id'),
    ('supabase', 'order_items', 'order_item_id'),
    ('supabase', 'payments', 'payment_id'),
    ('google_sheets', 'support_refunds_disputes', 'ticket_id'),
    ('google_sheets', 'restaurant_commission_contracts', 'contract_id'),
    ('google_sheets', 'marketing_campaign_promos', 'campaign_promo_id'),
    ('google_sheets', 'courier_shifts_incentives', 'shift_id'),
    ('s3_telemetry', 'app_events', 'event_id'),
    ('s3_telemetry', 'driver_gps_pings', 'ping_id')
] %}

{% for source_name, table_name, key_name in datasets %}

    {{ profile_key(
        source(source_name, table_name),
        table_name,
        key_name
    ) }}

    {% if not loop.last %}
        union all
    {% endif %}

{% endfor %}