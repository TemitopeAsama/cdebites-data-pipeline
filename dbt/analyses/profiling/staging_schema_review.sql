-- Compare the raw column types side by side before choosing casts for staging.
{% set datasets = [
    ('supabase', 'restaurants'),
    ('supabase', 'users'),
    ('supabase', 'order_items'),
    ('supabase', 'payments'),
    ('google_sheets', 'support_refunds_disputes'),
    ('google_sheets', 'restaurant_commission_contracts'),
    ('google_sheets', 'marketing_campaign_promos'),
    ('google_sheets', 'courier_shifts_incentives'),
    ('s3_telemetry', 'app_events')
] %}

{% for source_name, table_name in datasets %}

    select '{{ source_name }}' as source_name, '{{ table_name }}' as dataset, profile.*

    from ({{ profile_source(source(source_name, table_name)) }}) as profile

    {% if not loop.last %}
        union all by name
    {% endif %}

{% endfor %}

order by dataset, column_name
