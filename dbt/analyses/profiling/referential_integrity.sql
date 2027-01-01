-- Did support leave the order ID blank or enter one we can't find?
{% set relationships = [

    ('supabase', 'orders', 'user_id',
     'supabase', 'users', 'user_id'),

    ('supabase', 'orders', 'restaurant_id',
     'supabase', 'restaurants', 'restaurant_id'),

    ('supabase', 'orders', 'courier_id',
     'supabase', 'couriers', 'courier_id'),

    ('supabase', 'order_items', 'order_id',
     'supabase', 'orders', 'order_id'),

    ('supabase', 'payments', 'order_id',
     'supabase', 'orders', 'order_id'),

    ('s3_telemetry', 'driver_gps_pings', 'courier_id',
     'supabase', 'couriers', 'courier_id'),

    ('s3_telemetry', 'driver_gps_pings', 'order_id',
     'supabase', 'orders', 'order_id')

] %}

{% for child_source, child_table, foreign_key, parent_source, parent_table, primary_key in relationships %}

    {{ profile_relationship(
        source(child_source, child_table),
        source(parent_source, parent_table),
        foreign_key,
        primary_key
    ) }}

    {% if not loop.last %}
        union all
    {% endif %}

{% endfor %}
