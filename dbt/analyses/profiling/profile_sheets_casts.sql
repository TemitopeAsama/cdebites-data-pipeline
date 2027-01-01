-- Which cells would break a date or amount conversion in staging?
{% set checks = [
    ('support_refunds_disputes', 'refund_amount', 'decimal(12, 2)'),
    ('support_refunds_disputes', 'created_at', 'timestamptz'),

    ('restaurant_commission_contracts', 'commission_pct', 'decimal(12, 4)'),
    ('restaurant_commission_contracts', 'onboarding_fee', 'decimal(12, 2)'),
    ('restaurant_commission_contracts', 'effective_from', 'date'),
    ('restaurant_commission_contracts', 'effective_to', 'date'),

    ('marketing_campaign_promos', 'discount_value', 'decimal(12, 4)'),
    ('marketing_campaign_promos', 'min_order_subtotal', 'decimal(12, 2)'),
    ('marketing_campaign_promos', 'start_date', 'date'),
    ('marketing_campaign_promos', 'end_date', 'date'),

    ('courier_shifts_incentives', 'base_hourly_rate', 'decimal(12, 2)'),
    ('courier_shifts_incentives', 'peak_bonus_per_order', 'decimal(12, 2)'),
    ('courier_shifts_incentives', 'shift_start_ts', 'timestamptz'),
    ('courier_shifts_incentives', 'shift_end_ts', 'timestamptz')
] %}

{% for table_name, column_name, target_type in checks %}

    select
        '{{ table_name }}' as dataset,
        '{{ column_name }}' as column_name,
        '{{ target_type }}' as target_type,

        count(*) as total_rows,

        count(*) filter (
            where
                nullif(trim({{ adapter.quote(column_name) }}), '') is not null
                and try_cast({{ adapter.quote(column_name) }} as {{ target_type }})
                is null
        ) as failed_casts

    from {{ source('google_sheets', table_name) }}

    {% if not loop.last %}
        union all
    {% endif %}

{% endfor %}
