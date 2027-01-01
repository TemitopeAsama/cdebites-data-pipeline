-- A failed extract could pair yesterday's customers with today's orders.
{% set tables = [
    'couriers', 'restaurants', 'users', 'orders', 'order_items', 'payments',
    'support_refunds_disputes', 'restaurant_commission_contracts',
    'marketing_campaign_promos', 'courier_shifts_incentives'
] %}
with
    batches as (
        {% for table in tables %}
            select '{{ table }}' as dataset, logical_date, run_id
            from {{ ref('stg_' ~ table) }}
            group by all
            {% if not loop.last %}
                union all
            {% endif %}
        {% endfor %}
    )
select count(*) as source_batches
from batches
having
    count(*) <> {{ tables | length }}
    or count(distinct run_id) <> 1
    or count(distinct logical_date) <> 1
    or count(logical_date) <> count(*)
    or count(run_id) <> count(*)
