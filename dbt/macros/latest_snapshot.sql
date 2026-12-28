{% macro latest_snapshot(source_name, table_name) %}

    select *
    from {{ source(source_name, table_name) }}
    qualify logical_date = max(logical_date) over ()

{% endmacro %}
