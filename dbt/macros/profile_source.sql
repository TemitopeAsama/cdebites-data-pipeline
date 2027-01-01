-- DuckDB estimates distinct counts here. Use profile_key for exact counts.
{% macro profile_source(relation) %}

    select
        'column_profile' as section,
        column_name,
        column_type,
        "count" as row_count,
        approx_unique,
        null_percentage

    from (summarize select * from {{ relation }})

{% endmacro %}
