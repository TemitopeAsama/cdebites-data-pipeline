-- Return one row per column in the supplied relation using DuckDB SUMMARIZE.
-- Use approx_unique for exploration and profile_key for exact identifier counts.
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
