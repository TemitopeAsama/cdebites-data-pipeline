-- Return one summary row for the named dataset and candidate key.
-- Each occurrence after the first of a non-null key contributes to duplicate_ids.
{% macro profile_key(relation, dataset_name, key_name) %}

    select
        '{{ dataset_name }}' as dataset,
        '{{ key_name }}' as primary_key,

        count(*) as total_rows,

        count({{ adapter.quote(key_name) }}) as non_null_ids,

        count(distinct {{ adapter.quote(key_name) }}) as unique_ids,

        count(*) - count({{ adapter.quote(key_name) }}) as null_ids,

        count({{ adapter.quote(key_name) }})
        - count(distinct {{ adapter.quote(key_name) }}) as duplicate_ids

    from {{ relation }}

{% endmacro %}
