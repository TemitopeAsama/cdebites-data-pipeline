-- Classify each child row by its foreign key. Null, orphan and matched counts should
-- sum to total_rows.
{% macro profile_relationship(child, parent, foreign_key, primary_key) %}

    select
        '{{ child.identifier }}' as child_table,
        '{{ parent.identifier }}' as parent_table,
        '{{ foreign_key }}' as foreign_key,
        count(*) as total_rows,

        count(*) filter (where c.{{ adapter.quote(foreign_key) }} is null) as null_keys,

        count(*) filter (
            where
                c.{{ adapter.quote(foreign_key) }} is not null and p.parent_key is null
        ) as orphan_rows,

        count(*) filter (where p.parent_key is not null) as matched_rows

    from {{ child }} c

    -- Deduplicate parent keys first so repeated parent snapshots cannot multiply
    -- child rows.
    left join
        (
            select distinct {{ adapter.quote(primary_key) }} as parent_key
            from {{ parent }}
        ) p

        on c.{{ adapter.quote(foreign_key) }} = p.parent_key

{% endmacro %}
