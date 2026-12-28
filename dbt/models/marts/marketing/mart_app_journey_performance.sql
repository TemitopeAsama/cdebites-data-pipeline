select
    date_key,
    cast(ordered_at as date) as reporting_date,

    count(*) as total_sessions,
    count(distinct user_id) as unique_users,

    count(opened_at) as app_opened_sessions,
    count(viewed_at) as restaurant_viewed_sessions,
    count(added_at) as item_added_sessions,
    count(checkout_at) as checkout_started_sessions,
    count(ordered_at) as order_placed_sessions,

    count(*) filter (where is_complete_session) as complete_sessions,

    count(*) filter (where not is_complete_session) as incomplete_sessions,

    round(
        100.0 * count(*) filter (where is_complete_session) / nullif(count(*), 0), 2
    ) as event_completeness_pct,

    round(
        avg(session_duration_seconds) filter (where is_correctly_sequenced) / 60.0, 2
    ) as avg_session_minutes,

    round(
        avg(discovery_duration_seconds) filter (where is_correctly_sequenced) / 60.0, 2
    ) as avg_discovery_minutes,

    round(
        avg(selection_duration_seconds) filter (where is_correctly_sequenced) / 60.0, 2
    ) as avg_selection_minutes,

    round(
        avg(cart_duration_seconds) filter (where is_correctly_sequenced) / 60.0, 2
    ) as avg_cart_minutes,

    round(
        avg(checkout_duration_seconds) filter (where is_correctly_sequenced) / 60.0, 2
    ) as avg_checkout_minutes

from {{ ref('fct_app_sessions') }}
group by 1, 2
