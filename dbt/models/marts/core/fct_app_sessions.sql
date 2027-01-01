select
    sessions.session_id,
    sessions.user_id,
    sessions.order_id,
    orders.restaurant_id,

    cast(strftime(sessions.started_at, '%Y%m%d') as integer) as date_key,

    hour(sessions.started_at) * 100 + minute(sessions.started_at) as time_key,

    sessions.event_count,
    sessions.distinct_event_types,

    sessions.started_at,
    sessions.opened_at,
    sessions.viewed_at,
    sessions.added_at,
    sessions.checkout_at,
    sessions.ordered_at,

    sessions.session_duration_seconds,
    sessions.discovery_duration_seconds,
    sessions.selection_duration_seconds,
    sessions.cart_duration_seconds,
    sessions.checkout_duration_seconds,

    sessions.is_complete_session,
    sessions.is_correctly_sequenced,

    orders.order_status,
    orders.has_promotion,
    orders.is_delivered,
    orders.total_amount,

    orders.order_id is not null as has_matching_order

from {{ ref('int_app_sessions') }} sessions
left join {{ ref('fct_orders') }} orders on sessions.order_id = orders.order_id
