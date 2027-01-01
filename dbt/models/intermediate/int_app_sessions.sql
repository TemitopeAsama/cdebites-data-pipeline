with
    sessions as (

        select
            session_id,
            first(user_id order by event_timestamp, event_id) filter (
                where user_id is not null
            ) as user_id,
            first(order_id order by event_timestamp, event_id) filter (
                where event_name = 'order_placed'
            ) as order_id,
            min(event_timestamp) as started_at,

            count(*) as event_count,
            count(distinct event_name) as distinct_event_types,

            min(event_timestamp) filter (where event_name = 'app_opened') as opened_at,

            min(event_timestamp) filter (
                where event_name = 'restaurant_viewed'
            ) as viewed_at,

            min(event_timestamp) filter (where event_name = 'item_added') as added_at,

            min(event_timestamp) filter (
                where event_name = 'checkout_started'
            ) as checkout_at,

            min(event_timestamp) filter (
                where event_name = 'order_placed'
            ) as ordered_at

        from {{ ref('stg_app_events') }}
        group by session_id

    )

select
    *,

    opened_at is not null
    and viewed_at is not null
    and added_at is not null
    and checkout_at is not null
    and ordered_at is not null as is_complete_session,

    coalesce(
        opened_at <= viewed_at
        and viewed_at <= added_at
        and added_at <= checkout_at
        and checkout_at <= ordered_at,
        false
    ) as is_correctly_sequenced,

    date_diff('second', opened_at, ordered_at) as session_duration_seconds,

    date_diff('second', opened_at, viewed_at) as discovery_duration_seconds,

    date_diff('second', viewed_at, added_at) as selection_duration_seconds,

    date_diff('second', added_at, checkout_at) as cart_duration_seconds,

    date_diff('second', checkout_at, ordered_at) as checkout_duration_seconds

from sessions
