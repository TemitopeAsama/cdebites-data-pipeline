select
    refunds.ticket_id,
    refunds.order_id,
    orders.user_id,
    orders.restaurant_id,

    cast(strftime(cast(refunds.created_at as date), '%Y%m%d') as integer) as date_key,

    hour(refunds.created_at) * 100 + minute(refunds.created_at) as time_key,

    refunds.reason,
    refunds.status,
    refunds.refund_amount,

    refunds.status = 'approved' as is_approved,
    refunds.status = 'pending' as is_pending,

    case
        when refunds.status = 'approved' then refunds.refund_amount else 0
    end as approved_refund_amount,

    orders.order_id is not null as has_matching_order,

    refunds.created_at

from {{ ref('stg_support_refunds_disputes') }} refunds
left join {{ ref('fct_orders') }} orders using (order_id)
