with
    refunds as (select * from {{ ref('stg_support_refunds_disputes') }}),

    aggregated as (

        select
            order_id,
            count(*) as total_ticket_count,

            count(*) filter (where status = 'approved') as approved_refund_count,

            count(*) filter (where status = 'pending') as pending_refund_count,

            sum(
                case when status = 'approved' then refund_amount else 0 end
            ) as approved_refund_amount,

            sum(
                case when status = 'pending' then refund_amount else 0 end
            ) as pending_refund_amount

        from refunds
        group by order_id

    )

select *
from aggregated
