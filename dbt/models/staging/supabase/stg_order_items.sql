select
    columns(
        lambda column_name:
            column_name not in ('year', 'month', 'day')
    )
from {{ source('supabase', 'order_items') }}
