select columns(lambda column_name:column_name not in ('year', 'month', 'day'))
from ({{ latest_snapshot('supabase', 'order_items') }}) as snapshot
