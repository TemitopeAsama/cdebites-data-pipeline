select shift_id
from {{ ref('fct_courier_shifts') }}
where
    shift_duration_hours <= 0
    or base_shift_cost < 0
    or (has_matched_deliveries and unallocated_base_cost <> 0)
