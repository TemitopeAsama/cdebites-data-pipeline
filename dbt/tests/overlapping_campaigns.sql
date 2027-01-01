select a.campaign_promo_id, b.campaign_promo_id as conflicting_id
from {{ ref('stg_marketing_campaign_promos') }} a
join
    {{ ref('stg_marketing_campaign_promos') }} b
    on a.promo_code = b.promo_code
    and a.campaign_promo_id < b.campaign_promo_id
    and a.start_date <= b.end_date
    and b.start_date <= a.end_date
