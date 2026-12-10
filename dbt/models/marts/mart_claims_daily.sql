select
    payer_id,
    received_day,
    count(*) as claim_volume,
    avg(case when has_chronic then 1.0 else 0.0 end) as chronic_share,
    avg(total_charge) as avg_charge
from {{ ref('fct_claims') }}
group by payer_id, received_day
