select
    specialty,
    received_day,
    count(*) as claim_volume
from {{ ref('fct_claims') }}
group by specialty, received_day
