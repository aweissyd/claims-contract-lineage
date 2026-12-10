select
    c.claim_id,
    c.payer_id,
    p.specialty,
    c.received_day,
    s.service_date,
    coalesce(k.has_chronic, false) as has_chronic,
    c.total_charge
from {{ ref('stg_claims') }} as c
inner join {{ source('ref', 'ref_providers') }} as p
    on c.billing_npi = p.npi
left join {{ ref('int_claim_service_dates') }} as s
    on c.claim_id = s.claim_id
left join {{ ref('int_claim_conditions') }} as k
    on c.claim_id = k.claim_id
