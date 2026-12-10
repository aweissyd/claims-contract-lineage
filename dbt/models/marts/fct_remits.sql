select
    r.claim_id,
    r.payer_id,
    r.received_day,
    r.status_code = '4' as is_denied,
    r.status_code = '1' as is_paid,
    r.paid_amount,
    r.charge_amount,
    d.denial_category,
    r.paid_date,
    s.service_date,
    date_diff('day', s.service_date, r.paid_date) as days_to_payment
from {{ ref('stg_remits') }} as r
inner join {{ source('ref', 'ref_payers') }} as py
    on r.payer_id = py.payer_id
left join {{ ref('int_remit_denials') }} as d
    on r.claim_id = d.claim_id and r.trace_number = d.trace_number
left join {{ ref('int_claim_service_dates') }} as s
    on r.claim_id = s.claim_id
