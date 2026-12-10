-- denial reason per remit: contractual-obligation adjustments other than the fee-schedule CO-45
select
    a.claim_id,
    a.trace_number,
    max(coalesce(c.denial_category, 'unmapped')) as denial_category
from {{ ref('stg_remit_adjustments') }} as a
left join {{ source('ref', 'ref_carc') }} as c
    on a.carc = c.carc
where a.group_code = 'CO' and a.carc <> '45'
group by a.claim_id, a.trace_number
