-- does the claim carry a chronic-condition diagnosis (diabetes, CKD, CHF, COPD, hypertension)
select
    d.claim_id,
    bool_or(coalesce(x.chronic, false)) as has_chronic
from {{ ref('stg_claim_diagnoses') }} as d
left join {{ source('ref', 'ref_dx') }} as x
    on d.icd10 = x.icd10
group by d.claim_id
