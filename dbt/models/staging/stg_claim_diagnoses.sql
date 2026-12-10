select
    claim_id,
    seq,
    icd10
from {{ source('bronze', 'bronze_claim_diagnoses') }}
