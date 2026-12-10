select
    claim_id,
    billing_npi,
    payer_id,
    member_id,
    cast(total_charge as double) as total_charge,
    cast(received_day as integer) as received_day
from {{ source('bronze', 'bronze_claims') }}
