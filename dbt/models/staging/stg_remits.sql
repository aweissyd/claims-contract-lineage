select
    claim_id,
    status_code,
    cast(charge_amount as double) as charge_amount,
    cast(paid_amount as double) as paid_amount,
    cast(patient_resp as double) as patient_resp,
    payer_id,
    trace_number,
    cast(paid_date as date) as paid_date,
    cast(received_day as integer) as received_day
from {{ source('bronze', 'bronze_remits') }}
