select
    claim_id,
    trace_number,
    group_code,
    carc,
    cast(amount as double) as amount
from {{ source('bronze', 'bronze_remit_adjustments') }}
