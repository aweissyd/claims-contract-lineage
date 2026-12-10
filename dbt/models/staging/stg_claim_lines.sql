select
    claim_id,
    line_no,
    cpt,
    cast(line_charge as double) as line_charge,
    cast(units as double) as units,
    cast(service_date as date) as service_date
from {{ source('bronze', 'bronze_claim_lines') }}
