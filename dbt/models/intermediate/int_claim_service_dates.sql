-- first date of service per claim (lines can span days)
select
    claim_id,
    min(service_date) as service_date
from {{ ref('stg_claim_lines') }}
group by claim_id
