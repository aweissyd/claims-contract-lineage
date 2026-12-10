-- revenue-cycle KPIs per payer per day: what finance and payer-relations watch
select
    payer_id,
    received_day,
    count(*) as remit_count,
    avg(case when is_denied then 1.0 else 0.0 end) as denial_rate,
    avg(case when is_paid then 1.0 else 0.0 end) as paid_rate,
    sum(case when is_denied then 1 else 0 end) as denials,
    sum(case when is_denied and denial_category = 'missing_info' then 1 else 0 end) as missing_info_denials,
    sum(case when is_denied and denial_category = 'unmapped' then 1 else 0 end) as unmapped_denials,
    avg(case when is_paid then paid_amount end) as avg_paid,
    sum(case when is_paid then paid_amount end) / nullif(sum(case when is_paid then charge_amount end), 0) as paid_to_charge,
    sum(paid_amount) as total_paid,
    sum(case when is_paid and days_to_payment is not null then 1 else 0 end) as paid_with_dos,
    sum(case when is_paid then days_to_payment end) as days_to_payment_sum
from {{ ref('fct_remits') }}
group by payer_id, received_day
