-- trailing 7-day ratios for KPIs too sparse to judge daily (a payer denies ~3 claims a day).
-- OVER clauses are written inline (no named WINDOW): column lineage is derived from this SQL.
select
    payer_id,
    received_day,
    sum(missing_info_denials) over (partition by payer_id order by received_day range between 6 preceding and current row)
        / nullif(sum(denials) over (partition by payer_id order by received_day range between 6 preceding and current row), 0)
        as missing_info_share_7d,
    sum(unmapped_denials) over (partition by payer_id order by received_day range between 6 preceding and current row)
        / nullif(sum(denials) over (partition by payer_id order by received_day range between 6 preceding and current row), 0)
        as unmapped_denial_share_7d,
    sum(denials) over (partition by payer_id order by received_day range between 6 preceding and current row) as denials_7d,
    sum(days_to_payment_sum) over (partition by payer_id order by received_day range between 6 preceding and current row)
        / nullif(sum(paid_with_dos) over (partition by payer_id order by received_day range between 6 preceding and current row), 0)
        as avg_days_to_payment_7d
from {{ ref('mart_payer_daily') }}
