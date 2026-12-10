# ADR 0002 — Root-cause analysis on column lineage that includes row-gating columns

**Status:** accepted

## Context

When a Gold metric breaks, the on-call question is "which upstream column changed?". Three
common answers all fall short:

* **drift-only** ranks every column by how much it changed. On a busy day something always
  changed, and the top candidate is often unrelated to the broken metric.
* **table-level lineage** (dbt's DAG) narrows the search to upstream *tables*. But a mart over
  `fct_remits` still has every remit, adjustment and claim-line column as a suspect.
* **projection-only column lineage** (what a column's *value* is computed from) misses the
  most damaging class of change: a column that decides *which rows arrive*.
  `claim_volume = count(*)` has no projected inputs at all, yet it depends on
  `bronze_claims.billing_npi` through the inner join to the provider master.

## Decision

Lineage is derived from dbt's compiled SQL with sqlglot and recorded as two edge kinds,
resolved recursively down to bronze:

* **projection** — sqlglot column lineage of the expression;
* **control** — every column in a `JOIN ... ON`, `WHERE` or `GROUP BY` of the model and of all
  upstream models.

RCA score = lagged drift evidence (plus a bonus for a contract violation on the same column)
× lineage weight (`1/(1 + 0.15·hops)`, × 0.85 for control edges). A column the metric does not
depend on scores zero, however much it drifted.

## Consequences

* The benchmark compares this method with all three alternatives on the same anomalies.
* Evidence uses a 30-day look-back with decay, because a claim-side cause shows up in
  remit metrics only when the affected claims are paid, weeks later.
* Lineage is recomputed from `manifest.json` on each run, so a model change can never leave
  RCA reasoning over a stale graph.
