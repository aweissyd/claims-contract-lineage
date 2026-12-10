# ADR 0001 — Enforce data contracts at ingest, with block vs warn decided per rule

**Status:** accepted

## Context

Most claim-data incidents are *upstream changes that nobody announced*: a clearinghouse
mapping change, a payer's new 835 engine. dbt tests run after the data is already in the
models, and a failing `unique` test on a mart says nothing about which feed caused it.

## Decision

* Contracts live in `contracts/bronze.yml`, one block per bronze table, owned by the named
  integration team.
* They are evaluated per file **before load**. A rule names a column, so a violation is already
  a root cause: no lineage needed.
* `block` quarantines the offending rows. It is used where flowing on would make metrics
  *wrong while looking valid*: a truncated NPI silently fails the provider join, and a re-sent
  835 doubles revenue.
* `warn` lets rows through and records the violation. It is used where blocking would drop
  money we still have to reconcile (an ICD code with a dot, an unparseable service date,
  paid > charge).
* Landing keeps every row as received, quarantined or not, so profiling and RCA see what the
  source actually sent.

## What contracts cannot do

A contract checks *form*. CARC 252 is a real code, status 19 is a legal value, and "PY05"
matches `^PY\d+$`. All three pass, and all three corrupt Gold metrics. That gap is why metric
monitoring with lineage-based RCA (ADR 0002) exists. The benchmark measures both layers
separately.
