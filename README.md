# claims-contract-lineage

A healthcare claims warehouse (X12 837P claims + 835 remittances → dbt on DuckDB) that catches
**unannounced upstream changes** two ways: data contracts at ingest, and Gold-metric monitoring
whose alerts arrive with the **upstream column that caused them**, found through column-level
lineage.

Most claim-data incidents are not outages. A payer's new 835 engine reports amounts in cents.
A clearinghouse mapping change drops a digit from the NPI. A denial reason is quietly recoded.
The data still parses, dbt tests stay green, and a revenue dashboard is wrong for a week until
someone notices. This project measures how many such incidents each layer catches, and how
precisely it names the cause.

## Results

90 days of synthetic traffic: 5 payers, 40 providers, 2 clearinghouses, ~29k claims and their
remits. Eight realistic incidents are injected where real ones originate, in what a payer or
clearinghouse *sends*, each with a known root column. Every incident runs **in isolation** on
the same dataset after 30 clean days of history. A separate clean run measures false alarms.
Full output: [`reports/bench.json`](reports/bench.json).

| Incident | Root column | Data contract | Gold metric | Root column ranked #1? |
|---|---|---|---|---|
| ICD-10 codes start arriving with dots | `claim_diagnoses.icd10` | warn, day 0 | chronic share, all payers, day 0 | ✅ |
| Payer reports paid amount in cents | `remits.paid_amount` | warn, day 0 | avg paid ×100, day 1 | ✅ |
| Clearinghouse truncates billing NPI | `claims.billing_npi` | **block** (rows quarantined), day 0 | claim volume, day 2 | ✅ |
| Payer re-sends a whole 835 | `remits.trace_number` | **block**, day 0 | none (the block worked) | — |
| Service date sent as RD8 range | `claim_lines.service_date` | warn, day 0 | none | — |
| CARC 16 recoded to 252 (a valid code) | `remit_adjustments.carc` | **passes** | unmapped-code share, day 1 | ✅ |
| CLP02 status 1 → 19 (a valid status) | `remits.status_code` | **passes** | paid rate, day 0 | ✅ |
| Payer id becomes `PY05` (valid pattern) | `remits.payer_id` | **passes** | series vanishes, day 0 | ✅ |

* **8 / 8 incidents caught**: 5 by contracts at ingest, 6 by metrics (some by both).
* **False alarms: 0.30 per 1,000 series-days**, 1 in 3,300 on the clean run.

**Root-cause ranking**, on the first anomaly of each metric-detected incident:

| Method | True root column ranked #1 | in top 3 |
|---|---|---|
| **Column lineage (projection + row-gating columns) × drift × contracts** | **6 / 6** | **6 / 6** |
| Table-level lineage (dbt DAG) × drift | 3 / 6 | 5 / 6 |
| Drift only (rank every column by change) | 3 / 6 | 5 / 6 |
| Lineage only (no data evidence) | 2 / 6 | 3 / 6 |

The three "valid-looking" incidents are where the method earns its keep. No contract can flag
CARC 252 or status 19, and table-level lineage leaves every remit column as a suspect (the CARC
root ranked 7th). Column lineage that also tracks the columns deciding **which rows reach a
metric** (join keys, filters) puts the right column first in every case.

A full isolated run (ingest + contracts, dbt build, profile + detect, RCA) takes ~55 s on a
laptop.

## How it works

```
X12 837P/835 ──► parser ──► landing_* (everything as received, tagged by sender)
                              │
                              ▼  contracts/bronze.yml  (block -> quarantine, warn -> record)
                           bronze_* ──► dbt (staging → intermediate → marts) on DuckDB
                                                         │
                    column profiles of landing  ◄────────┤  Gold metrics, per payer per day
                    (shape PSI, nulls, dups, medians)    ▼
                              │              anomaly detection (robust z / binomial / vanish)
                              └──────────────────────► RCA: lineage(metric) × drift × contracts
```

* **Contracts** ([ADR 0001](docs/adr/0001-contracts-at-the-boundary.md)) check *form*: types,
  patterns, allowed values, keys, cross-field rules. `block` is used where flowing on would make
  metrics wrong while looking valid. Every rule names its column, so a violation is already a
  root cause.
* **Lineage** ([ADR 0002](docs/adr/0002-column-lineage-with-control-dependencies.md)) is derived
  from dbt's compiled SQL with sqlglot, as two edge kinds. *Projection* covers what a value is
  computed from. *Control* covers what decides which rows arrive: `claim_volume = count(*)` has no
  projected input, yet depends on `billing_npi` through the provider-master join.
* **Detection uses the statistics each metric needs.** Robust z on amounts and volumes. A binomial
  test against the pooled baseline rate for rates (a MAD on ~3 denials a day is ~0 and would page
  daily). Trailing-7-day marts for sparse KPIs, with the overlapping days excluded from the
  baseline. A vanished series is its own anomaly.
* **Profiles are partitioned by sender** (payer or clearinghouse), never by a column that may
  itself be the broken one: `payer_id` in the PY05 incident.

## Run it

```bash
just install     # .venv + pre-commit (ruff, dbt parse, contract YAML)
just test        # unit tests: X12 round trip, contracts, profiles (<1 s)
just e2e         # generate -> ingest -> dbt build -> detect, via the CLI stages the DAG runs
just bench       # 8 isolated incidents + clean run -> reports/bench.json (~8 min)
just demo        # step by step: landing dir -> warehouse -> incidents.json
just serve       # API on :8200
just lineage mart_specialty_daily claim_volume
```

```bash
curl localhost:8200/incidents?top=3                    # anomalies with ranked root-cause columns
curl localhost:8200/violations?table=claims            # contract violations
curl localhost:8200/lineage/mart_payer_daily/avg_paid  # bronze columns a metric depends on
```

The Airflow DAG [`dags/claims_daily.py`](dags/claims_daily.py) runs the same CLI stages:
`ingest_x12 → notify_integration_owner → dbt_build → detect_and_rca`. A test checks the DAG
only calls subcommands that exist.

## Layout

```
src/claimwatch/x12/        837P/835 generator (with incidents) and parser
contracts/bronze.yml       data contracts, owned per integration team
src/claimwatch/contracts/  contract engine
dbt/models/                staging, intermediate, marts (incl. rolling-7 KPIs)
src/claimwatch/monitor/    lineage (sqlglot), profiles + drift, detection, RCA
src/claimwatch/bench.py    isolated-incident benchmark
dags/claims_daily.py       Airflow DAG
```

## Limits

* X12 coverage is the subset needed for these KPIs (CLM/HI/SV1/DTP, CLP/CAS/BPR/TRN), not a full
  5010 implementation.
* DuckDB stands in for Snowflake. The dbt models avoid DuckDB-only SQL except `median()`.
* One incident at a time in the benchmark. Overlapping incidents make attribution harder, and
  measuring that is future work.
