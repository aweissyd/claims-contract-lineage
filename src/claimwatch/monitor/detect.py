"""Gold-metric anomaly detection.

Two tests, chosen per metric by its statistics rather than one global threshold:

* **value** metrics (amounts, volumes): robust z against the median/MAD of the same day type
  (weekday vs weekend) in the trailing window, plus a minimum relative change, so a
  statistically odd but immaterial blip does not page anyone.
* **rate** metrics with a known denominator (denial rate, chronic share): a binomial z against
  the baseline rate. A MAD on a payer's daily denial share (~3 denials) is ~0, and every
  ordinary day would page.

Sparse KPIs are monitored on the dbt ``mart_payer_rolling7`` model instead of daily. A series
that vanishes (e.g. a payer's rows dropped by a join) is an anomaly of its own.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta

import duckdb
import numpy as np

from ..x12.generator import START

METRICS = [
    # mart, metric, dimension, test, denominator column (rates only)
    ("mart_payer_daily", "denial_rate", "payer_id", "rate", "remit_count"),
    ("mart_payer_daily", "paid_rate", "payer_id", "rate", "remit_count"),
    ("mart_payer_daily", "avg_paid", "payer_id", "value", None),
    ("mart_payer_daily", "paid_to_charge", "payer_id", "value", None),
    ("mart_payer_daily", "total_paid", "payer_id", "value", None),
    ("mart_payer_daily", "remit_count", "payer_id", "value", None),
    ("mart_payer_rolling7", "missing_info_share_7d", "payer_id", "rate", "denials_7d"),
    # data-quality KPI: denial codes our reference does not map (~0 normally)
    ("mart_payer_rolling7", "unmapped_denial_share_7d", "payer_id", "rate", "denials_7d"),
    ("mart_payer_rolling7", "avg_days_to_payment_7d", "payer_id", "value", None),
    ("mart_claims_daily", "claim_volume", "payer_id", "value", None),
    ("mart_claims_daily", "chronic_share", "payer_id", "rate", "claim_volume"),
    ("mart_specialty_daily", "claim_volume", "specialty", "value", None),
]
VANISH_METRICS = {"remit_count", "claim_volume", "denial_rate"}
# A rolling-7 value overlaps the previous 6 days: baseline days inside that overlap would
# already carry a ramping incident and dilute it, so they are excluded.
BASELINE_GAP = {"mart_payer_rolling7": 7}
MIN_BASELINE_TRIALS = 30  # a rate's baseline precision depends on trials, not on how many days


@dataclass(frozen=True)
class Anomaly:
    mart: str
    metric: str
    dim: str
    day: int
    value: float | None
    baseline: float
    z: float

    @property
    def key(self) -> str:
        return f"{self.mart}.{self.metric}[{self.dim}]"


def _weekend(day: int) -> bool:
    return (START + timedelta(days=day)).weekday() >= 5


def detect(db_path: str, z_value: float = 6.0, z_rate: float = 5.0, min_rel_change: float = 0.30,
           window: int = 21, warmup: int = 14, min_history: int = 8, series_warmup: int = 21) -> list[Anomaly]:
    con = duckdb.connect(db_path, read_only=True)
    found: list[Anomaly] = []
    try:
        days = sorted({int(d) for (d,) in con.execute("SELECT DISTINCT received_day FROM mart_claims_daily").fetchall()})
        for mart, metric, dim, test, denom in METRICS:
            cols = f"{dim} AS dim, received_day AS day, {metric} AS v" + (f", {denom} AS n" if denom else "")
            df = con.execute(f"SELECT {cols} FROM {mart}").df()
            for value_dim, g in df.groupby("dim"):
                series = dict(zip(g["day"].astype(int), g["v"].astype(float), strict=True))
                born = min(series) if series else 0  # a payer's remit series starts 10-30 days in
                counts = dict(zip(g["day"].astype(int), g["n"].astype(float), strict=True)) if denom else {}
                for day in days:
                    if day < warmup or day < born + series_warmup:
                        continue  # early values of a new series are biased (only fast payers so far)
                    gap = BASELINE_GAP.get(mart, 0)
                    same = [d for d in range(day - window - gap, day - gap) if d in days and _weekend(d) == _weekend(day)]
                    hist = np.array([series[d] for d in same if d in series and not np.isnan(series[d])])
                    if test == "value" and len(hist) < min_history:
                        continue  # a series still ramping up (e.g. a payer paying on a 14-30 day lag)
                    if len(hist) == 0:
                        continue
                    med = float(np.median(hist))
                    v = series.get(day)
                    if v is None or np.isnan(v):
                        present = sum(d in series for d in same) / max(1, len(same))
                        if present >= 0.8 and metric in VANISH_METRICS:
                            found.append(Anomaly(mart, metric, str(value_dim), day, None, med, float("inf")))
                        continue
                    if test == "rate":
                        n = counts.get(day, 0.0)
                        if n < 10:
                            continue
                        hn = np.array([counts.get(d, 0.0) for d in same if d in series and not np.isnan(series[d])])
                        if hn.sum() < MIN_BASELINE_TRIALS:
                            continue
                        pooled = float((hist * hn).sum() / max(hn.sum(), 1.0))  # events / trials, not a median of ratios
                        p0 = min(max(pooled, 0.01), 0.99)
                        z = abs(v - p0) / np.sqrt(p0 * (1 - p0) / n)
                        if z >= z_rate and abs(v - p0) >= 0.05:
                            found.append(Anomaly(mart, metric, str(value_dim), day, float(v), med, round(float(z), 1)))
                        continue
                    mad = 1.4826 * float(np.median(np.abs(hist - med)))
                    z = abs(v - med) / max(mad, 0.02 * abs(med), 1e-9)
                    if z >= z_value and abs(v - med) >= min_rel_change * max(abs(med), 1e-9):
                        found.append(Anomaly(mart, metric, str(value_dim), day, float(v), med, round(z, 1)))
    finally:
        con.close()
    return found
