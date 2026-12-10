"""Rank root-cause columns for a metric anomaly.

score(column) = evidence(column, day) x lineage_weight(column)

* evidence: the column's drift over a look-back window (a remit metric can break weeks after
  the claim-side cause, when the affected claims finally get paid), decayed by age, plus a
  bonus when a data contract already flagged that exact column.
* lineage_weight: 1 / (1 + 0.15 * hops), x 0.85 for control (row-gating) dependencies. Columns
  the metric does not depend on score 0.

Baselines evaluated alongside: ``drift_only`` (no lineage), ``lineage_only`` (no data
evidence), ``table_lineage`` (dbt's table-level DAG + drift: every column of every upstream
table is a candidate).
"""

from __future__ import annotations

from collections import defaultdict

import pandas as pd

from .detect import Anomaly
from .lineage import Lineage

LOOKBACK = 30
DECAY = 0.97
CONTRACT_BONUS = 25.0


class Evidence:
    def __init__(self, drift: pd.DataFrame, violations: pd.DataFrame):
        self.by_col_day: dict[tuple[str, str], dict[int, float]] = defaultdict(dict)
        for r in drift.itertuples(index=False):
            key = (f"bronze_{r.table}", r.column)
            self.by_col_day[key][int(r.day)] = max(self.by_col_day[key].get(int(r.day), 0.0), float(r.drift))
        self.violated: dict[tuple[str, str], set[int]] = defaultdict(set)
        for r in violations.itertuples(index=False):
            self.violated[(f"bronze_{r.table}", r.column)].add(int(r.day))

    def score(self, table: str, column: str, day: int) -> float:
        series = self.by_col_day.get((table, column), {})
        best = max((series.get(day - k, 0.0) * DECAY**k for k in range(LOOKBACK + 1)), default=0.0)
        if any(day - LOOKBACK <= d <= day for d in self.violated.get((table, column), ())):
            best += CONTRACT_BONUS
        return best

    def all_columns(self) -> set[tuple[str, str]]:
        return set(self.by_col_day)


def _ranked(scores: dict[tuple[str, str], float]) -> list[tuple[str, str, float]]:
    return [(t, c, round(s, 2)) for (t, c), s in sorted(scores.items(), key=lambda kv: (-kv[1], kv[0]))]


def rank(anomaly: Anomaly, lineage: Lineage, ev: Evidence, method: str = "column_lineage") -> list[tuple[str, str, float]]:
    deps = [d for d in lineage.deps(anomaly.mart, anomaly.metric) if d.table.startswith("bronze_")]
    if method == "drift_only":
        return _ranked({k: ev.score(*k, anomaly.day) for k in ev.all_columns()})
    if method == "table_lineage":
        tables = {t for t in lineage.upstream_tables(anomaly.mart) if t.startswith("bronze_")}
        return _ranked({k: ev.score(*k, anomaly.day) for k in ev.all_columns() if k[0] in tables})
    weights: dict[tuple[str, str], float] = {}
    for d in deps:
        w = (1.0 if d.kind == "projection" else 0.85) / (1 + 0.15 * d.hops)
        weights[(d.table, d.column)] = max(weights.get((d.table, d.column), 0.0), w)
    if method == "lineage_only":
        return _ranked(weights)
    return _ranked({k: w * ev.score(*k, anomaly.day) for k, w in weights.items()})


METHODS = ("column_lineage", "table_lineage", "drift_only", "lineage_only")
