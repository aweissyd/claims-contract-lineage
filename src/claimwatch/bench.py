"""Incident benchmark behind the README. Writes reports/bench.json.

Every incident runs *in isolation* on the same 90-day dataset (30 clean days of history first), so each anomaly in its window
is attributable to it without guesswork. A clean run (no incidents) gives the false-alarm
rate. For each incident we ask:

1. Did a data contract catch it at ingest (and with what severity)?
2. Did a Gold metric catch it, and how many days after it started?
3. Where does the true root column rank under each RCA method?
"""

from __future__ import annotations

import json
import statistics
import time
from pathlib import Path
from typing import Any

from .monitor.detect import METRICS
from .monitor.rca import METHODS
from .pipeline import run
from .x12.generator import DEFAULT_INCIDENTS

LAG = 30  # remit-side metrics can move weeks after a claim-side cause


def _rank_of(ranked: list, table: str, column: str) -> int | None:
    for i, (t, c, s) in enumerate(ranked, start=1):
        if (t, c) == (f"bronze_{table}", column) and s > 0:
            return i
    return None


def evaluate_incident(inc, workdir: Path, clean_keys: set) -> dict[str, Any]:
    res = run(str(workdir / f"{inc.kind}.duckdb"), [inc])
    v = res.violations
    hit = v[(v["table"] == inc.root_table) & (v["column"] == inc.root_column)] if len(v) else v
    contract = None
    if len(hit):
        contract = {"first_day": int(hit["day"].min()), "detect_delay_days": int(hit["day"].min()) - inc.start_day,
                    "severity": sorted(set(hit["severity"])), "rules": sorted(set(hit["rule"])), "rows": int(hit["rows"].sum())}
    # anomalies inside the incident window that the clean run does not also raise
    window = [a for a in res.anomalies if inc.start_day <= a.day <= inc.end_day + LAG
              and (a.mart, a.metric, a.dim, a.day) not in clean_keys]
    out: dict[str, Any] = {"incident": inc.kind, "description": inc.description,
                           "root": f"{inc.root_table}.{inc.root_column}", "window": [inc.start_day, inc.end_day],
                           "contract": contract, "metric_anomalies": len(window)}
    if window:
        first = min(window, key=lambda a: (a.day, -a.z))
        firsts = [a for a in window if a.day == first.day]
        out["metric_first_day"] = first.day
        out["metric_detect_delay_days"] = first.day - inc.start_day
        out["metrics_breached"] = sorted({a.key for a in window})
        ranks = {}
        for m in METHODS:
            per = [_rank_of(res.rca[(a.mart, a.metric, a.dim, a.day)][m], inc.root_table, inc.root_column) for a in firsts]
            got = [r for r in per if r is not None]
            ranks[m] = min(got) if got else None  # best-ranked anomaly on the first detection day
        out["root_rank_at_first_detection"] = ranks
        out["top3_at_first_detection"] = res.rca[(first.mart, first.metric, first.dim, first.day)]["column_lineage"][:3]
    out["timings"] = res.timings
    return out


def main(out: str = "reports/bench.json", workdir: str = "data/bench") -> dict[str, Any]:
    t0 = time.perf_counter()
    wd = Path(workdir)
    wd.mkdir(parents=True, exist_ok=True)
    clean = run(str(wd / "clean.duckdb"), [])
    clean_keys = {(a.mart, a.metric, a.dim, a.day) for a in clean.anomalies}
    series_days = 0
    import duckdb

    con = duckdb.connect(clean.db_path, read_only=True)
    for mart, *_ in METRICS:  # one series-day per row of each monitored mart after warm-up
        series_days += con.execute(f"SELECT count(*) FROM {mart} WHERE received_day >= 35").fetchone()[0]
    con.close()

    incidents = [evaluate_incident(inc, wd, clean_keys) for inc in DEFAULT_INCIDENTS]
    summary: dict[str, Any] = {
        "incidents": len(incidents),
        "caught_by_contract": sum(i["contract"] is not None for i in incidents),
        "caught_by_metric": sum(i["metric_anomalies"] > 0 for i in incidents),
        "caught_by_either": sum(i["contract"] is not None or i["metric_anomalies"] > 0 for i in incidents),
        "clean_run_false_alarms": len(clean.anomalies),
        "clean_run_series_days": int(series_days),
        "false_alarms_per_1000_series_days": round(1000 * len(clean.anomalies) / max(series_days, 1), 2),
    }
    delays = [i["metric_detect_delay_days"] for i in incidents if "metric_detect_delay_days" in i]
    if delays:
        summary["metric_detect_delay_days_median"] = statistics.median(delays)
    for m in METHODS:
        ranks = [i["root_rank_at_first_detection"][m] for i in incidents if "root_rank_at_first_detection" in i]
        n = len(ranks)
        summary[f"rca_{m}"] = {"top1": f"{sum(r == 1 for r in ranks)}/{n}", "top3": f"{sum(r is not None and r <= 3 for r in ranks)}/{n}",
                               "missed": sum(r is None for r in ranks)}
    report = {"summary": summary, "incidents": incidents,
              "clean_run": {"anomalies": [a.__dict__ for a in clean.anomalies], "timings": clean.timings,
                            "rows_loaded": clean.ingest["rows_loaded"]},
              "bench_seconds": round(time.perf_counter() - t0, 1)}
    Path(out).parent.mkdir(parents=True, exist_ok=True)
    Path(out).write_text(json.dumps(report, indent=2, default=str))
    return report
