"""Read API over a claimwatch warehouse: contracts, violations, metrics, incidents, lineage."""

from __future__ import annotations

import os
from functools import lru_cache
from pathlib import Path
from typing import Any

import duckdb
from fastapi import FastAPI, HTTPException, Query

from .contracts.engine import load_contracts
from .monitor.detect import METRICS, detect
from .monitor.lineage import Lineage
from .monitor.profile import build_profiles, drift_scores
from .monitor.rca import METHODS, Evidence, rank
from .pipeline import CONTRACTS, DBT_DIR

DB = os.environ.get("CLAIMWATCH_DB", "data/warehouse.duckdb")
app = FastAPI(title="claimwatch", version="0.1.0")


def _con():
    if not Path(DB).exists():
        raise HTTPException(503, f"warehouse not found at {DB}: run `claimwatch run` first")
    return duckdb.connect(DB, read_only=True)


@lru_cache(maxsize=1)
def _lineage() -> Lineage:
    return Lineage(DBT_DIR / "target" / "manifest.json")


@lru_cache(maxsize=1)
def _evidence() -> Evidence:
    con = _con()
    try:
        v = con.execute("SELECT * FROM contract_violations").df()
    finally:
        con.close()
    return Evidence(drift_scores(build_profiles(DB)), v)


@app.get("/healthz")
def healthz() -> dict:
    return {"status": "ok", "warehouse": DB, "ready": Path(DB).exists()}


@app.get("/contracts")
def contracts() -> dict:
    return load_contracts(CONTRACTS)


@app.get("/violations")
def violations(day: int | None = None, table: str | None = None) -> list[dict]:
    con = _con()
    try:
        df = con.execute("SELECT * FROM contract_violations ORDER BY day, \"table\", \"column\"").df()
    finally:
        con.close()
    if day is not None:
        df = df[df["day"] == day]
    if table:
        df = df[df["table"] == table]
    return df.to_dict("records")


@app.get("/metrics/{mart}/{metric}")
def metric_series(mart: str, metric: str, dim: str | None = None) -> list[dict]:
    spec = next((m for m in METRICS if m[0] == mart and m[1] == metric), None)
    if spec is None:
        raise HTTPException(404, f"{mart}.{metric} is not a monitored metric")
    con = _con()
    try:
        df = con.execute(f"SELECT {spec[2]} AS dim, received_day AS day, {metric} AS value FROM {mart} ORDER BY day").df()
    finally:
        con.close()
    if dim:
        df = df[df["dim"] == dim]
    return df.to_dict("records")


@app.get("/incidents")
def incidents(method: str = Query("column_lineage"), top: int = Query(3, ge=1, le=10)) -> list[dict[str, Any]]:
    if method not in METHODS:
        raise HTTPException(422, f"method must be one of {METHODS}")
    out = []
    for a in sorted(detect(DB), key=lambda a: (a.day, a.key)):
        out.append({"day": a.day, "metric": a.key, "value": a.value, "baseline": a.baseline, "z": a.z,
                    "root_cause_candidates": [{"table": t, "column": c, "score": s}
                                              for t, c, s in rank(a, _lineage(), _evidence(), method)[:top]]})
    return out


@app.get("/lineage/{model}/{column}")
def lineage(model: str, column: str) -> dict:
    L = _lineage()
    if not L.is_model(model):
        raise HTTPException(404, f"unknown model {model}")
    deps = sorted(L.deps(model, column), key=lambda d: (d.hops, d.table, d.column))
    return {"model": model, "column": column,
            "depends_on": [{"table": d.table, "column": d.column, "kind": d.kind, "hops": d.hops} for d in deps],
            "upstream_tables": sorted(L.upstream_tables(model))}
