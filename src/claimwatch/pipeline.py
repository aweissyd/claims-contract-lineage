"""One end-to-end run: X12 files -> contracts -> bronze -> dbt -> profiles -> anomalies -> RCA."""

from __future__ import annotations

import os
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path

import duckdb
import pandas as pd

from .ingest import ingest_files, write_reference
from .monitor.detect import Anomaly, detect
from .monitor.lineage import Lineage
from .monitor.profile import build_profiles, drift_scores
from .monitor.rca import METHODS, Evidence, rank
from .x12.generator import Incident, generate

ROOT = Path(__file__).resolve().parents[2]
DBT_DIR = ROOT / "dbt"
CONTRACTS = ROOT / "contracts" / "bronze.yml"


@dataclass
class RunResult:
    db_path: str
    ingest: dict
    anomalies: list[Anomaly]
    rca: dict[tuple, dict[str, list]] = field(default_factory=dict)
    violations: pd.DataFrame | None = None
    timings: dict = field(default_factory=dict)


def dbt_build(db_path: str) -> None:
    env = {**os.environ, "CLAIMWATCH_DB": str(Path(db_path).resolve())}
    dbt = Path(sys.executable).with_name("dbt")
    proc = subprocess.run([str(dbt), "build", "--project-dir", str(DBT_DIR), "--profiles-dir", str(DBT_DIR),
                           "--quiet"], env=env, capture_output=True, text=True, cwd=DBT_DIR)
    if proc.returncode != 0:
        raise RuntimeError(f"dbt build failed:\n{proc.stdout[-3000:]}\n{proc.stderr[-2000:]}")


def run(db_path: str, incidents: list[Incident] | None, days: int = 90, seed: int = 31) -> RunResult:
    t = {}
    t0 = time.perf_counter()
    Path(db_path).parent.mkdir(parents=True, exist_ok=True)
    if Path(db_path).exists():
        Path(db_path).unlink()
    world = generate(days=days, seed=seed, incidents=incidents)
    ing = ingest_files(world.files, db_path, str(CONTRACTS))
    write_reference(db_path, world.providers)
    t["ingest_s"] = round(time.perf_counter() - t0, 2)
    t1 = time.perf_counter()
    dbt_build(db_path)
    t["dbt_build_s"] = round(time.perf_counter() - t1, 2)
    t2 = time.perf_counter()
    profiles = build_profiles(db_path)
    drift = drift_scores(profiles)
    con = duckdb.connect(db_path, read_only=True)
    violations = con.execute("SELECT * FROM contract_violations").df()
    con.close()
    anomalies = detect(db_path)
    t["profile_detect_s"] = round(time.perf_counter() - t2, 2)
    t3 = time.perf_counter()
    lineage = Lineage(DBT_DIR / "target" / "manifest.json")
    ev = Evidence(drift, violations)
    rca = {(a.mart, a.metric, a.dim, a.day): {m: rank(a, lineage, ev, m)[:10] for m in METHODS} for a in anomalies}
    t["rca_s"] = round(time.perf_counter() - t3, 2)
    return RunResult(db_path, ing, anomalies, rca, violations, t)
