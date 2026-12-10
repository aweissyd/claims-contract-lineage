"""claimwatch CLI. Each stage is a subcommand so the Airflow DAG (dags/claims_daily.py) can run,
retry and alert on them one at a time; ``run`` chains them for local use."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path


def _generate(a) -> None:
    from .x12.generator import DEFAULT_INCIDENTS, generate

    world = generate(days=a.days, incidents=[] if a.clean else DEFAULT_INCIDENTS)
    out = Path(a.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    for f in world.files:
        (out / f["name"]).write_text(f["text"])
    (out / "_providers.json").write_text(json.dumps(world.providers))
    print(f"wrote {len(world.files)} X12 files -> {out}")


def _landed(files_dir: str) -> list[dict]:
    from .x12.generator import START

    files = []
    for p in sorted(Path(files_dir).glob("*.x12")):
        kind, sender, ymd = p.stem.split("_")[:3]
        day = (int(ymd[:4]), int(ymd[4:6]), int(ymd[6:]))
        from datetime import date

        files.append({"day": (date(*day) - START).days, "kind": kind, "name": p.name,
                      "payer": sender if kind == "835" else None, "text": p.read_text()})
    return sorted(files, key=lambda f: (f["day"], f["kind"], f["name"]))


def _ingest(a) -> None:
    from .ingest import ingest_files, write_reference
    from .pipeline import CONTRACTS

    stats = ingest_files(_landed(a.files_dir), a.db, str(CONTRACTS))
    write_reference(a.db, json.loads((Path(a.files_dir) / "_providers.json").read_text()))
    print(json.dumps({k: v for k, v in stats.items() if k != "files_837_per_day"}, indent=2))


def _build(a) -> None:
    from .pipeline import dbt_build

    dbt_build(a.db)
    print("dbt build ok")


def _detect(a) -> None:
    import duckdb

    from .monitor.detect import detect
    from .monitor.lineage import Lineage
    from .monitor.profile import build_profiles, drift_scores
    from .monitor.rca import Evidence, rank
    from .pipeline import DBT_DIR

    con = duckdb.connect(a.db, read_only=True)
    violations = con.execute("SELECT * FROM contract_violations").df()
    con.close()
    ev = Evidence(drift_scores(build_profiles(a.db)), violations)
    lineage = Lineage(DBT_DIR / "target" / "manifest.json")
    incidents = [{"day": an.day, "metric": an.key, "value": an.value, "baseline": an.baseline, "z": an.z,
                  "root_cause_candidates": rank(an, lineage, ev)[:3]}
                 for an in detect(a.db) if a.day is None or an.day == a.day]
    Path(a.out).parent.mkdir(parents=True, exist_ok=True)
    Path(a.out).write_text(json.dumps(incidents, indent=2, default=str))
    print(f"{len(incidents)} anomalies -> {a.out}")


def _violations(a) -> None:
    import duckdb

    con = duckdb.connect(a.db, read_only=True)
    q = "SELECT * FROM contract_violations WHERE (? IS NULL OR severity = ?) AND (? IS NULL OR day = ?) ORDER BY day"
    df = con.execute(q, [a.severity, a.severity, a.day, a.day]).df()
    con.close()
    print(df.to_string(index=False) if len(df) else "no violations")
    sys.exit(3 if (a.fail_on_any and len(df)) else 0)


def _run(a) -> None:
    from .pipeline import run
    from .x12.generator import DEFAULT_INCIDENTS

    res = run(a.db, [] if a.clean else DEFAULT_INCIDENTS, days=a.days)
    print(json.dumps({"ingest": {k: v for k, v in res.ingest.items() if k != "files_837_per_day"},
                      "anomalies": len(res.anomalies), "timings": res.timings}, indent=2))
    for an in sorted(res.anomalies, key=lambda x: x.day)[:25]:
        top = res.rca[(an.mart, an.metric, an.dim, an.day)]["column_lineage"][:2]
        print(f"day {an.day:2d}  {an.key:55s} -> {top}")


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(prog="claimwatch")
    sub = p.add_subparsers(dest="cmd", required=True)
    g = sub.add_parser("generate", help="write a 60-day X12 837/835 landing directory")
    g.add_argument("--out-dir", default="data/landing")
    g.add_argument("--days", type=int, default=90)
    g.add_argument("--clean", action="store_true")
    g.set_defaults(fn=_generate)
    i = sub.add_parser("ingest", help="parse landed X12, enforce contracts, load bronze")
    i.add_argument("--files-dir", default="data/landing")
    i.add_argument("--db", default="data/warehouse.duckdb")
    i.set_defaults(fn=_ingest)
    b = sub.add_parser("build", help="dbt build (models + tests)")
    b.add_argument("--db", default="data/warehouse.duckdb")
    b.set_defaults(fn=_build)
    d = sub.add_parser("detect", help="metric anomalies with ranked root-cause columns -> json")
    d.add_argument("--db", default="data/warehouse.duckdb")
    d.add_argument("--day", type=int)
    d.add_argument("--out", default="data/incidents.json")
    d.set_defaults(fn=_detect)
    v = sub.add_parser("violations", help="list contract violations (exit 3 with --fail-on-any)")
    v.add_argument("--db", default="data/warehouse.duckdb")
    v.add_argument("--severity", choices=["block", "warn"])
    v.add_argument("--day", type=int)
    v.add_argument("--fail-on-any", action="store_true")
    v.set_defaults(fn=_violations)
    r = sub.add_parser("run", help="generate -> ingest -> build -> detect, in one process")
    r.add_argument("--db", default="data/warehouse.duckdb")
    r.add_argument("--clean", action="store_true")
    r.add_argument("--days", type=int, default=90)
    r.set_defaults(fn=_run)
    bb = sub.add_parser("bench", help="isolated-incident benchmark -> reports/bench.json")
    bb.add_argument("--out", default="reports/bench.json")
    bb.set_defaults(fn=lambda a: print(json.dumps(__import__("claimwatch.bench", fromlist=["main"]).main(out=a.out)["summary"], indent=2)))
    s = sub.add_parser("serve")
    s.add_argument("--port", type=int, default=8200)
    s.set_defaults(fn=lambda a: __import__("uvicorn").run("claimwatch.api:app", host="0.0.0.0", port=a.port))
    lin = sub.add_parser("lineage", help="bronze columns a mart column depends on")
    lin.add_argument("model")
    lin.add_argument("column")
    lin.set_defaults(fn=_lineage)
    a = p.parse_args(argv)
    a.fn(a)


def _lineage(a) -> None:
    from .monitor.lineage import Lineage
    from .pipeline import DBT_DIR

    for dep in sorted(Lineage(DBT_DIR / "target" / "manifest.json").deps(a.model, a.column), key=lambda x: x.hops):
        print(f"{dep.hops}  {dep.kind:10s} {dep.table}.{dep.column}")


if __name__ == "__main__":
    main()
