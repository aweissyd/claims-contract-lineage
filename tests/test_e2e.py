"""End to end through the CLI stages the Airflow DAG runs: generate -> ingest -> build -> detect."""

import ast
import json
import re
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from claimwatch.cli import main as cli

pytestmark = pytest.mark.e2e


@pytest.fixture(scope="module")
def warehouse(tmp_path_factory):
    d = tmp_path_factory.mktemp("cw")
    cli(["generate", "--out-dir", str(d / "landing")])
    db = str(d / "wh.duckdb")
    cli(["ingest", "--files-dir", str(d / "landing"), "--db", db])
    cli(["build", "--db", db])
    cli(["detect", "--db", db, "--out", str(d / "incidents.json")])
    return d, db


def test_detect_finds_semantic_incidents_contracts_cannot(warehouse):
    d, _ = warehouse
    incidents = json.loads((d / "incidents.json").read_text())
    tops = {(i["root_cause_candidates"][0][0], i["root_cause_candidates"][0][1]) for i in incidents if i["root_cause_candidates"]}
    assert ("bronze_remits", "paid_amount") in tops            # cents
    assert ("bronze_claim_diagnoses", "icd10") in tops         # ICD dots
    assert ("bronze_remits", "status_code") in tops            # status 19: passes every contract


def test_lineage_includes_row_gating_columns(warehouse):
    from claimwatch.monitor.lineage import Lineage
    from claimwatch.pipeline import DBT_DIR

    deps = Lineage(DBT_DIR / "target" / "manifest.json").deps("mart_specialty_daily", "claim_volume")
    found = {(x.table, x.column, x.kind) for x in deps}
    assert ("bronze_claims", "billing_npi", "control") in found  # count(*) still depends on the join key


def test_api(warehouse, monkeypatch):
    _, db = warehouse
    monkeypatch.setenv("CLAIMWATCH_DB", db)
    import importlib

    import claimwatch.api as api

    importlib.reload(api)
    c = TestClient(api.app)
    assert c.get("/healthz").json()["ready"]
    v = c.get("/violations", params={"table": "claims"}).json()
    assert {x["column"] for x in v} == {"billing_npi"}
    lin = c.get("/lineage/mart_payer_daily/avg_paid").json()
    assert any(x["table"] == "bronze_remits" and x["column"] == "paid_amount" for x in lin["depends_on"])
    inc = c.get("/incidents", params={"top": 1}).json()
    assert inc and all(len(i["root_cause_candidates"]) == 1 for i in inc)
    assert c.get("/metrics/mart_payer_daily/nope").status_code == 404


def test_dag_only_calls_real_cli_subcommands():
    """The DAG must not reference commands that do not exist (checked without installing Airflow)."""
    src = Path("dags/claims_daily.py").read_text()
    ast.parse(src)
    used = set(re.findall(r"claimwatch (\w+)", src))
    import argparse

    from claimwatch import cli as cli_mod

    parser_cmds = set()
    orig = argparse.ArgumentParser.parse_args

    def capture(self, args=None, namespace=None):
        for action in self._actions:
            if isinstance(action, argparse._SubParsersAction):
                parser_cmds.update(action.choices)
        raise SystemExit(0)

    argparse.ArgumentParser.parse_args = capture
    try:
        with pytest.raises(SystemExit):
            cli_mod.main([])
    finally:
        argparse.ArgumentParser.parse_args = orig
    assert used and used <= parser_cmds, used - parser_cmds
