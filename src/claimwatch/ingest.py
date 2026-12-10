"""Daily ingest: parse X12 files, enforce contracts, load bronze into DuckDB.

DuckDB stands in for the warehouse (Snowflake in production); dbt runs on top of it through
dbt-duckdb, so the same SQL models would run on Snowflake with a different profile.
"""

from __future__ import annotations

from collections import defaultdict
from pathlib import Path

import duckdb
import pandas as pd

from .contracts.engine import Violation, evaluate, load_contracts
from .x12.parser import parse_835, parse_837

BRONZE = ("claims", "claim_lines", "claim_diagnoses", "remits", "remit_adjustments")


def ingest_files(files: list[dict], db_path: str, contracts_path: str) -> dict:
    """Ingest files in arrival order. Returns violation and quarantine statistics."""
    contracts = load_contracts(contracts_path)
    frames: dict[str, list[pd.DataFrame]] = defaultdict(list)
    quarantine: dict[str, list[pd.DataFrame]] = defaultdict(list)
    landing: dict[str, list[pd.DataFrame]] = defaultdict(list)  # everything as received, for profiling
    violations: list[Violation] = []
    keys_seen: dict[str, set] = defaultdict(set)
    files_per_day: dict[int, int] = defaultdict(int)

    for f in files:
        parsed = parse_837(f["text"], f["name"], f["day"]) if f["kind"] == "837" else parse_835(f["text"], f["name"], f["day"])
        if f["kind"] == "837":
            files_per_day[f["day"]] += 1
        claim_payer = {c["claim_id"]: c["payer_id"] for c in parsed.get("claims", [])}
        blocked_remits: set[str] = set()
        for table, rows in parsed.items():  # 835: remits are evaluated before their adjustments
            df = pd.DataFrame(rows)
            if df.empty:
                continue
            if table == "remit_adjustments" and blocked_remits:
                # adjustments of a quarantined remit (e.g. a re-sent 835) must not flow on alone
                drop = df["claim_id"].isin(blocked_remits)
                quarantine[table].append(df[drop])
                df = df[~drop]
            df["received_day"] = f["day"]
            if "file_name" not in df:
                df["file_name"] = f["name"]
            # who sent the file: partition profiles by sender, never by a column that may itself be broken
            df["sender"] = f["payer"] if f["kind"] == "835" else f["name"].split("_")[1]
            if "payer_id" not in df and table in ("claim_lines", "claim_diagnoses"):
                df["payer_id"] = df["claim_id"].map(claim_payer)
            landing[table].append(df)
            contract = contracts.get(table, {})
            keep, bad, v = evaluate(table, df, contract, keys_seen[table], day=f["day"])
            violations += v
            if contract.get("key"):
                keys_seen[table].update(map(tuple, keep[contract["key"]].astype(str).to_numpy()))
            frames[table].append(keep)
            if len(bad):
                quarantine[table].append(bad)
                if table == "remits":
                    blocked_remits |= set(bad["claim_id"])

    expected = contracts.get("claims", {}).get("freshness", {}).get("expected_files_per_weekday")
    con = duckdb.connect(db_path)
    try:
        for table in BRONZE:
            raw = pd.concat(landing[table], ignore_index=True) if landing.get(table) else pd.DataFrame()
            con.execute(f"DROP TABLE IF EXISTS landing_{table}")
            con.register("raw_view", raw)
            con.execute(f"CREATE TABLE landing_{table} AS SELECT * FROM raw_view")
            con.unregister("raw_view")
            df = pd.concat(frames[table], ignore_index=True) if frames.get(table) else pd.DataFrame()
            con.execute(f"DROP TABLE IF EXISTS bronze_{table}")
            con.register("df_view", df)
            con.execute(f"CREATE TABLE bronze_{table} AS SELECT * FROM df_view")
            con.unregister("df_view")
        vdf = pd.DataFrame([v.as_dict() for v in violations]) if violations else pd.DataFrame(
            columns=["table", "column", "rule", "severity", "rows", "examples", "day", "file_name"])
        vdf["examples"] = vdf["examples"].astype(str)
        con.execute("DROP TABLE IF EXISTS contract_violations")
        con.register("vdf", vdf)
        con.execute("CREATE TABLE contract_violations AS SELECT * FROM vdf")
    finally:
        con.close()
    return {
        "files": len(files),
        "rows_loaded": {t: int(sum(len(x) for x in frames.get(t, []))) for t in BRONZE},
        "rows_quarantined": {t: int(sum(len(x) for x in quarantine.get(t, []))) for t in quarantine},
        "violations": len(violations),
        "expected_837_files_per_weekday": expected,
        "files_837_per_day": dict(files_per_day),
    }


def write_reference(db_path: str, providers: list[dict]) -> None:
    """Reference dimensions dbt joins against (provider master, CARC categories, DX categories)."""
    from .x12.generator import DENIAL_CARC, DX, PAYERS

    con = duckdb.connect(db_path)
    try:
        frames = {
            "ref_providers": pd.DataFrame(providers),
            "ref_payers": pd.DataFrame([{"payer_id": k, "payer_name": v[0]} for k, v in PAYERS.items()]),
            "ref_carc": pd.DataFrame([{"carc": c, "denial_category": cat} for c, cat, _ in DENIAL_CARC]
                                     + [{"carc": "45", "denial_category": "contractual"},
                                        {"carc": "2", "denial_category": "coinsurance"}]),
            "ref_dx": pd.DataFrame([{"icd10": k, "condition": v, "chronic": v != "other"} for k, v in DX.items()]),
        }
        for name, df in frames.items():
            con.execute(f"DROP TABLE IF EXISTS {name}")
            con.register("x", df)
            con.execute(f"CREATE TABLE {name} AS SELECT * FROM x")
            con.unregister("x")
    finally:
        con.close()


def ensure_dir(p: str) -> str:
    Path(p).parent.mkdir(parents=True, exist_ok=True)
    return p
