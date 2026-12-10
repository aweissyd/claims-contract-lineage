"""Evaluate YAML data contracts against a bronze batch (a pandas frame per table).

Returns the rows to keep, the quarantined rows, and one violation record per (rule, column)
with counts and examples. Contracts are evaluated per file batch, before anything is loaded,
so a blocking violation never reaches a model.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pandas as pd
import yaml


@dataclass
class Violation:
    table: str
    column: str
    rule: str
    severity: str
    rows: int
    examples: list[Any]
    day: int | None = None
    file_name: str | None = None

    def as_dict(self) -> dict[str, Any]:
        return self.__dict__.copy()


def load_contracts(path: str | Path) -> dict[str, dict]:
    return yaml.safe_load(Path(path).read_text())


def _type_ok(series: pd.Series, typ: str) -> pd.Series:
    if typ == "float":
        return pd.to_numeric(series, errors="coerce").notna() | series.isna()
    if typ == "date":
        return pd.to_datetime(series, errors="coerce").notna() | series.isna()
    return pd.Series(True, index=series.index)


def evaluate(table: str, df: pd.DataFrame, contract: dict, existing_keys: set | None = None,
             day: int | None = None) -> tuple[pd.DataFrame, pd.DataFrame, list[Violation]]:
    violations: list[Violation] = []
    blocked = pd.Series(False, index=df.index)
    file_name = df["file_name"].iloc[0] if "file_name" in df and len(df) else None

    def record(mask: pd.Series, column: str, rule: str, severity: str) -> None:
        nonlocal blocked
        n = int(mask.sum())
        if n:
            ex = df.loc[mask, column].head(3).tolist() if column in df else []
            violations.append(Violation(table, column, rule, severity, n, ex, day, file_name))
            if severity == "block":
                blocked |= mask

    for col, spec in (contract.get("columns") or {}).items():
        sev = spec.get("severity", "warn")
        s = df[col] if col in df else pd.Series(None, index=df.index, dtype=object)
        if spec.get("required"):
            record(s.isna() | (s.astype(str).str.len() == 0), col, "required", sev)
        record(~_type_ok(s, spec.get("type", "str")), col, f"type:{spec.get('type')}", sev)
        present = s.notna()
        if "pattern" in spec:
            record(present & ~s.astype(str).str.fullmatch(spec["pattern"]), col, "pattern", sev)
        if "allowed" in spec:
            record(present & ~s.astype(str).isin([str(v) for v in spec["allowed"]]), col, "allowed_values", sev)
        num = pd.to_numeric(s, errors="coerce")
        if "min" in spec:
            record(num < spec["min"], col, "min", sev)
        if "max" in spec:
            record(num > spec["max"], col, "max", sev)

    key = contract.get("key")
    if key and all(k in df for k in key):
        tuples = list(map(tuple, df[key].astype(str).to_numpy()))
        dup_in_batch = pd.Series(pd.Index(tuples).duplicated(keep="first"), index=df.index)
        seen = pd.Series([t in (existing_keys or set()) for t in tuples], index=df.index)
        record(dup_in_batch | seen, key[-1], "unique_key", contract.get("unique_severity", "warn"))

    for rule in contract.get("rules") or []:
        try:
            ok = df.eval(rule["expr"])
        except Exception:  # noqa: BLE001 - a broken rule is itself a violation, not a crash
            ok = pd.Series(False, index=df.index)
        col = rule["expr"].split()[0]
        record(~ok.fillna(False).astype(bool), col, rule["name"], rule.get("severity", "warn"))

    return df[~blocked], df[blocked], violations
