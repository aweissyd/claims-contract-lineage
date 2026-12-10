"""Column-level lineage from dbt's compiled SQL, with sqlglot.

Two kinds of dependency matter for root-cause analysis:

* **projection** - the source columns a metric's value is computed from
  (``avg_paid`` <- ``bronze_remits.paid_amount``);
* **control** - columns that decide *which rows* reach the metric: join keys, filters, group
  keys. ``claim_volume = count(*)`` has no projected inputs at all, yet it silently depends on
  ``bronze_claims.billing_npi`` through an inner join to the provider master. Table-level
  lineage cannot express this. Projection-only column lineage misses it.

Both are resolved recursively through staging/intermediate models down to bronze/ref columns,
with the hop distance kept for ranking.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path

import sqlglot
from sqlglot import exp
from sqlglot.lineage import lineage as sg_lineage


@dataclass(frozen=True)
class Dep:
    table: str
    column: str
    kind: str      # "projection" | "control"
    hops: int


def _bare(sql: str) -> str:
    """Strip catalog/schema so table names match dbt model names."""
    tree = sqlglot.parse_one(sql, dialect="duckdb")
    for t in tree.find_all(exp.Table):
        t.set("catalog", None)
        t.set("db", None)
    return tree.sql(dialect="duckdb")


class Lineage:
    def __init__(self, manifest_path: str | Path):
        manifest = json.loads(Path(manifest_path).read_text())
        self.models: dict[str, str] = {}
        for node in manifest["nodes"].values():
            if node["resource_type"] == "model" and node.get("compiled_code"):
                self.models[node["name"]] = _bare(node["compiled_code"])
        self._cache: dict[tuple[str, str], set[Dep]] = {}

    def is_model(self, name: str) -> bool:
        return name in self.models

    def _projection_leaves(self, model: str, column: str) -> list[tuple[str, str, int]]:
        try:
            root = sg_lineage(column, self.models[model], None, sources=self.models, dialect="duckdb")
        except Exception:  # noqa: BLE001 - e.g. count(*): no projected source column
            return []
        out = []

        def walk(node, depth):
            if not node.downstream:
                src = node.source
                if isinstance(src, exp.Table) and src.name and not self.is_model(src.name):
                    out.append((src.name, node.name.split(".")[-1], depth))
                return
            for child in node.downstream:
                walk(child, depth + 1)

        walk(root, 0)
        return out

    def _control_columns(self, model: str) -> list[tuple[str, str]]:
        """(table, column) referenced in JOIN ON / WHERE / GROUP BY of a model, alias-resolved."""
        tree = sqlglot.parse_one(self.models[model], dialect="duckdb")
        alias_to_table = {(t.alias or t.name): t.name for t in tree.find_all(exp.Table)}
        out = []
        clauses = [j.args.get("on") for j in tree.find_all(exp.Join)] + list(tree.find_all(exp.Where))
        clauses += list(tree.find_all(exp.Group))
        for clause in clauses:
            if clause is None:
                continue
            for col in clause.find_all(exp.Column):
                table = alias_to_table.get(col.table) if col.table else (next(iter(alias_to_table.values())) if len(alias_to_table) == 1 else None)
                if table:
                    out.append((table, col.name))
        return out

    def deps(self, model: str, column: str, hops: int = 0, _seen: frozenset = frozenset()) -> set[Dep]:
        """All bronze/ref columns a model column depends on, projection and control."""
        key = (model, column)
        if key in self._cache and hops == 0:
            return self._cache[key]
        result: set[Dep] = set()
        for table, col, depth in self._projection_leaves(model, column):
            result.add(Dep(table, col, "projection", hops + depth))
        for table, col in self._control_columns(model):
            if self.is_model(table):
                if (table, col) not in _seen:
                    for d in self.deps(table, col, hops + 1, _seen | {(table, col)}):
                        result.add(Dep(d.table, d.column, "control", d.hops))
            else:
                result.add(Dep(table, col, "control", hops + 1))
        # control columns of every upstream model on the path also gate this column's rows
        # (e.g. the CARC join inside int_remit_denials decides every denial category above it);
        # a control column on another model is resolved down to the bronze columns it comes from
        for up in self._upstream_models(model):
            for table, col in self._control_columns(up):
                if self.is_model(table):
                    for src, src_col, depth in self._projection_leaves(table, col):
                        result.add(Dep(src, src_col, "control", hops + 2 + depth))
                else:
                    result.add(Dep(table, col, "control", hops + 2))
        if hops == 0:
            self._cache[key] = result
        return result

    def _upstream_models(self, model: str) -> set[str]:
        seen: set[str] = set()
        stack = [model]
        while stack:
            m = stack.pop()
            for t in sqlglot.parse_one(self.models[m], dialect="duckdb").find_all(exp.Table):
                if self.is_model(t.name) and t.name not in seen:
                    seen.add(t.name)
                    stack.append(t.name)
        return seen

    def upstream_tables(self, model: str) -> set[str]:
        """Table-level lineage (what dbt's DAG gives): every source table upstream of a model."""
        tables = set()
        for m in {model} | self._upstream_models(model):
            for t in sqlglot.parse_one(self.models[m], dialect="duckdb").find_all(exp.Table):
                if not self.is_model(t.name):
                    tables.add(t.name)
        return tables
