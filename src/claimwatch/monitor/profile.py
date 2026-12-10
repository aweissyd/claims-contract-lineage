"""Column profiles of the landing zone (as received, before contracts) and their drift.

For every (table, column, sender, day): null rate, numeric median, the distribution of value
*shapes* (digits -> 9, letters -> A: '1234567890' -> '9999999999', 'E11.9' -> 'A99.9'), the
top-value distribution, and the key-duplicate rate. Drift is a robust surprise score against
the same sender's previous 14 days, so it is comparable across very different columns.
"""

from __future__ import annotations

import re

import duckdb
import numpy as np
import pandas as pd

TABLES = {
    # table: (columns to profile, key for duplicate rate)
    "claims": (["billing_npi", "payer_id", "member_id", "total_charge", "place_of_service"], ["claim_id"]),
    "claim_lines": (["cpt", "line_charge", "units", "service_date"], ["claim_id", "line_no"]),
    "claim_diagnoses": (["icd10", "qualifier"], ["claim_id", "seq"]),
    "remits": (["status_code", "charge_amount", "paid_amount", "patient_resp", "payer_id", "paid_date", "trace_number"],
               ["claim_id", "trace_number"]),
    "remit_adjustments": (["group_code", "carc", "amount"], None),
}
HIGH_CARDINALITY = {"member_id", "billing_npi", "trace_number"}  # compare shapes, not values
_SHAPE = (re.compile(r"\d"), re.compile(r"[A-Za-z]"))


def shape(v) -> str:
    if v is None or (isinstance(v, float) and np.isnan(v)):
        return "<null>"
    s = str(v)
    return _SHAPE[1].sub("A", _SHAPE[0].sub("9", s))


def _dist(values: pd.Series, top: int = 25) -> pd.Series:
    vc = values.value_counts(normalize=True)
    if len(vc) > top:
        vc = pd.concat([vc.iloc[:top], pd.Series({"<other>": vc.iloc[top:].sum()})])
    return vc


def psi(cur: pd.Series, base: pd.Series, eps: float = 1e-4) -> float:
    idx = cur.index.union(base.index)
    c, b = cur.reindex(idx, fill_value=0) + eps, base.reindex(idx, fill_value=0) + eps
    return float(((c - b) * np.log(c / b)).sum())


def build_profiles(db_path: str) -> pd.DataFrame:
    """One row per (table, column, sender, day) with raw distributions kept for PSI."""
    con = duckdb.connect(db_path, read_only=True)
    rows = []
    try:
        for table, (cols, key) in TABLES.items():
            df = con.execute(f"SELECT * FROM landing_{table}").df()
            if df.empty:
                continue
            for (sender, day), g in df.groupby(["sender", "received_day"]):
                dup = float(g.duplicated(key).mean()) if key else 0.0
                for col in cols:
                    s = g[col]
                    num = pd.to_numeric(s, errors="coerce")
                    rows.append({
                        "table": table, "column": col, "sender": sender, "day": int(day), "n": len(g),
                        "null_rate": float(s.isna().mean()), "dup_rate": dup,
                        "median": float(num.median()) if num.notna().any() else np.nan,
                        "shapes": _dist(s.map(shape)),
                        "values": None if col in HIGH_CARDINALITY or num.notna().mean() > 0.9 else _dist(s.astype(str)),
                    })
    finally:
        con.close()
    return pd.DataFrame(rows)


def _robust_z(x: float, hist: np.ndarray, floor: float) -> float:
    if len(hist) < 5 or np.isnan(x):
        return 0.0
    med = np.median(hist)
    mad = 1.4826 * np.median(np.abs(hist - med))
    return float(abs(x - med) / max(mad, floor * max(abs(med), 1e-9), 1e-9))


def drift_scores(profiles: pd.DataFrame, window: int = 14) -> pd.DataFrame:
    """Surprise score per (table, column, sender, day): the max of standardised features."""
    out = []
    for (table, col, sender), g in profiles.groupby(["table", "column", "sender"]):
        g = g.sort_values("day").reset_index(drop=True)
        for _, row in g.iterrows():
            hist = g[(g["day"] < row["day"]) & (g["day"] >= row["day"] - window)]
            if len(hist) < 5:
                out.append({"table": table, "column": col, "sender": sender, "day": row["day"], "drift": 0.0})
                continue
            base_shapes = pd.concat(list(hist["shapes"])).groupby(level=0).sum() / len(hist)
            feats = {
                "shape_psi": psi(row["shapes"], base_shapes) / 0.05,
                "null": _robust_z(row["null_rate"], hist["null_rate"].to_numpy(), 0.05),
                "dup": _robust_z(row["dup_rate"], hist["dup_rate"].to_numpy(), 0.05),
                "median": _robust_z(np.log1p(abs(row["median"])) if not np.isnan(row["median"]) else np.nan,
                                    np.log1p(np.abs(hist["median"].dropna().to_numpy())), 0.02),
            }
            if row["values"] is not None and hist["values"].notna().all():
                base_vals = pd.concat(list(hist["values"])).groupby(level=0).sum() / len(hist)
                feats["value_psi"] = psi(row["values"], base_vals) / 0.05
            top = max(feats, key=feats.get)
            out.append({"table": table, "column": col, "sender": sender, "day": int(row["day"]),
                        "drift": round(min(feats[top], 100.0), 3), "feature": top})
    return pd.DataFrame(out)
