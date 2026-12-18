"""Rule definitions.

Row-level rules return a boolean Series that is True where the row FAILS the rule.
Semantics are SQL-like: NULL passes every rule except ``not_null`` (so one defect is reported once).
Dataset-level rules return (passed, detail).
"""
from __future__ import annotations

import operator
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

import pandas as pd


class RuleConfigError(ValueError):
    """The rules file or the data does not match what a rule needs."""


def _col(df: pd.DataFrame, name: str, rule: str) -> pd.Series:
    if name not in df.columns:
        raise RuleConfigError(f"rule '{rule}': column '{name}' not found (available: {', '.join(map(str, df.columns))})")
    return df[name]


@dataclass
class RowRule:
    kind: str
    column: str
    severity: str = "error"                  # 'error' -> quarantine the row, 'warn' -> keep it, just report
    name: Optional[str] = None
    params: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.severity not in ("error", "warn"):
            raise RuleConfigError(f"rule {self.kind}:{self.column}: severity must be 'error' or 'warn'")
        self.name = self.name or f"{self.kind}:{self.column}"

    def failed(self, df: pd.DataFrame) -> pd.Series:
        s = _col(df, self.column, self.name)
        p = self.params
        if self.kind == "not_null":
            return s.isna() | (s.astype("string").str.strip() == "")
        if self.kind == "unique":
            return s.notna() & s.duplicated(keep="first")
        if self.kind == "allowed_values":
            return s.notna() & ~s.isin(p["values"])
        if self.kind == "regex":
            ok = s.astype("string").str.fullmatch(p["pattern"]).fillna(False).astype(bool)
            return s.notna() & ~ok
        if self.kind == "in_range":
            num = pd.to_numeric(s, errors="coerce")
            bad_type = s.notna() & num.isna()
            lo, hi = p.get("min"), p.get("max")
            out = pd.Series(False, index=s.index)
            if lo is not None:
                out |= num < lo
            if hi is not None:
                out |= num > hi
            return bad_type | out.fillna(False)
        if self.kind == "foreign_key":
            return s.notna() & ~s.isin(p["reference_values"])
        if self.kind == "column_compare":
            ops = {">=": operator.ge, ">": operator.gt, "<=": operator.le, "<": operator.lt, "==": operator.eq}
            other = _col(df, p["other"], self.name)
            a, b = _maybe_dates(s), _maybe_dates(other)
            both = a.notna() & b.notna()
            return both & ~ops[p["op"]](a, b)
        raise RuleConfigError(f"unknown row rule type '{self.kind}'")


def _maybe_dates(s: pd.Series) -> pd.Series:
    num = pd.to_numeric(s, errors="coerce")
    if num.notna().sum() >= s.notna().sum() and s.notna().any():
        return num
    return pd.to_datetime(s, errors="coerce")


@dataclass
class DatasetRule:
    kind: str
    severity: str = "error"
    name: Optional[str] = None
    params: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        self.name = self.name or self.kind

    def check(self, df: pd.DataFrame, now: pd.Timestamp) -> tuple[bool, str]:
        p = self.params
        if self.kind == "min_row_count":
            return len(df) >= p["min"], f"{len(df)} rows (minimum {p['min']})"
        if self.kind == "freshness":
            col = pd.to_datetime(_col(df, p["column"], self.name), errors="coerce")
            if col.notna().sum() == 0:
                return False, f"no parsable dates in '{p['column']}'"
            newest = col.max()
            age = (now - newest).days
            return age <= p["max_age_days"], f"newest {p['column']} is {newest.date()} ({age} days old, limit {p['max_age_days']})"
        raise RuleConfigError(f"unknown dataset rule type '{self.kind}'")


ROW_KINDS = {"not_null", "unique", "allowed_values", "regex", "in_range", "foreign_key", "column_compare"}
DATASET_KINDS = {"min_row_count", "freshness"}


def rules_from_config(config: dict, base_dir: Optional[Path] = None) -> tuple[list[RowRule], list[DatasetRule]]:
    """Build rules from a parsed JSON config. ``foreign_key`` can load its reference values from a CSV."""
    row_rules: list[RowRule] = []
    dataset_rules: list[DatasetRule] = []
    for i, item in enumerate(config.get("rules", [])):
        item = dict(item)
        kind = item.pop("type", None)
        severity = item.pop("severity", "error")
        name = item.pop("name", None)
        if kind in ROW_KINDS:
            column = item.pop("column", None)
            if column is None:
                raise RuleConfigError(f"rule #{i} ({kind}): 'column' is required")
            if kind == "foreign_key":
                if "reference_values" not in item:
                    ref = Path(item.pop("reference_file"))
                    ref = ref if ref.is_absolute() or base_dir is None else base_dir / ref
                    item["reference_values"] = set(pd.read_csv(ref)[item.pop("reference_column", column)].dropna())
            missing = {"allowed_values": "values", "regex": "pattern", "column_compare": "other"}.get(kind)
            if missing and missing not in item:
                raise RuleConfigError(f"rule #{i} ({kind}): '{missing}' is required")
            if kind == "column_compare" and item.get("op") not in {">=", ">", "<=", "<", "=="}:
                raise RuleConfigError(f"rule #{i} (column_compare): 'op' must be one of >=, >, <=, <, ==")
            if kind == "regex":
                re.compile(item["pattern"])
            row_rules.append(RowRule(kind, column, severity, name, item))
        elif kind in DATASET_KINDS:
            dataset_rules.append(DatasetRule(kind, severity, name, item))
        else:
            raise RuleConfigError(f"rule #{i}: unknown type '{kind}'. Known: {sorted(ROW_KINDS | DATASET_KINDS)}")
    return row_rules, dataset_rules
