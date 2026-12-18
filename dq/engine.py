"""Run rules, split the data into clean and quarantined rows, and decide whether the pipeline may continue."""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

import pandas as pd

from .rules import DatasetRule, RowRule


@dataclass(frozen=True)
class Gate:
    """Circuit breaker: stop the pipeline when too many rows are bad, even though they were quarantined."""
    max_quarantine_rate: float = 0.05


@dataclass
class Result:
    clean: pd.DataFrame
    quarantine: pd.DataFrame
    report: dict = field(default_factory=dict)

    @property
    def passed(self) -> bool:
        return bool(self.report["gate"]["passed"])

    def write(self, outdir: Path) -> None:
        outdir.mkdir(parents=True, exist_ok=True)
        self.clean.to_csv(outdir / "clean.csv", index=False)
        self.quarantine.to_csv(outdir / "quarantine.csv", index=False)
        (outdir / "report.json").write_text(json.dumps(self.report, indent=2, default=str))


def run_checks(
    df: pd.DataFrame,
    row_rules: list[RowRule],
    dataset_rules: Optional[list[DatasetRule]] = None,
    gate: Gate = Gate(),
    now: Optional[pd.Timestamp] = None,
) -> Result:
    now = now if now is not None else pd.Timestamp.now()
    fails = pd.DataFrame({r.name: r.failed(df) for r in row_rules}, index=df.index) if row_rules else pd.DataFrame(index=df.index)
    err_cols = [r.name for r in row_rules if r.severity == "error"]
    to_quarantine = fails[err_cols].any(axis=1) if err_cols else pd.Series(False, index=df.index)

    quarantine = df[to_quarantine].copy()
    if len(quarantine):
        quarantine["_dq_failed_rules"] = fails.loc[to_quarantine, err_cols].apply(
            lambda row: ";".join(c for c in err_cols if row[c]), axis=1)
    else:
        quarantine["_dq_failed_rules"] = pd.Series(dtype="string")
    clean = df[~to_quarantine].copy()

    rules_report = [{
        "rule": r.name, "severity": r.severity, "failed_rows": int(fails[r.name].sum()),
        "failed_pct": round(100 * float(fails[r.name].mean()), 3) if len(df) else 0.0,
    } for r in row_rules]

    dataset_report, dataset_errors = [], 0
    for d in dataset_rules or []:
        ok, detail = d.check(df, now)
        dataset_report.append({"rule": d.name, "severity": d.severity, "passed": bool(ok), "detail": detail})
        dataset_errors += int(not ok and d.severity == "error")

    rate = len(quarantine) / len(df) if len(df) else 0.0
    reasons = []
    if rate > gate.max_quarantine_rate:
        reasons.append(f"quarantine rate {rate:.2%} exceeds limit {gate.max_quarantine_rate:.2%}")
    if dataset_errors:
        reasons.append(f"{dataset_errors} dataset-level check(s) failed")
    report = {
        "rows_in": len(df), "rows_clean": len(clean), "rows_quarantined": len(quarantine),
        "rows_with_warnings": int(fails[[r.name for r in row_rules if r.severity == "warn"]].any(axis=1).sum())
        if any(r.severity == "warn" for r in row_rules) else 0,
        "quarantine_rate": round(rate, 6),
        "rules": rules_report, "dataset_checks": dataset_report,
        "gate": {"max_quarantine_rate": gate.max_quarantine_rate, "passed": not reasons, "reasons": reasons},
    }
    return Result(clean=clean, quarantine=quarantine, report=report)
