"""Run: python -m dq.demo"""
from __future__ import annotations

import json
import tempfile
from pathlib import Path

import pandas as pd

from . import generate as g
from .engine import Gate, run_checks
from .rules import rules_from_config

CONFIG = Path(__file__).resolve().parent.parent / "config" / "orders_rules.json"
NOW = pd.Timestamp("2026-01-31")   # fixed so the freshness check is deterministic


def show(res) -> None:
    r = res.report
    print(f"  rows in={r['rows_in']:,}  clean={r['rows_clean']:,}  quarantined={r['rows_quarantined']:,} "
          f"({r['quarantine_rate']:.2%})  rows with warnings={r['rows_with_warnings']}")
    print(f"  {'rule':<34}{'severity':<10}{'failed rows':>12}")
    for x in r["rules"]:
        print(f"  {x['rule']:<34}{x['severity']:<10}{x['failed_rows']:>12}")
    for d in r["dataset_checks"]:
        print(f"  dataset check {d['rule']:<20}{'PASS' if d['passed'] else 'FAIL'}  {d['detail']}")
    print(f"  GATE: {'PASSED' if res.passed else 'FAILED - ' + '; '.join(r['gate']['reasons'])}")


def main() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        customers = g.make_customers()
        customers.to_csv(Path(tmp, "customers.csv"), index=False)
        cfg = json.loads(CONFIG.read_text())
        rules, ds_rules = rules_from_config(cfg, Path(tmp))

        print("== Scenario A: a normal day (20,000 orders with a known number of injected defects)")
        orders, injected = g.make_orders()
        print("  injected:", ", ".join(f"{k}={len(v)}" for k, v in injected.items()))
        res = run_checks(orders, rules, ds_rules, Gate(0.05), now=NOW)
        show(res)
        print("\n  first quarantined rows:")
        print(res.quarantine.head(4)[["order_id", "customer_id", "status", "amount", "_dq_failed_rules"]].to_string(index=False, max_colwidth=40))
        out = Path(tmp, "out")
        res.write(out)
        print("\n  files written:", ", ".join(sorted(p.name for p in out.iterdir())))
        union = len(res.clean) + len(res.quarantine)
        print(f"  conservation check: clean + quarantine = {union:,} = rows in ({len(orders):,}) -> {union == len(orders)}")

        print("\n== Scenario B: a bad upstream deploy nulls out customer_id on 30% of rows")
        bad = orders.copy()
        bad.loc[bad.sample(frac=0.30, random_state=1).index, "customer_id"] = pd.NA
        res_b = run_checks(bad, rules, ds_rules, Gate(0.05), now=NOW)
        print(f"  quarantined={res_b.report['rows_quarantined']:,} ({res_b.report['quarantine_rate']:.2%})")
        print(f"  GATE: {'PASSED' if res_b.passed else 'FAILED - ' + '; '.join(res_b.report['gate']['reasons'])}")
        print("  -> the pipeline stops instead of silently loading a table that is 30% smaller than yesterday's")

        print("\n== Scenario C: the extract is stale and too small (only 400 rows, all from 12 days ago)")
        stale = orders.head(400).copy()
        stale["order_date"] = "2026-01-19"
        stale["ship_date"] = "2026-01-20"
        res_c = run_checks(stale, rules, ds_rules, Gate(0.05), now=NOW)
        for d in res_c.report["dataset_checks"]:
            print(f"  dataset check {d['rule']:<20}{'PASS' if d['passed'] else 'FAIL'}  {d['detail']}")
        print(f"  GATE: {'PASSED' if res_c.passed else 'FAILED - ' + '; '.join(res_c.report['gate']['reasons'])}")


if __name__ == "__main__":
    main()
