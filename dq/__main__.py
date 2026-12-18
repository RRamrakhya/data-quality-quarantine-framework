"""CLI: python -m dq --input data.csv --rules rules.json --outdir out [--max-quarantine-rate 0.05]

Exit code 0 = gate passed, 1 = gate failed (use it to stop an orchestrated pipeline), 2 = bad config.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import pandas as pd

from .engine import Gate, run_checks
from .rules import RuleConfigError, rules_from_config


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="dq", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--input", required=True)
    ap.add_argument("--rules", required=True)
    ap.add_argument("--outdir", required=True)
    ap.add_argument("--max-quarantine-rate", type=float, default=0.05)
    a = ap.parse_args(argv)
    try:
        cfg_path = Path(a.rules)
        row_rules, ds_rules = rules_from_config(json.loads(cfg_path.read_text()), cfg_path.parent)
        df = pd.read_csv(a.input)
        res = run_checks(df, row_rules, ds_rules, Gate(a.max_quarantine_rate))
    except (RuleConfigError, FileNotFoundError, json.JSONDecodeError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    res.write(Path(a.outdir))
    r = res.report
    print(f"{r['rows_in']} rows -> {r['rows_clean']} clean, {r['rows_quarantined']} quarantined "
          f"({r['quarantine_rate']:.2%}); gate {'PASSED' if res.passed else 'FAILED: ' + '; '.join(r['gate']['reasons'])}")
    return 0 if res.passed else 1


if __name__ == "__main__":
    sys.exit(main())
