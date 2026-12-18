import json
from pathlib import Path

import pandas as pd
import pytest

from dq import Gate, RuleConfigError, rules_from_config, run_checks
from dq import generate as g
from dq.__main__ import main as cli_main
from dq.rules import DatasetRule, RowRule

NOW = pd.Timestamp("2026-01-31")
CONFIG = Path(__file__).resolve().parent.parent / "config" / "orders_rules.json"


def failed(rule, df):
    return list(rule.failed(df)[lambda s: s].index)


def test_not_null_catches_none_and_blank_strings():
    df = pd.DataFrame({"a": ["x", None, "  ", "y"]})
    assert failed(RowRule("not_null", "a"), df) == [1, 2]


def test_unique_flags_only_later_copies():
    df = pd.DataFrame({"a": [1, 2, 1, 1, None, None]})
    assert failed(RowRule("unique", "a"), df) == [2, 3]          # NULLs are not duplicates of each other


def test_in_range_bounds_and_non_numeric():
    df = pd.DataFrame({"a": [5, -1, 11, "abc", None]})
    assert failed(RowRule("in_range", "a", params={"min": 0, "max": 10}), df) == [1, 2, 3]


def test_regex_must_match_whole_value():
    df = pd.DataFrame({"a": ["a@b.co", "a@b", "x a@b.co", None]})
    assert failed(RowRule("regex", "a", params={"pattern": r"[^@\s]+@[^@\s]+\.[^@\s]+"}), df) == [1, 2]


def test_allowed_values_and_foreign_key():
    df = pd.DataFrame({"s": ["a", "b", "z", None], "k": [1, 2, 99, None]})
    assert failed(RowRule("allowed_values", "s", params={"values": ["a", "b"]}), df) == [2]
    assert failed(RowRule("foreign_key", "k", params={"reference_values": {1, 2, 3}}), df) == [2]


def test_column_compare_ignores_nulls():
    df = pd.DataFrame({"o": ["2026-01-02", "2026-01-02", None], "s": ["2026-01-01", "2026-01-03", "2026-01-01"]})
    assert failed(RowRule("column_compare", "s", params={"op": ">=", "other": "o"}), df) == [0]


def test_missing_column_raises_clear_error():
    with pytest.raises(RuleConfigError, match="column 'nope' not found"):
        RowRule("not_null", "nope").failed(pd.DataFrame({"a": [1]}))


def test_unknown_rule_type_and_bad_config_rejected():
    with pytest.raises(RuleConfigError, match="unknown type"):
        rules_from_config({"rules": [{"type": "magic", "column": "a"}]})
    with pytest.raises(RuleConfigError, match="'column' is required"):
        rules_from_config({"rules": [{"type": "not_null"}]})
    with pytest.raises(RuleConfigError, match="'op' must be"):
        rules_from_config({"rules": [{"type": "column_compare", "column": "a", "other": "b", "op": "~"}]})


def test_warn_rows_stay_in_clean_error_rows_are_quarantined():
    df = pd.DataFrame({"a": [1, None, 500]})
    rules = [RowRule("not_null", "a"), RowRule("in_range", "a", "warn", "big", {"max": 100})]
    res = run_checks(df, rules, gate=Gate(1.0))
    assert list(res.clean.index) == [0, 2] and list(res.quarantine.index) == [1]
    assert res.report["rows_with_warnings"] == 1


def test_every_row_ends_up_in_exactly_one_place():
    orders, _ = g.make_orders(5_000)
    rules, ds = rules_from_config(json.loads(CONFIG.read_text()), _customers_dir())
    res = run_checks(orders, rules, ds, Gate(1.0), now=NOW)
    assert len(res.clean) + len(res.quarantine) == len(orders)
    assert set(res.clean.index).isdisjoint(res.quarantine.index)


def _customers_dir(tmp=[]):
    import tempfile
    if not tmp:
        d = Path(tempfile.mkdtemp())
        g.make_customers().to_csv(d / "customers.csv", index=False)
        tmp.append(d)
    return tmp[0]


def test_detection_matches_injected_defects_exactly():
    """The strongest check: each rule flags precisely the rows the generator corrupted, no more, no less."""
    orders, injected = g.make_orders(20_000)
    rules, ds = rules_from_config(json.loads(CONFIG.read_text()), _customers_dir())
    res = run_checks(orders, rules, ds, Gate(1.0), now=NOW)
    flagged = {r["rule"]: r for r in res.report["rules"]}
    expected = {
        "not_null:customer_id": "null_customer_id", "foreign_key:customer_id": "orphan_customer",
        "unique:order_id": "duplicate_order_id", "allowed_values:status": "invalid_status",
        "in_range:amount": "negative_amount", "regex:email": "bad_email",
        "column_compare:ship_date": "ship_before_order", "amount_suspiciously_high": "amount_outlier",
    }
    for rule, defect in expected.items():
        assert flagged[rule]["failed_rows"] == len(injected[defect]), (rule, defect)
    quarantined = set(res.quarantine.index)
    error_defects = {d for r, d in expected.items() if r not in ("regex:email", "amount_suspiciously_high")}
    assert quarantined == {i for d in error_defects for i in injected[d]}


def test_clean_data_has_no_findings():
    orders, _ = g.make_orders(5_000, defects=False)
    rules, ds = rules_from_config(json.loads(CONFIG.read_text()), _customers_dir())
    res = run_checks(orders, rules, ds, now=NOW)
    assert res.report["rows_quarantined"] == 0 and res.passed
    assert all(x["failed_rows"] == 0 for x in res.report["rules"])


def test_gate_trips_on_rate_and_on_dataset_checks():
    df = pd.DataFrame({"a": [1, None, None, 4]})
    res = run_checks(df, [RowRule("not_null", "a")], gate=Gate(0.10))
    assert not res.passed and "exceeds" in res.report["gate"]["reasons"][0]
    assert run_checks(df, [RowRule("not_null", "a")], gate=Gate(0.60)).passed
    small = run_checks(df, [], [DatasetRule("min_row_count", params={"min": 10})])
    assert not small.passed
    stale = pd.DataFrame({"d": ["2025-12-01"]})
    assert not run_checks(stale, [], [DatasetRule("freshness", params={"column": "d", "max_age_days": 3})], now=NOW).passed
    fresh = pd.DataFrame({"d": ["2026-01-30"]})
    assert run_checks(fresh, [], [DatasetRule("freshness", params={"column": "d", "max_age_days": 3})], now=NOW).passed


def test_cli_exit_codes_and_outputs(tmp_path, capsys):
    orders, _ = g.make_orders(3_000)
    orders.to_csv(tmp_path / "orders.csv", index=False)
    g.make_customers().to_csv(tmp_path / "customers.csv", index=False)
    rules = json.loads(CONFIG.read_text())
    rules["rules"] = [r for r in rules["rules"] if r["type"] != "freshness"]    # real clock would make it stale
    (tmp_path / "rules.json").write_text(json.dumps(rules))
    args = ["--input", str(tmp_path / "orders.csv"), "--rules", str(tmp_path / "rules.json"), "--outdir", str(tmp_path / "out")]
    assert cli_main(args + ["--max-quarantine-rate", "0.5"]) == 0
    assert {p.name for p in (tmp_path / "out").iterdir()} == {"clean.csv", "quarantine.csv", "report.json"}
    assert cli_main(args + ["--max-quarantine-rate", "0.0001"]) == 1
    assert cli_main(["--input", "missing.csv", "--rules", str(tmp_path / "rules.json"), "--outdir", str(tmp_path)]) == 2
