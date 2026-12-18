# Data Quality Gates with Row Quarantine

Declare data-quality rules in a config file, split every batch into **clean** and **quarantined** rows with a reason on each rejected row, and **stop the pipeline** when the data is bad enough that loading it would be worse than not loading it.

[![CI](https://github.com/RRamrakhya/data-quality-quarantine-framework/actions/workflows/ci.yml/badge.svg)](https://github.com/RRamrakhya/data-quality-quarantine-framework/actions/workflows/ci.yml)

**Author:** Kareena Ramrakhya · [github.com/RRamrakhya](https://github.com/RRamrakhya)

## The production problem

Bad data enters pipelines every day: nulls where a key must exist, duplicate IDs, negative amounts, typos in categories, a new upstream deploy that breaks a column. Teams typically choose between two bad options:

* **Fail the whole job** on the first bad row. One typo blocks everyone's dashboard.
* **Load everything**. Garbage reaches reports and nobody knows.

The production pattern is a third option with two layers:

1. **Row level: quarantine.** Rows that violate a rule are set aside in a separate file *with the names of the rules they broke*, so someone can fix and replay them. Good rows continue.
2. **Batch level: gate.** If too many rows are quarantined (or the batch is too small, or too old), something systemic is wrong. The run **fails loudly** instead of publishing a partial or stale table.

## How it works

```
 raw batch ──▶ run_checks(rules, gate) ──┬──▶ clean.csv        (continues downstream)
                                         ├──▶ quarantine.csv   (+ _dq_failed_rules column)
                                         ├──▶ report.json      (counts per rule, gate verdict)
                                         └──▶ exit code 0 pass / 1 gate failed / 2 bad config
```

Rules are plain JSON (`config/orders_rules.json`):

| Rule | Meaning |
|---|---|
| `not_null`, `unique` | key integrity (`unique` keeps the first occurrence and flags every later duplicate) |
| `allowed_values` | categorical domain, e.g. order status |
| `regex` | format, e.g. e-mail |
| `in_range` | numeric bounds, with optional `min`/`max` |
| `foreign_key` | value must exist in a reference file (e.g. customers) |
| `column_compare` | cross-column rule, e.g. `ship_date >= order_date` |
| `min_row_count`, `freshness` | dataset-level checks on volume and recency |

Every row rule has a **severity**: `error` rows are quarantined, `warn` rows stay in the clean output but are counted in the report. Rules follow SQL NULL semantics (a missing value fails `not_null` but is *not* reported again by `in_range`, `regex` or `allowed_values`, so one defect is reported once; a non-numeric value in a numeric range rule *is* a failure). Bad config fails fast with a clear message (exit code 2) instead of silently skipping a rule.

Use it from the command line:

```bash
python -m dq --input orders.csv --rules config/orders_rules.json --outdir out --max-quarantine-rate 0.05
```

or from Python (`dq.engine.run_checks`). Because it returns a non-zero exit code on gate failure, it drops straight into Airflow, cron, Make or CI as a "stop here" step.

## Architecture

```mermaid
flowchart LR
  RAW["Incoming batch<br/>(DataFrame)"] --> RULES["Rules from JSON config<br/>not_null, unique, in_range, allowed_values,<br/>regex, foreign_key, column_compare,<br/>min_row_count, freshness"]
  CFG["config/orders_rules.json"] --> RULES
  RULES --> ENG{"run_checks()<br/>every rule, every row"}
  ENG -->|"passes all rules"| CLEAN["Clean rows"]
  ENG -->|"fails 1+ rules"| Q["Quarantine<br/>row + failed rule names"]
  ENG --> GATE{"Gate<br/>max quarantine rate"}
  GATE -->|"within threshold"| LOAD["Load clean rows"]
  GATE -->|"breach"| STOP["Stop the pipeline"]
```

The diagram above is Mermaid, which GitHub renders directly. The same diagram is exported as an image at `docs/architecture.png` (source: `docs/architecture.mmd`).

![Architecture diagram](docs/architecture.png)

### How this maps to Azure, Snowflake, Databricks and SQL Server

| Piece in this repo | Where it lives in your stack |
|---|---|
| JSON rule file | Config in the repo or in ADLS Gen2, read by a Databricks notebook or an ADF Data Flow parameter |
| `run_checks()` split into clean and quarantine | The validate step of a Databricks bronze-to-silver notebook (the sibling repo `databricks-medallion-delta-lakehouse` writes its rejects to a Delta table the same way) |
| Quarantine table | A Delta table, or a table in Azure SQL / Snowflake that analysts query from SSMS or Snowsight |
| `Gate` thresholds | An ADF **If Condition** or a Databricks Workflows task that fails the run when the rejected share is too high |
| Quarantine volume over time | A Power BI tile on the reject counts per rule |

Reference mapping only; nothing here connects to those services.

## Data

Fully **synthetic**: `dq/generate.py` creates 20,000 orders and a customers table, then injects a **known number of each defect type** (60 null customer ids, 40 duplicate order ids, 50 negative amounts, and so on). Knowing the exact injected counts lets the tests verify the framework finds every defect, not merely "some".

## Real output

Unedited output of `python -m dq.demo` (also in `docs/demo_output.txt`):

```text
== Scenario A: a normal day (20,000 orders with a known number of injected defects)
  injected: null_customer_id=60, negative_amount=50, invalid_status=45, bad_email=35, ship_before_order=30, orphan_customer=25, amount_outlier=15, duplicate_order_id=40
  rows in=20,040  clean=19,790  quarantined=250 (1.25%)  rows with warnings=50
  rule                              severity   failed rows
  not_null:order_id                 error                0
  unique:order_id                   error               40
  not_null:customer_id              error               60
  foreign_key:customer_id           error               25
  allowed_values:status             error               45
  in_range:amount                   error               50
  amount_suspiciously_high          warn                15
  regex:email                       warn                35
  column_compare:ship_date          error               30
  dataset check min_row_count       PASS  20040 rows (minimum 1000)
  dataset check freshness           PASS  newest order_date is 2026-01-30 (1 days old, limit 3)
  GATE: PASSED

  first quarantined rows:
 order_id  customer_id    status  amount         _dq_failed_rules
        6       900015   created   19.78  foreign_key:customer_id
      138         1366   created   25.45 column_compare:ship_date
      334          897 delivered  -41.09          in_range:amount
      419         <NA>   created   94.46     not_null:customer_id

  files written: clean.csv, quarantine.csv, report.json
  conservation check: clean + quarantine = 20,040 = rows in (20,040) -> True

== Scenario B: a bad upstream deploy nulls out customer_id on 30% of rows
  quarantined=6,190 (30.89%)
  GATE: FAILED - quarantine rate 30.89% exceeds limit 5.00%
  -> the pipeline stops instead of silently loading a table that is 30% smaller than yesterday's

== Scenario C: the extract is stale and too small (only 400 rows, all from 12 days ago)
  dataset check min_row_count       FAIL  400 rows (minimum 1000)
  dataset check freshness           FAIL  newest order_date is 2026-01-19 (12 days old, limit 3)
  GATE: FAILED - 2 dataset-level check(s) failed
```

### Reading the output

* **Scenario A, a normal day**: the framework reports exactly the injected counts per rule (compare the `injected:` line with the table) and quarantines 250 rows (1.25%). The gate passes. Warn-level rows (50) stay in the clean output but are visible in the report.
* **The conservation check**: `clean + quarantine = rows in`. No row is ever lost or duplicated by the split.
* **Scenario B, a bad upstream deploy** nulls out `customer_id` for 30% of rows: the row-level logic would happily quarantine 6,190 rows and continue, but the **gate** stops the run (30.89% > 5%).
* **Scenario C, a stale and truncated extract**: nothing is wrong with the individual rows; the dataset-level checks catch that there are too few rows and that the newest data is 12 days old.

## Design decisions and trade-offs

* **Quarantine is a file/table, not a log line.** A reason string per row (`_dq_failed_rules`) makes fix-and-replay possible.
* **Thresholds are configuration.** 5% is a default; the right number depends on the table and the business.
* **One defect, one report.** Cascading failures (a NULL also failing a range rule) would inflate counts and hide root causes.
* **Pandas, not a heavy framework.** For teams already on a rules framework such as Great Expectations or Soda, this repo shows the mechanics underneath; the quarantine-and-gate pattern is the part worth copying.

## Tests

`python -m pytest -q` runs 14 tests, including **exact detection** of every injected defect, severity handling, NULL semantics, foreign-key lookups, the `freshness` and `min_row_count` dataset checks, gate behaviour at the threshold, the clean + quarantine conservation property and the CLI exit codes.

## Limitations

* Rules are evaluated in memory with pandas; for tables that do not fit in RAM translate the same rule set to SQL.
* No statistical rules (distribution drift); see the sibling repo `model-drift-monitoring-psi` for that idea.

## Run it yourself

Requires Python 3.12 or newer (CI uses 3.12). Everything runs locally and offline; no accounts, keys or downloads are needed.

```bash
git clone https://github.com/RRamrakhya/data-quality-quarantine-framework.git
cd data-quality-quarantine-framework
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt
python -m pytest -q                # 14 tests
python -m dq.demo
```

## Project layout

```text
data-quality-quarantine-framework/
├── .github/
│   └── workflows/
│       └── ci.yml
├── config/
│   └── orders_rules.json
├── docs/
│   ├── architecture.mmd
│   ├── architecture.png
│   └── demo_output.txt
├── dq/
│   ├── __init__.py
│   ├── __main__.py
│   ├── demo.py
│   ├── engine.py
│   ├── generate.py
│   └── rules.py
├── tests/
│   └── test_dq.py
├── .gitignore
├── README.md
└── requirements.txt
```

A GitHub Actions workflow (`.github/workflows/ci.yml`) installs the pinned requirements, runs the tests and the demo on every push.

