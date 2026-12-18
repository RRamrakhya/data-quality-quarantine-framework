"""Synthetic orders with a KNOWN set of injected defects, so detection can be verified exactly."""
from __future__ import annotations

import datetime as dt

import numpy as np
import pandas as pd

STATUSES = ["created", "paid", "shipped", "delivered", "cancelled"]
DEFECT_COUNTS = {
    "null_customer_id": 60, "duplicate_order_id": 40, "negative_amount": 50, "invalid_status": 45,
    "bad_email": 35, "ship_before_order": 30, "orphan_customer": 25, "amount_outlier": 15,
}


def make_customers(n: int = 2_000) -> pd.DataFrame:
    return pd.DataFrame({"customer_id": np.arange(1, n + 1)})


def make_orders(n: int = 20_000, seed: int = 3, defects: bool = True, n_customers: int = 2_000):
    """Return (orders_df, injected) where injected maps defect name -> list of DataFrame index labels."""
    rng = np.random.default_rng(seed)
    order_date = pd.Timestamp("2026-01-01") + pd.to_timedelta(rng.integers(0, 30, n), unit="D")
    df = pd.DataFrame({
        "order_id": np.arange(1, n + 1),
        "customer_id": rng.integers(1, n_customers + 1, n),
        "email": [f"user{c}@example.com" for c in rng.integers(1, 99_999, n)],
        "status": rng.choice(STATUSES, n),
        "amount": np.round(rng.gamma(2.0, 45.0, n), 2).clip(1, 4_000),
        "order_date": order_date,
        "ship_date": order_date + pd.to_timedelta(rng.integers(0, 6, n), unit="D"),
    })
    injected: dict[str, list[int]] = {}
    if not defects:
        return _finalise(df), injected
    pool = iter(rng.permutation(n))
    take = lambda k: [int(next(pool)) for _ in range(k)]  # noqa: E731  disjoint rows -> unambiguous ground truth
    counts = DEFECT_COUNTS
    idx = take(counts["null_customer_id"]); df["customer_id"] = df["customer_id"].astype("Int64"); df.loc[idx, "customer_id"] = pd.NA; injected["null_customer_id"] = idx
    idx = take(counts["negative_amount"]); df.loc[idx, "amount"] = -df.loc[idx, "amount"]; injected["negative_amount"] = idx
    idx = take(counts["invalid_status"]); df.loc[idx, "status"] = rng.choice(["PAID ", "shiped", "unknown", "N/A"], len(idx)); injected["invalid_status"] = idx
    idx = take(counts["bad_email"]); df.loc[idx, "email"] = rng.choice(["not-an-email", "user@", "@example.com", "a b@x.com"], len(idx)); injected["bad_email"] = idx
    idx = take(counts["ship_before_order"]); df.loc[idx, "ship_date"] = df.loc[idx, "order_date"] - pd.to_timedelta(rng.integers(1, 5, len(idx)), unit="D"); injected["ship_before_order"] = idx
    idx = take(counts["orphan_customer"]); df.loc[idx, "customer_id"] = 900_000 + np.arange(len(idx)); injected["orphan_customer"] = idx
    idx = take(counts["amount_outlier"]); df.loc[idx, "amount"] = 25_000.0; injected["amount_outlier"] = idx
    # duplicates are exact copies of untouched rows, appended at the end; the COPY is the row that must be flagged
    untouched = [i for i in range(n) if i not in {j for v in injected.values() for j in v}]
    src = rng.choice(untouched, counts["duplicate_order_id"], replace=False)
    dups = df.loc[src].copy()
    df = pd.concat([df, dups], ignore_index=True)
    injected["duplicate_order_id"] = list(range(n, n + len(dups)))
    return _finalise(df), injected


def _finalise(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df["order_date"] = df["order_date"].dt.strftime("%Y-%m-%d")
    df["ship_date"] = df["ship_date"].dt.strftime("%Y-%m-%d")
    return df
