"""Logistic regression with and without the publisher features, on validation only.

A: context. B: context + features (the gate is B against A).
C: context + publisher ID. D: context + publisher ID + features.
C and D show whether a gain is recent click behavior or only publisher identity.
"""

from __future__ import annotations

import json
import time
from pathlib import Path

import duckdb
import numpy as np
from scipy import sparse
from sklearn.feature_extraction import FeatureHasher
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import log_loss, roc_auc_score
from sklearn.preprocessing import OneHotEncoder

ROOT = Path(__file__).resolve().parents[1]
TRAIN_DAYS = ("141022", "141023", "141024", "141025", "141026", "141027")
VALIDATION_DAYS = ("141028",)  # Test days 141029 and 141030 are never read.
SAMPLE_MOD = 10
CONTEXT = [
    "hour_of_day",
    "banner_pos",
    "site_category",
    "app_category",
    "device_type",
    "device_conn_type",
]
RESAMPLES = 5000
SEED = 0


def load(days: tuple[str, ...]) -> dict[str, np.ndarray]:
    context = [str(ROOT / f"data/processed/parquet/day={d}/*.parquet") for d in days]
    features = [str(ROOT / f"data/features/full/day={d}/*.parquet") for d in days]
    keep = f"CAST('0x' || substr(md5(id), 1, 8) AS BIGINT) % {SAMPLE_MOD} = 0"
    columns = ", ".join(f"c.{name}" for name in CONTEXT[1:])
    return duckdb.sql(
        f"""
        SELECT c.click, c.hour, substr(c.hour, 7, 2) AS hour_of_day, {columns},
               f.publisher_key, f.pub_imps_24h_v1 AS imps, f.pub_ctr_24h_v1 AS ctr
        FROM (SELECT * FROM read_parquet({context}) WHERE {keep}) c
        JOIN (SELECT * FROM read_parquet({features}) WHERE {keep}) f USING (id)
        ORDER BY c.id
        """
    ).fetchnumpy()


def numeric(data: dict[str, np.ndarray]) -> np.ndarray:
    ctr = data["ctr"].astype(float)
    return np.column_stack([np.log1p(data["imps"]), np.log(ctr / (1 - ctr))])


def main() -> None:
    started = time.time()
    train, valid = load(TRAIN_DAYS), load(VALIDATION_DAYS)
    y_train = train["click"].astype(int)
    y_valid = valid["click"].astype(int)

    encoder = OneHotEncoder(handle_unknown="ignore")
    context = [
        encoder.fit_transform(np.column_stack([train[c] for c in CONTEXT])),
        encoder.transform(np.column_stack([valid[c] for c in CONTEXT])),
    ]
    mean, std = numeric(train).mean(axis=0), numeric(train).std(axis=0)
    engineered = [sparse.csr_matrix((numeric(d) - mean) / std) for d in (train, valid)]
    hasher = FeatureHasher(n_features=2**18, input_type="string", alternate_sign=False)
    identity = [
        hasher.transform([[k] for k in d["publisher_key"]]) for d in (train, valid)
    ]

    blocks = {
        "A_context": [context],
        "B_context_features": [context, engineered],
        "C_context_publisher_id": [context, identity],
        "D_context_publisher_id_features": [context, identity, engineered],
    }
    results, losses = {}, {}
    for name, parts in blocks.items():
        x_train = sparse.hstack([p[0] for p in parts], format="csr")
        x_valid = sparse.hstack([p[1] for p in parts], format="csr")
        model = LogisticRegression(C=1.0, max_iter=2000).fit(x_train, y_train)
        p = model.predict_proba(x_valid)[:, 1]
        losses[name] = -(y_valid * np.log(p) + (1 - y_valid) * np.log1p(-p))
        results[name] = {
            "validation_log_loss": round(float(log_loss(y_valid, p)), 6),
            "validation_auc": round(float(roc_auc_score(y_valid, p)), 6),
            "iterations": int(model.n_iter_[0]),
            "converged": bool(model.n_iter_[0] < model.max_iter),
        }
        print(name, results[name], flush=True)

    # Rows within an hour are not independent, so resample whole hours.
    hours, index = np.unique(valid["hour"].astype(str), return_inverse=True)
    rows = np.bincount(index)
    draws = np.random.default_rng(SEED).integers(0, len(hours), (RESAMPLES, len(hours)))
    comparisons = {}
    for new, base in (
        ("B_context_features", "A_context"),
        ("C_context_publisher_id", "A_context"),
        ("B_context_features", "C_context_publisher_id"),
        ("D_context_publisher_id_features", "C_context_publisher_id"),
    ):
        delta = np.bincount(index, weights=losses[new] - losses[base])
        samples = delta[draws].sum(axis=1) / rows[draws].sum(axis=1)
        low, high = np.percentile(samples, [2.5, 97.5])
        comparisons[f"{new[0]}_minus_{base[0]}"] = {
            "log_loss_change": round(float(delta.sum() / rows.sum()), 6),
            "interval_95": [round(float(low), 6), round(float(high), 6)],
            "hours_improved": int((delta < 0).sum()),
        }

    report = {
        "sample": f"1/{SAMPLE_MOD} of rows by md5(id)",
        "train_days": TRAIN_DAYS,
        "validation_days": VALIDATION_DAYS,
        "train_rows": len(y_train),
        "validation_rows": len(y_valid),
        "validation_hours": len(hours),
        "variants": results,
        "comparisons": comparisons,
        "seconds": round(time.time() - started),
    }
    path = ROOT / "docs/m3_model_check.json"
    path.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report["comparisons"], indent=2))
    print("train", len(y_train), "valid", len(y_valid), "s", report["seconds"])


if __name__ == "__main__":
    main()
