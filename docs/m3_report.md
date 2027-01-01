# M3 report: Spark features and early model check

**Decision: keep `publisher_key` and continue to the streaming work.** The features
pass the agreed rule, but most of their gain is publisher identity. Read the
model results before quoting a number.

## Parity with the Python reference

| Check | Dev slice | Full data |
|---|---|---|
| Rows in and out | 126,056 | 40,428,967 |
| Compared | every `id` | every publisher-hour (504,924) |
| Missing or extra IDs | 0 | 0 |
| Count mismatches | 0 | 0 |
| Largest CTR difference | 0.0 | 0.0 |
| Reference rejects, duplicates, late outcomes | 0 | 0 |

Raw output: [m3_parity_dev.json](m3_parity_dev.json),
[m3_parity_full.json](m3_parity_full.json). Duplicates, bad input, gap hours and
leakage are covered by the shared fixtures in `tests/fixtures/`.

## Model check

Logistic regression (`C=1.0`, not tuned) on a 1-in-10 sample by `md5(id)`:
2,298,910 training rows (days 22-27) and 527,868 validation rows (day 28).
Features were computed on the full data before sampling. Test days 29-30 were not
read.

| Variant | Inputs | Log loss | AUC |
|---|---|---|---|
| A | context | 0.413969 | 0.6332 |
| B | context + features | 0.374677 | 0.7472 |
| C | context + publisher ID | 0.376736 | 0.7449 |
| D | context + publisher ID + features | 0.374114 | 0.7493 |

| Comparison | Log-loss change | 95% interval | Hours improved |
|---|---|---|---|
| B - A (the gate) | -0.039291 | -0.042318 to -0.036091 | 24 of 24 |
| C - A | -0.037233 | -0.038707 to -0.035574 | 24 of 24 |
| B - C | -0.002058 | -0.004791 to 0.000254 | 16 of 24 |
| D - C | -0.002622 | -0.004796 to -0.000912 | 21 of 24 |

Negative is better. Intervals resample the 24 validation hours (5,000 draws).
Raw output: [m3_model_check.json](m3_model_check.json).

## What this means

- The features beat the context-only baseline clearly.
- A publisher ID alone gets almost the same result. B is not distinguishably
  better than C.
- On top of publisher ID, recent behavior still helps a little (D - C, about 0.7%
  of log loss). That is the more realistic estimate of what streaming adds,
  because a real model would already have the publisher ID.
- D was not in the original plan. It was added to answer that question.

## Limits

- One validation day. Hourly resampling does not capture day-to-day variation.
- One sample, one model type, no tuning of `C` or `alpha`.
- The baseline leaves out most Avazu fields, so gains may shrink with more of them.

## Recommendation for M7

Put publisher ID in the PyTorch baseline. Comparing against context alone would
credit the streaming feature with what an ID column already provides.

## Reproduce

Needs Java 17 or 21. On macOS, `brew install openjdk@21` is picked up
automatically when `JAVA_HOME` is unset.

```bash
uv pip install -e ".[dev,spark,model]"
python scripts/profile_and_prepare.py
python scripts/build_spark_features.py dev && python scripts/check_parity.py dev
python scripts/build_spark_features.py full && python scripts/check_parity.py full
python scripts/quick_model_check.py
```

On this Mac (10 cores, 16 GB) the full build took about 2 minutes, full parity
about 8.5 minutes and the model check under 1 minute.
