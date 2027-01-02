# Avazu CTR feature pipeline

Offline replay of a streaming-style workflow on the [Kaggle Avazu CTR](https://www.kaggle.com/competitions/avazu-ctr-prediction) training data (10 labeled days, ~40.4M rows). The goal is to engineer time-aware features with a strict point-in-time policy, keep batch and stream definitions aligned, and measure whether they help a modest click model on a chronological holdout.

This is a ML project that used the Kaggle Avazu CTR dataset.

## What exists today

- Data profile, day-partitioned Parquet, and a small dev slice ([`docs/data_profile.md`](docs/data_profile.md))
- Feature and replay spec: completed-hour windows, Kafka message shapes, `publisher_key` ([`docs/time_policy.md`](docs/time_policy.md))
- Preparation script: [`scripts/profile_and_prepare.py`](scripts/profile_and_prepare.py)
- Reference streaming feature engine and tests: [`ctr_pipeline/`](ctr_pipeline/) (`pytest -q`)
- Spark feature job matching the reference on all 40.4M rows, and an early model check ([`docs/m3_report.md`](docs/m3_report.md))

- Kafka replay to a single-partition topic ([`scripts/replay_to_kafka.py`](scripts/replay_to_kafka.py), [`docker-compose.yml`](docker-compose.yml))

Planned next: Flink and the PyTorch comparison.

## Architecture (target)

```text
Avazu train  →  Python replay  →  Kafka (impressions, then outcomes per hour)
                                      ↓
                                 Flink features  ──┐
                                      ↓           │ parity
Avazu train  →  Spark features  ─────────────────┘
                      ↓
              PyTorch train / chronological eval
```

Avazu `hour` is **hour-level only**; features for hour `H` use outcomes from hours `H-24` … `H-1`. Within-hour order is undefined.

## Setup

**Requirements:** Python 3.11, Java 17 or 21 for Spark (`brew install openjdk@21` on macOS), Docker for Kafka, [uv](https://github.com/astral-sh/uv), ~2 GB disk for `train.gz` plus space for processed Parquet locally.

1. Clone the repo and create the environment:

   ```bash
   uv venv --python 3.11 .venv
   source .venv/bin/activate
   uv pip install -e ".[dev,spark,model,kafka]"
   ```

2. **Kaggle credentials** (not in the repo): put an API token in `~/.kaggle/access_token` or legacy `~/.kaggle/kaggle.json`. Accept the competition rules on Kaggle.

3. Download labeled training data:

   ```bash
   python -m kaggle competitions download -c avazu-ctr-prediction -f train.gz -p data/raw
   ```

4. Profile, convert to Parquet, and build the dev slice:

   ```bash
   python scripts/profile_and_prepare.py
   ```

   Outputs (gitignored): `data/processed/parquet/`, `data/processed/dev_slice.parquet`.

5. Run tests from the **project venv** (not Conda base or system Python):

   ```bash
   source .venv/bin/activate
   docker compose up -d --wait   # Kafka tests need a broker, or set REQUIRE_KAFKA=1 in CI
   export REQUIRE_KAFKA=1          # optional locally; required in GitHub Actions
   pytest -q
   ```

   **CI vs local:** GitHub Actions runs Kafka integration tests on the small JSON fixtures only. `test_dev_replay_is_repeatable` is skipped when the dev slice is absent. The M4 **dev replay gate** (252k messages, two identical SHA-256 digests) needs `data/processed/dev_slice.parquet`, which is not in the repo because processed data is gitignored. That gate passed locally; see [`docs/m4_replay.json`](docs/m4_replay.json). Run the same check after step 4:

   ```bash
   python scripts/replay_to_kafka.py dev --run-id m4-gate-a
   python scripts/replay_to_kafka.py dev --run-id m4-gate-b
   python scripts/verify_replay.py m4-gate-a m4-gate-b
   ```

6. Start Kafka and replay the dev slice:

   ```bash
   docker compose up -d --wait
   export REQUIRE_KAFKA=1
   python scripts/replay_to_kafka.py dev --run-id dev-1
   python scripts/verify_replay.py dev-1
   ```

7. Build Spark features, check parity, and run the model check:

   ```bash
   python scripts/build_spark_features.py full
   python scripts/check_parity.py full
   python scripts/quick_model_check.py
   ```

## Key design choices

| Topic | Choice |
|-------|--------|
| Split | Warmup day 10/21; train 10/22–27; val 10/28; test 10/29–30 (see time policy) |
| Feature entity | `publisher_key`: `app:{app_id}` if `site_id` is in-app placeholder `85f751fd`, else `site:{site_id}` |
| Engineered features | `pub_imps_24h_v1`, `pub_ctr_24h_v1` (smoothed CTR, `α=100`, global `p0` from warmup day) |

## Limitations

- Subsampled CTR in Avazu; reported rates are not real-world ad CTR.
- Simulated outcome release (all impressions for an hour, then outcomes).
- Metric lifts on this split are evidence for the experiment only, not business proof.
- Raw and processed data (`data/`) are not committed; full-dataset parity, Spark jobs, and the Kafka dev replay gate are validated locally, not on every CI run.

## License / data

Competition data is subject to [Kaggle Avazu rules](https://www.kaggle.com/competitions/avazu-ctr-prediction/rules). Do not commit raw or processed data to git.