# Milestones

Work in order. Each milestone ends in a gate; do not start the next one until it
passes. Feature behavior is defined in [time_policy.md](time_policy.md).

## M0. Environment

- [x] `git init`; ignore `data/`, virtual environments, and run outputs
- [x] Python 3.11 virtual environment with `uv` (the system default is 3.14, which
      PyFlink does not list as supported)
- [ ] Start Docker Desktop; run Spark and Flink in containers, since there is no
      local Java
- [ ] Spike: run a trivial PyFlink job in a container on this Mac

**Go:** the PyFlink job prints output from the container.
**Stop:** if the native arm64 image fails, try `--platform linux/amd64`. If that
also fails or is too slow, write the Flink job in Java or Flink SQL.

## M1. Get and profile the data

- [x] Accept the competition rules on Kaggle, create an API token, download `train.gz`
- [x] Convert to Parquet partitioned by day, with `id` as a string
- [x] Profile rows and click rate by hour, missing values, cardinality, `id` uniqueness
- [x] Check how much traffic falls in each `site_category`, including any
      placeholder value used for in-app impressions
- [x] Cut a small development slice: 3 consecutive days, sampled by hash of `id`

**Go:** about 40.4M rows, 240 hours, unique IDs, and the split in the spec holds up.
**Status (2026-12-30):** data checks passed, see [data_profile.md](data_profile.md).
In-app rows all carry the placeholder `site_category` `50e219e0` (36% of all rows),
so the feature key is now `publisher_key`, defined in [time_policy.md](time_policy.md).
**Stop:** if one placeholder category dominates, change the feature key now
(for example, `site_category` plus `app_category`) and update the spec.

## M2. Reference implementation and tests

- [x] Write the feature logic in plain Python, straight from the spec
- [x] Turn the worked example into a golden test
- [x] Add fixtures: duplicate, missing key, late outcome, gap hour, bad row
- [x] Leakage test: flip every click in hour `H`; hour `H` features must not change
- [x] Run these tests in CI

**Go:** all tests pass with no Kafka, Flink, or Spark involved.
**Status:** passed (`ctr_pipeline/`, `pytest`, `.github/workflows/ci.yml`).

## M3. Spark features and an early model check

- [ ] Build both features in Spark; pass the shared golden fixtures
- [ ] Match the Python reference on the development slice
- [ ] Train a quick logistic regression with and without the features

Spark comes before Flink here, unlike the original plan. It is easier to debug,
and it shows whether the feature is useful before the streaming work starts.

**Go:** Spark matches the reference: counts exactly, CTR within 1e-9.
**Decide:** if `publisher_key` gives no lift, report a null result or change the
key. Decide before building Flink.

## M4. Kafka replay

- [ ] Docker Compose with one Kafka broker and a single-partition topic
- [ ] Producer that follows the replay order in the spec, with a run ID
- [ ] Integration test that reads the topic back and checks the order

**Go:** two replays of the same slice produce identical message sequences.

## M5. Flink job

- [ ] Source, parse, key by `publisher_key`, compute, write to an output topic
- [ ] Counters: read, emitted, rejected, duplicate, late, missing key
- [ ] Pass the golden fixtures, including the late-outcome case

**Go:** the golden fixtures pass through real Kafka and Flink.

## M6. Parity report

- [ ] Join Flink and Spark output on `id` for the development slice
- [ ] Report row counts, unmatched IDs, and mismatches per feature
- [ ] Try the full dataset once the slice is clean

**Go:** no unmatched IDs, counts equal, CTR within 1e-9, zero late outcomes.
**Stop:** explain any mismatch before moving on. Do not widen the tolerance.

## M7. Model comparison

- [ ] One PyTorch model, one training script; the feature set is a config flag
- [ ] Several seeds per variant; choose settings on validation only
- [ ] Score the test days once, at the end
- [ ] Report log loss, AUC, and an interval from resampling whole hours, since
      rows within an hour are not independent

**Go:** one command reproduces the results table from saved config.

## M8. Review polish

- [ ] README: scope, architecture, setup, results, limitations
- [ ] State that validation and test outcomes update feature state but never
      train the model
- [ ] State that Avazu subsampled clicks and non-clicks, so click rates are not
      real-world rates
- [ ] Follow the README from a clean clone

**Go:** a clean clone runs the tests and a small end-to-end demo.

## Not in v1

Multiple partitions, a second feature group, Kubernetes, AWS, dashboards.
