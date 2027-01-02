# Time policy and feature spec (v1)

The replay, the Flink job, the Spark job, and the tests all implement this page.
If code and this page disagree, one of them is a bug.

## The rule

An impression in hour `H` gets features built only from outcomes of impressions
in hours `H-24` through `H-1`, inclusive. Nothing from hour `H` is used.

## Time

- `hour` arrives as `YYMMDDHH` in UTC. Convert it to `hour_idx`, whole hours
  since the Unix epoch. All window arithmetic uses `hour_idx`.
- Windows are clock hours, not observed hours. An hour with no data counts as
  zero impressions; the window does not stretch back to compensate.
- No sub-hour time exists. Order within an hour carries no meaning.

## Messages

One Kafka topic, one partition, two message types. Separate topics would lose
the ordering between impressions and outcomes that this design relies on.

| Type | Fields |
|---|---|
| `IMPRESSION` | `id`, `hour_idx`, `publisher_key`, `banner_pos`, `site_category`, `app_category`, `device_type`, `device_conn_type` |
| `OUTCOME` | `id`, `hour_idx`, `publisher_key`, `click` |

- `id` is a string everywhere. Avazu IDs are too large to trust to a float or a
  signed 64-bit integer.
- `IMPRESSION` never contains `click`.

## Publisher key

```text
publisher_key = "app:" + app_id    if site_id == "85f751fd"   (in-app impression)
                "site:" + site_id  otherwise                  (web impression)
```

`85f751fd` is the filler `site_id` on in-app rows. Their site fields all match, so
a site-based key would put 36% of the data in one group.

## Replay order

```text
for H in ascending hours:
    1. publish every IMPRESSION of hour H
    2. publish every OUTCOME of hour H
```

Hours with no rows publish nothing. A replay always starts from the beginning
with empty Flink state and a new output topic or run ID.

Parquet rows are read in `hour, id` order. Within an hour, impressions are
published first (in that order), then outcomes.

## State and transitions

State is kept per `publisher_key`: a map of `hour_idx -> (impressions, clicks)`.

| On | Do |
|---|---|
| `IMPRESSION` at `H` | Sum buckets `H-24..H-1`, emit one feature record. Do not change state. |
| `OUTCOME` at `H` | Add 1 to impressions and `click` to clicks in bucket `H`. |
| Cleanup | Drop buckets older than `H-24`, where `H` is the latest hour seen for the key. |

Impressions are counted when their outcome arrives, so counts and clicks always
describe the same set of rows.

Two independent things prevent leakage: the replay sends hour `H` outcomes after
hour `H` impressions, and the window excludes bucket `H` even if they arrive early.

The job needs the Kafka source to run at parallelism 1. With one partition and
one source task, records for a key arrive in publish order, so no end-of-hour
marker is needed. More partitions would need watermarks or markers.

## Features

Entity: `publisher_key`. `n` and `c` are the impressions and clicks in the window.

| Feature | Definition | Empty window |
|---|---|---|
| `pub_imps_24h_v1` | `n` | `0` |
| `pub_ctr_24h_v1` | `(c + alpha * p0) / (n + alpha)` | `p0` |

- `alpha = 100` to start. Tune on validation only, if at all.
- `p0` is the overall click rate of day 1 (2014-10-21), then frozen. It is
  computed once and passed to both Spark and Flink as config.
- Each output record carries `id`, `hour_idx`, both features, and `feature_version`.

## Data split

Only the 10 days in Kaggle's `train` file have labels. The 11th day is the
competition's unlabeled `test` file and cannot be used for evaluation.

| Days (Oct 2014) | Use |
|---|---|
| 21 | Warm-up: fills windows and sets `p0`. Not used to train or score. |
| 22-27 | Train |
| 28 | Validation |
| 29-30 | Test |

Warm-up means every scored row has a full 24-hour window, and `p0` never contains
a training row's own label.

Validation and test outcomes do update feature state, one hour behind, as they
would in serving. They are never used to fit model weights or choose `p0`.

## Bad input

| Case | Policy |
|---|---|
| Missing or empty `site_id`, or `app_id` on an in-app row | Use the literal key `__missing__` |
| Unparseable `hour`, missing `id`, or `click` not 0/1 | Reject and count |
| Duplicate `id` with the same type | Keep the first, drop and count the rest |
| `OUTCOME` for hour `H` after the key has seen an impression later than `H` | Reject and count as late |

- A row with a bad `click` still counts as an impression and gets features. It
  sends no outcome, so it does not count toward later windows.
- "First" means the earliest hour, then input order. Impressions and outcomes are
  deduplicated separately, across all publishers.
- Flink only needs to remember IDs for the current and previous hour, because the
  replay is hour-ordered. Spark deduplicates on `id`. The Avazu profile must
  confirm that `id` is unique, so this matters only for fixtures.
- Lateness exists only in the stream. Late fixtures are Flink-only tests, and an
  Avazu replay must report zero late outcomes for the parity check to be valid.

## Worked example

Use this as the first golden test. It sets `alpha = 10`, `p0 = 0.2`, and one key.
Hours are relative.

Outcomes: hour 0 has 4 impressions and 1 click; hour 1 has 6 and 3; hour 24 has
1 and 0; hour 25 has 1 and 0.

| Impression hour | Window | `n` | `c` | CTR feature | What it checks |
|---|---|---|---|---|---|
| 0 | -24..-1 | 0 | 0 | 0.200000 | Empty window returns `p0` |
| 1 | -23..0 | 4 | 1 | 0.214286 | Current hour excluded |
| 24 | 0..23 | 10 | 4 | 0.300000 | Hour `H-24` is included |
| 25 | 1..24 | 7 | 3 | 0.294118 | Hour 0 has dropped out |
| 26 | 2..25 | 2 | 0 | 0.166667 | Hours 0 and 1 have dropped out |
