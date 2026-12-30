# Citi Bike Operations Intelligence

An end-to-end local data engineering portfolio project: ingest NYC Citi Bike GBFS station snapshots, stream individual events through Kafka, process micro-batches with Spark Structured Streaming, model reliable Delta Lake tables, and monitor bike and dock availability.

## Architecture

```mermaid
flowchart LR
  API[Citi Bike GBFS] --> P[Python producer]
  P --> B[Bronze JSON archive]
  P --> K[Kafka: station-status]
  K --> S[Spark Structured Streaming]
  S --> Q[Delta quarantine]
  S --> F[Silver fact_station_status]
  S -. checkpoint .-> CP[Streaming progress]
  API --> I[Station information]
  I --> D[Silver dim_station]
  F --> G[Gold network metrics and alerts]
  D --> G
  G --> UI[Streamlit operations dashboard]
```

## Quick start (macOS / Linux)

Prerequisites: Python 3.10–3.13 (the original local environment uses 3.13), Java 17 or 21, Docker with Compose. The original Kafka container and topic are reused. Spark dependencies are downloaded through Maven on first launch. Stop any lesson-era streaming or producer scripts before starting the consolidated pipeline.

```bash
# From the repository root, activate your existing virtualenv.
# For a new environment: python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
java -version
docker compose up -d
python -m bikeshare.pipeline
```

If your Mac terminal still chooses Java 25, select the Java 17 Homebrew installation first (assuming you installed it):

```bash
export JAVA_HOME="$(brew --prefix openjdk@17)/libexec/openjdk.jdk/Contents/Home"
export PATH="$JAVA_HOME/bin:$PATH"
```

The last command completes one cycle: fetch and archive station snapshots, publish to Kafka, process all available offsets, refresh metadata, compute Gold tables and write an atomic dashboard snapshot. It exits after completion; it does not start Docker itself.

Open a second terminal from the same directory, activate the environment, and run:

```bash
streamlit run dashboard.py
```

To keep collecting and refreshing, run:

```bash
python -m bikeshare.pipeline --continuous
```

The orchestrator processes available Kafka data with an AvailableNow trigger and refreshes Gold after each cycle; it spaces polls according to the feed TTL or processing duration, whichever is longer. Streamlit refreshes the snapshot every 15 seconds. This is near-real-time micro-batch analytics, not a hard real-time service.

## Data model and guarantees

| Layer | Location / grain |
|---|---|
| Bronze | `data/raw/station_status`, `data/raw/station_information`: immutable API snapshots |
| Kafka | `station-status`, 3 partitions in a fresh broker; key = station ID |
| Silver fact | `data/silver/v2/fact_station_status`: one row per station and feed update timestamp |
| Silver dimension | `data/silver/v2/dim_station`: current station name, coordinates, capacity; type-1 snapshot replacement |
| Silver quarantine | `data/silver/v2/quarantine`: rejected JSON, explanation and Kafka topic/partition/offset |
| Gold | `data/gold/v2`: latest station view, latest network KPIs, 15-minute network metrics and shortage alerts |

- **Event identity:** canonical `source_updated:station_id`. This also works with legacy messages that lack event IDs.
- **Recovery:** Spark checkpoint tracks Kafka source progress; producer marker advances only after deliveries are acknowledged. A retried Spark micro-batch uses insert-only Delta MERGEs, making fact and quarantine writes individually idempotent.
- **Duplicates and late data:** earlier lesson scripts demonstrate bounded watermark-based deduplication. The consolidated pipeline uses durable Delta MERGE by event ID (first write wins) instead of dropping old observations using a watermark. Older retained events can be replayed safely. No global atomic transaction spans fact, quarantine and Gold tables; a failed batch is retried.
- **Data quality:** reject malformed JSON, missing station IDs, invalid counts/flags and missing or invalid event/collection timestamps. Preserve raw messages and rejection reasons. Missing optional e-bike/disabled counts remain null. A five-minute clock-skew allowance rejects implausibly future event or collection timestamps without discarding historical replay. Metadata refresh retains the latest valid snapshot if the feed is unchanged or regresses.
- **Time:** source update time = event time; station last report = station-reported time; collection time = ingestion time; Spark processing time retained for lineage. Ingestion latency is recorded in seconds.
- **Gold:** latest snapshot uses the maximum feed event time and left-joins station metadata. The 15-minute metrics select the last observation per station per bucket to avoid double-counting repeated polls.
- **Alerts:** bike shortages apply only to installed, renting stations with zero bikes; dock shortages only to installed, returning stations with zero docks. Availability percentages use eligible station counts as denominators and are snapshot-based SLA proxies, not contractual guarantees.
- **Monitoring:** structured console logs, quarantine count, metadata coverage, ingestion latency, snapshot freshness; dashboard explicitly warns when source data is stale.

The `v2` paths intentionally protect any existing lesson-era Delta tables and checkpoints.

## Individual stages and replay

```bash
python -m bikeshare.ingest --once
python -m bikeshare.silver          # process backlog then exit
python -m bikeshare.gold            # requires fact and dimension tables
python -m bikeshare.ingest          # continuously poll (separate terminal)
python -m bikeshare.silver --continuous
```

Run either the orchestrator or individual producer/Silver jobs; do not run two Silver queries against the same checkpoint/table simultaneously. Refresh metadata using the orchestrator. To test duplicate resistance, run `python -m bikeshare.pipeline --force` to publish the current snapshot again; the Silver fact's event key remains unique.

The v2 producer cursor assumes broker identity and retained topic have not been reset. If intentionally replacing the broker/topic, use a separate `BIKESHARE_DATA_DIR` for a clean test or explicitly manage offsets and producer state; do not blindly delete checkpoints. Kafka retirement of unread offsets causes an explicit failure rather than silently skipping records. For recovery of data older than Kafka retention, Bronze archive replay is a future extension.

## Tests

```bash
python -m unittest discover -s tests -v
# Optional, requires Java, PySpark, Delta and Maven dependencies:
RUN_SPARK_TESTS=1 python -m unittest discover -s tests -v
```

Unit tests exercise snapshot validation, event IDs, TTL, atomic writes, delivery failure and producer cursor recovery. Integration tests exercise Spark parsing/quarantine, timestamp quality, metadata refresh, operational metrics and idempotent Delta writes on synthetic fixtures. GitHub Actions runs unit and Spark/Delta integration checks on pull requests and pushes to main. They do not require the live API or Kafka.

## Configuration

Environment variables (optional): `BIKESHARE_DATA_DIR`, `GBFS_BASE_URL`, `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC`. Default data paths and broker match the original local project. Use distinct data/checkpoint directories when switching topics or clusters.

## Repository structure

```text
bikeshare/         # reusable ingestion, transformation and orchestration modules
dashboard.py       # Streamlit UI
tests/             # deterministic tests and optional Spark/Delta integration
compose.yaml       # local Kafka broker
requirements.txt   # runtime dependencies
spark_*.py         # original step-by-step learning scripts
fetch_*.py         # original GBFS exploration scripts
```

## Scope

This is a local single-broker portfolio implementation, not a managed production deployment. The existing Compose container is not changed to avoid disrupting your earlier Kafka data; deleting the container can lose its retained messages. Gold recomputes the retained Silver history each cycle, which is reasonable for a small local dataset but should be made incremental at larger scale. Kafka replication, cloud object storage, schema registry, durable Bronze replay, distributed compute, external alert delivery, and continuous deployment are future extensions. Source data may change or be temporarily unavailable. Synthetic performance tests are explicitly labeled; no unverified operational results are claimed.

## Reproducible synthetic performance benchmarks

The benchmark exercises the production Silver parsing, validation, deduplication, and Delta sinks on deterministic **synthetic Kafka-shaped** observations. It is isolated from live API data, Kafka, and existing checkpoints. It does not claim live Kafka throughput.

Start with a small workload to verify local setup:

```bash
python -m bikeshare.benchmark --sizes 10000 --shuffle-partitions 4 8
```

Run the scale suite and compare Spark shuffle configurations:

```bash
python -m bikeshare.benchmark --sizes 1000000 5000000 10000000 --source-partitions 32 --shuffle-partitions 8 16 --disk-cache --trials 1
```

Each case adds 5% duplicate events and 1% invalid records to its valid-event target. It measures initial Silver processing wall-clock time (including lazy synthetic generation and Delta writes, not JVM startup), input rows/sec, and recovery retry time. It checks all final fact IDs and quarantine offsets for uniqueness. An incremental batch simulates a failure after the fact commit but before quarantine commit, then validates the result after replaying the same batch. This is a **simulated sink-level partial-write recovery**, not a full Kafka/checkpoint crash test.

The initial stress batch intentionally exceeds the live query's 50,000-offset trigger cap; this is a Spark/Delta batch scalability benchmark. The incremental test caps new observations at 50,000. For robust comparisons, run several trials; the runner alternates configuration order and reports medians. Compare equivalent workload sizes on the same hardware, and distinguish a synthetic result from actual live-feed results.

Results are saved incrementally as JSON to `data/benchmarks/results.json` (change with `--output`). The file includes environment details, input counts, timing, and verified output counts. Each test uses and cleans up its own temporary Delta directory; live tables are not touched. Large workloads may need additional driver memory/disk. For example, on a sufficiently provisioned machine:

```bash
PYSPARK_SUBMIT_ARGS="--driver-memory 8g pyspark-shell" python -m bikeshare.benchmark --sizes 1000000 5000000 10000000 --source-partitions 32 --shuffle-partitions 8 16 --disk-cache --trials 3
```

The synthetic benchmark workflow runs the 1M, 5M and 10M cases independently on GitHub hosted runners and uploads JSON reports. A failed or incomplete run is not a verified benchmark; only cite results with `complete: true` and successful integrity checks. Runtime comparisons are environment-specific, and one trial is indicative rather than a statistically robust optimization claim.

### Verified baseline results (December 29, 2026)

Source: [GitHub Actions run 52678326119](https://github.com/florashi22/bikeshare-ops/actions/runs/52678326119), commit `8b203d1`. Spark 4.0.1, Delta 4.0.0, local[4], 4 GiB driver heap, 8 synthetic source partitions, default parsed-batch cache, one trial per configuration.

| Unique initial events | Input rows incl. injected defects | Shuffle partitions | Initial time | Input rows/sec | Retry after partial write |
|---:|---:|---:|---:|---:|---:|
| 1,000,000 | 1,060,000 | 4 | 21.059 s | 50,334 | 6.651 s |
| 1,000,000 | 1,060,000 | 8 | 12.973 s | 81,709 | 4.879 s |
| 5,000,000 | 5,300,000 | 4 | 42.228 s | 125,508 | 6.833 s |
| 5,000,000 | 5,300,000 | 8 | 36.417 s | 145,535 | 5.278 s |

The 5M case verified 5,050,000 distinct fact events and 50,500 distinct quarantine offsets after replay, accounting for all 252,500 intentionally duplicated observations and all 50,500 intentionally invalid rows (initial plus incremental batch). The 53,000-row incremental batch was retried after an injected interruption between the two sink commits without duplicate fact or quarantine keys. All integrity checks passed in both successful size jobs. The overall workflow was marked failed because the 10M case exhausted JVM heap during parsed-batch caching; it is not a successful result.

To address that bottleneck, the updated configuration uses 32 synthetic source partitions, disk-only parsed cache, an 8 GiB heap and 8/16 shuffle partitions. The production streaming query retains its bounded micro-batch and default caching behavior. The new configuration changes multiple variables, so cross-configuration timing is not an isolated causal estimate of any one optimization.

### Successful large-scale rerun (December 29, 2026)

**10.6M synthetic input rows processed in 95.523 seconds (110,968 rows/s).** The fastest observed 5.3M-row case reached 157,275 rows/s in 33.699 seconds.

Source: [successful GitHub Actions benchmark run 52680037807](https://github.com/florashi22/bikeshare-ops/actions/runs/52680037807), commit `e99ca1f`. All three workload jobs and [pipeline unit/Spark–Delta integration checks](https://github.com/florashi22/bikeshare-ops/actions/runs/52680037806) passed. [Verified machine-readable report](benchmarks/verified-52680037807.json) retains every measured case, environment settings, and job IDs.

Environment: GitHub-hosted Ubuntu runner (15 GiB RAM reported), Spark 4.0.1 and Delta 4.0.0, local[4], 8 GiB JVM heap, 32 synthetic source partitions and disk-only parsed-batch caching. One trial per configuration.

| Unique initial events | Input rows incl. injected defects | Shuffle partitions | Initial time | Input rows/sec | Retry after partial write |
|---:|---:|---:|---:|---:|---:|
| 1,000,000 | 1,060,000 | 8 | 22.117 s | 47,927 | 7.571 s |
| 1,000,000 | 1,060,000 | 16 | 13.046 s | 81,251 | 5.118 s |
| 5,000,000 | 5,300,000 | 8 | 40.469 s | 130,963 | 7.191 s |
| 5,000,000 | 5,300,000 | 16 | 33.699 s | 157,275 | 5.947 s |
| 10,000,000 | 10,600,000 | 8 | 96.664 s | 109,659 | 9.584 s |
| 10,000,000 | 10,600,000 | 16 | 95.523 s | 110,968 | 7.974 s |

The 10M case verified **10,050,000 distinct fact events** and **100,500 distinct quarantine offsets** after a simulated partial-write failure and retry, accounting for all **502,500 injected duplicate observations** and **100,500 invalid observations** across the initial and incremental batches. The 53,000-row incremental recovery batch completed its retry in 7.974 seconds in the 16-shuffle-partition configuration. All integrity assertions passed.

The 10M baseline failed with a JVM heap error; smaller source partitions, disk-backed caching and a larger heap enabled the rerun to succeed. These are synthetic Spark/Delta sink benchmarks on one runner per size, not measured API/Kafka or sustained production throughput. The numbers are indicative single trials, not a controlled causal performance comparison. 
