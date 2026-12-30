"""Reproducible synthetic Spark/Delta stress tests, separate from live data.

This measures the real Silver transformation and sink, not API/Kafka throughput.
Use isolated Delta tables and compare identical workloads across shuffle settings.
"""
import argparse
import json
import os
import platform
import statistics
import tempfile
import time
from pathlib import Path
from unittest.mock import patch

from . import config as C
from .domain import atomic_json, utc_now


def workload_counts(unique):
    """Five percent duplicate rows; one percent invalid rows."""
    if unique < 100:
        raise ValueError("Each workload must contain at least 100 unique events")
    return {
        "unique": unique,
        "duplicates": max(1, unique // 20),
        "invalid": max(1, unique // 100),
        "incremental_unique": min(50_000, max(100, unique // 10)),
    }


def make_raw(spark, unique_start, unique, duplicates, invalid, first_offset, duplicate_start, duplicate_pool, source_partitions=8):
    """Create Kafka-shaped deterministic rows in Spark, with no Python row loop.

    Offsets are synthetic, monotonically increasing within each of 3 partitions.
    Business identities match the producer's station + source timestamp rule.
    """
    from pyspark.sql import functions as F

    total = unique + duplicates + invalid
    source = spark.range(total, numPartitions=source_partitions).withColumnRenamed("id", "row_id")
    logical = (
        F.when(F.col("row_id") < unique, F.lit(unique_start) + F.col("row_id"))
        .when(F.col("row_id") < unique + duplicates,
              F.lit(duplicate_start) + F.pmod(F.col("row_id") - unique, F.lit(duplicate_pool)))
        .otherwise(F.lit(unique_start + unique) + F.col("row_id") - unique - duplicates)
    )
    source = source.withColumn("logical_id", logical.cast("long"))
    # An intentionally historical epoch prevents future timestamp validation errors.
    source = (source
              .withColumn("source_updated",
                          (F.lit(1735689600) + F.floor(F.col("logical_id") / 2520) * 60).cast("long"))
              .withColumn("station_id", F.format_string("station-%04d",
                          F.pmod(F.col("logical_id"), F.lit(2520))))
              .withColumn("bikes", F.when(F.col("row_id") >= unique + duplicates, F.lit(-1))
                          .otherwise(F.pmod(F.col("logical_id"), F.lit(30))).cast("int"))
              .withColumn("seq", F.lit(first_offset) + F.col("row_id")))
    payload = F.struct(
        F.col("station_id"),
        F.concat_ws(":", F.col("source_updated").cast("string"), F.col("station_id")).alias("event_id"),
        "source_updated",
        F.col("bikes").alias("num_bikes_available"),
        F.lit(30).cast("int").alias("num_docks_available"),
        F.lit(0).cast("int").alias("num_bikes_disabled"),
        F.lit(0).cast("int").alias("num_docks_disabled"),
        F.lit(0).cast("int").alias("num_ebikes_available"),
        F.lit(1).cast("int").alias("is_installed"),
        F.lit(1).cast("int").alias("is_renting"),
        F.lit(1).cast("int").alias("is_returning"),
        (F.col("source_updated") - 10).cast("long").alias("last_reported"),
        F.date_format(F.timestamp_seconds(F.col("source_updated") + 30),
                      "yyyy-MM-dd'T'HH:mm:ssXXX").alias("collected_at"),
    )
    return source.select(
        F.to_json(payload).alias("value"),
        F.lit("synthetic-benchmark").alias("topic"),
        F.pmod(F.col("seq"), F.lit(3)).cast("int").alias("partition"),
        F.floor(F.col("seq") / 3).cast("long").alias("offset"),
    )


def count_rows(spark, path):
    return spark.read.format("delta").load(str(path)).count()


def counts_and_distinct(spark, path, keys):
    from pyspark.sql import functions as F
    df = spark.read.format("delta").load(str(path))
    row = df.agg(F.count("*").alias("rows"), F.countDistinct(*keys).alias("distinct")).first()
    return row["rows"], row["distinct"]


def check_equal(actual, expected, name):
    if actual != expected:
        raise AssertionError(f"{name}: expected {expected!r}, observed {actual!r}")


class InjectedFailure(RuntimeError):
    pass


def benchmark_case(spark, unique, shuffle_partitions, trial, work_dir, *,
                   source_partitions=8, cache_on_disk=False):
    from . import silver

    spark.conf.set("spark.sql.shuffle.partitions", str(shuffle_partitions))
    counts = workload_counts(unique)
    duplicates, invalid = counts["duplicates"], counts["invalid"]
    incremental = counts["incremental_unique"]
    next_counts = workload_counts(incremental)
    repeat, new_invalid = next_counts["duplicates"], next_counts["invalid"]
    initial_rows = unique + duplicates + invalid
    incremental_rows = incremental + repeat + new_invalid
    fact = work_dir / "fact"
    quarantine = work_dir / "quarantine"

    # Warm up a tiny Spark action; timings below still include real lazy source generation,
    # parsing, validation, shuffle, deduplication, and Delta transaction time.
    spark.range(1000).count()
    initial = silver.parse(make_raw(spark, 0, unique, duplicates, invalid, 0, 0, unique, source_partitions))
    started = time.perf_counter()
    silver.process_batch(initial, 0, fact, quarantine, cache_on_disk=cache_on_disk)
    initial_seconds = time.perf_counter() - started
    check_equal(count_rows(spark, fact), unique, "initial fact rows")
    check_equal(count_rows(spark, quarantine), invalid, "initial quarantine rows")

    # Incremental workload includes new observations, duplicates of previous business
    # events at fresh offsets, and invalid rows. Inject failure AFTER the fact write
    # completes but before the quarantine write, then replay the same micro-batch.
    next_batch = silver.parse(make_raw(spark, unique, incremental, repeat, new_invalid,
                                      initial_rows, 0, unique, source_partitions))
    insert_new = silver.insert_new

    def fail_quarantine(df, path, keys):
        if Path(path) == quarantine:
            raise InjectedFailure("Simulated interruption before quarantine commit")
        return insert_new(df, path, keys)

    started = time.perf_counter()
    try:
        with patch.object(silver, "insert_new", side_effect=fail_quarantine):
            silver.process_batch(next_batch, 1, fact, quarantine, cache_on_disk=cache_on_disk)
    except InjectedFailure:
        failed_seconds = time.perf_counter() - started
    else:
        raise AssertionError("Expected simulated interruption")
    check_equal(count_rows(spark, fact), unique + incremental, "fact rows after partial commit")
    check_equal(count_rows(spark, quarantine), invalid, "quarantine rows before retry")

    started = time.perf_counter()
    silver.process_batch(next_batch, 1, fact, quarantine, cache_on_disk=cache_on_disk)
    recovery_seconds = time.perf_counter() - started
    expected_fact = unique + incremental
    expected_bad = invalid + new_invalid
    facts = counts_and_distinct(spark, fact, ["event_id"])
    bad = counts_and_distinct(spark, quarantine, ["topic", "partition", "offset"])
    check_equal(facts, (expected_fact, expected_fact), "fact count and distinct keys after retry")
    check_equal(bad, (expected_bad, expected_bad), "quarantine count and distinct offsets after retry")

    return {
        "trial": trial,
        "shuffle_partitions": shuffle_partitions,
        "unique_initial_events": unique,
        "initial_input_rows": initial_rows,
        "initial_duplicate_rows": duplicates,
        "initial_invalid_rows": invalid,
        "initial_processing_seconds": round(initial_seconds, 3),
        "initial_rows_per_second": round(initial_rows / initial_seconds, 2),
        "incremental_input_rows": incremental_rows,
        "incremental_new_events": incremental,
        "incremental_duplicate_rows": repeat,
        "incremental_invalid_rows": new_invalid,
        "partial_write_seconds": round(failed_seconds, 3),
        "recovery_retry_seconds": round(recovery_seconds, 3),
        "verified_final_fact_rows": facts[0],
        "verified_final_distinct_event_ids": facts[1],
        "verified_quarantine_rows": bad[0],
        "verified_distinct_quarantine_offsets": bad[1],
        "injected_failure_recovered": True,
    }


def summarize(results):
    """Median measured times for equal-size workloads; no unsupported projections."""
    grouped = {}
    for row in results:
        grouped.setdefault((row["unique_initial_events"], row["shuffle_partitions"]), []).append(row)
    summary = []
    for (size, partitions), rows in sorted(grouped.items()):
        summary.append({
            "unique_initial_events": size,
            "shuffle_partitions": partitions,
            "trials": len(rows),
            "median_initial_seconds": round(statistics.median(r["initial_processing_seconds"] for r in rows), 3),
            "median_initial_rows_per_second": round(statistics.median(r["initial_rows_per_second"] for r in rows), 2),
            "median_recovery_seconds": round(statistics.median(r["recovery_retry_seconds"] for r in rows), 3),
        })
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sizes", type=int, nargs="+", default=[100_000],
                        help="Unique valid initial events per case, excluding injected defects")
    parser.add_argument("--shuffle-partitions", type=int, nargs="+", default=[4, 8])
    parser.add_argument("--source-partitions", type=int, default=8,
                        help="Parallel Spark partitions for synthetic input generation")
    parser.add_argument("--disk-cache", action="store_true",
                        help="Store parsed stress-batch cache on disk instead of memory")
    parser.add_argument("--trials", type=int, default=1)
    parser.add_argument("--output", type=Path, default=C.DATA / "benchmarks" / "results.json")
    args = parser.parse_args()
    if min(args.sizes) < 100 or min(args.shuffle_partitions) < 1 or args.trials < 1 or args.source_partitions < 1:
        parser.error("sizes >= 100, source/shuffle partitions >= 1, trials >= 1")
    if len(set(args.sizes)) != len(args.sizes) or len(set(args.shuffle_partitions)) != len(args.shuffle_partitions):
        parser.error("sizes and shuffle partitions must not contain duplicates")
    from .spark_common import session

    args.output.parent.mkdir(parents=True, exist_ok=True)
    spark = session("BikeShareSyntheticBenchmark")
    metadata = {
        "benchmark_type": "synthetic Kafka-shaped Spark/Delta batch stress test; excludes API and Kafka",
        "started_at": utc_now().isoformat(),
        "spark_version": spark.version,
        "python_version": platform.python_version(),
        "platform": platform.system(),
        "machine": platform.machine(),
        "logical_cpus": os.cpu_count(),
        "spark_master": spark.sparkContext.master,
        "spark_driver_memory": spark.sparkContext.getConf().get("spark.driver.memory", "default"),
        "source_partitions": args.source_partitions,
        "parsed_batch_cache": "disk_only" if args.disk_cache else "default",
        "results": [],
        "summary": [],
        "complete": False,
    }
    try:
        atomic_json(args.output, metadata)
        for size in args.sizes:
            for trial in range(1, args.trials + 1):
                # Alternate config order across trials to reduce warm-cache/order bias.
                order = args.shuffle_partitions if trial % 2 else list(reversed(args.shuffle_partitions))
                for partitions in order:
                    # Each test receives a new, isolated directory; temp cleanup never
                    # deletes the project's original Silver tables/checkpoints.
                    with tempfile.TemporaryDirectory(prefix="case-", dir=args.output.parent) as folder:
                        result = benchmark_case(spark, size, partitions, trial, Path(folder),
                                                    source_partitions=args.source_partitions,
                                                    cache_on_disk=args.disk_cache)
                    metadata["results"].append(result)
                    metadata["summary"] = summarize(metadata["results"])
                    atomic_json(args.output, metadata)
                    print(json.dumps(result, indent=2), flush=True)
        metadata["complete"] = True
        metadata["finished_at"] = utc_now().isoformat()
        atomic_json(args.output, metadata)
        print(f"Verified results saved to {args.output}", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
