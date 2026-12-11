#!/usr/bin/env python3
"""Benchmark the same distinct-destination hub calculation with three engines."""

import argparse
import shutil
import tempfile
import time
from pathlib import Path

import duckdb
import pandas as pd
from pyspark.sql import SparkSession, functions as F


ROUTE_COLUMNS = [
    "airline",
    "airline_id",
    "src",
    "src_id",
    "dst",
    "dst_id",
    "codeshare",
    "stops",
    "equipment",
]


def make_scaled_copy(source: Path, scale: int, directory: Path) -> Path:
    scaled = directory / "routes_scaled.dat"
    with source.open("rb") as input_file, scaled.open("wb") as output_file:
        for _ in range(scale):
            input_file.seek(0)
            shutil.copyfileobj(input_file, output_file)
    return scaled


def pandas_hubs(path: Path):
    frame = pd.read_csv(
        path,
        header=None,
        names=ROUTE_COLUMNS,
        dtype="string",
        na_values=["\\N"],
        keep_default_na=False,
    )
    stops = pd.to_numeric(frame["stops"], errors="coerce")
    src_id = pd.to_numeric(frame["src_id"], errors="coerce")
    dst_id = pd.to_numeric(frame["dst_id"], errors="coerce")
    direct = frame.loc[(stops == 0) & src_id.notna() & dst_id.notna()].copy()
    direct["src_id"] = src_id.loc[direct.index].astype("int64")
    direct["dst_id"] = dst_id.loc[direct.index].astype("int64")
    grouped = (
        direct.groupby("src_id")["dst_id"]
        .nunique()
        .sort_values(ascending=False, kind="stable")
        .head(10)
    )
    return [(int(source), int(count)) for source, count in grouped.items()]


def duckdb_hubs(path: Path, connection: duckdb.DuckDBPyConnection):
    csv_path = str(path).replace("\\", "/").replace("'", "''")
    rows = connection.execute(
        f"""
        SELECT TRY_CAST(src_id AS BIGINT) AS source_id,
               COUNT(DISTINCT TRY_CAST(dst_id AS BIGINT)) AS destination_count
        FROM read_csv(
            '{csv_path}', header = false, delim = ',', quote = '"', escape = '"',
            nullstr = '\\N',
            columns = {{
                'airline': 'VARCHAR', 'airline_id': 'VARCHAR',
                'src': 'VARCHAR', 'src_id': 'VARCHAR',
                'dst': 'VARCHAR', 'dst_id': 'VARCHAR',
                'codeshare': 'VARCHAR', 'stops': 'VARCHAR',
                'equipment': 'VARCHAR'
            }}
        )
        WHERE TRY_CAST(stops AS INTEGER) = 0
          AND TRY_CAST(src_id AS BIGINT) IS NOT NULL
          AND TRY_CAST(dst_id AS BIGINT) IS NOT NULL
        GROUP BY source_id
        ORDER BY destination_count DESC, source_id ASC
        LIMIT 10
        """
    ).fetchall()
    return [(int(source), int(count)) for source, count in rows]


def spark_hubs(path: Path, spark: SparkSession):
    routes = (
        spark.read.option("header", "false")
        .option("inferSchema", "false")
        .option("nullValue", "\\N")
        .csv(str(path))
    )
    direct = routes.filter(F.col("_c7").cast("int") == 0).select(
        F.col("_c3").cast("long").alias("source_id"),
        F.col("_c5").cast("long").alias("destination_id"),
    ).dropna().dropDuplicates()
    result = (
        direct.groupBy("source_id")
        .agg(F.countDistinct("destination_id").alias("destination_count"))
        .orderBy(F.desc("destination_count"), F.asc("source_id"))
        .limit(10)
        .collect()
    )
    return [(int(row.source_id), int(row.destination_count)) for row in result]


def timed_runs(function, runs: int):
    durations = []
    result = None
    for _ in range(runs):
        started = time.perf_counter()
        result = function()
        durations.append(time.perf_counter() - started)
    return sum(durations) / len(durations), result


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Compare pandas, DuckDB and local Spark on OpenFlights routes."
    )
    parser.add_argument("routes", help="Path to routes.dat")
    parser.add_argument("--runs", type=int, default=5, help="Timed runs per engine (default: 5)")
    parser.add_argument(
        "--scale", type=int, default=1, help="Duplicate the input data N times (default: 1)"
    )
    args = parser.parse_args()
    if args.runs < 1:
        parser.error("--runs must be at least 1")
    if args.scale < 1:
        parser.error("--scale must be at least 1")

    source = Path(args.routes)
    if not source.is_file():
        parser.error(f"routes.dat not found: {source}")

    with tempfile.TemporaryDirectory(prefix="openflights-benchmark-") as temp_dir:
        scaled_path = make_scaled_copy(source, args.scale, Path(temp_dir))

        duckdb_connection = duckdb.connect()
        try:
            pandas_average, pandas_result = timed_runs(
                lambda: pandas_hubs(scaled_path), args.runs
            )
            duckdb_average, duckdb_result = timed_runs(
                lambda: duckdb_hubs(scaled_path, duckdb_connection), args.runs
            )

            spark_started = time.perf_counter()
            spark = (
                SparkSession.builder.master("local[4]")
                .appName("OpenFlightsHubBenchmark")
                .config("spark.ui.enabled", "false")
                .getOrCreate()
            )
            spark.sparkContext.setLogLevel("WARN")
            spark_startup = time.perf_counter() - spark_started
            try:
                spark_average, spark_result = timed_runs(
                    lambda: spark_hubs(scaled_path, spark), args.runs
                )
            finally:
                spark.stop()
        finally:
            duckdb_connection.close()

    if not (pandas_result == duckdb_result == spark_result):
        raise RuntimeError(
            "Engines returned different top-10 results; check parsing and route filters."
        )
    print(f"Scale: {args.scale}x | Runs: {args.runs}")
    print(f"Spark startup (separate): {spark_startup:.3f} s")
    print(f"pandas average: {pandas_average:.3f} s")
    print(f"DuckDB average: {duckdb_average:.3f} s")
    print(f"Spark local[4] average: {spark_average:.3f} s")


if __name__ == "__main__":
    main()
