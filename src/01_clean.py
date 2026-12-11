#!/usr/bin/env python3
"""Clean the raw OpenFlights CSV files and write Parquet tables for analysis."""

from typing import Sequence

from pyspark.sql import DataFrame, functions as F
from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructField, StructType

from common import CLEAN, RAW, get_spark

AIRPORT_FIELDS = (
    "airport_id",
    "name",
    "city",
    "country",
    "iata",
    "icao",
    "lat",
    "lon",
    "alt",
    "timezone",
    "dst",
    "tz_database",
    "type",
    "source",
)
AIRLINE_FIELDS = (
    "airline_id",
    "name",
    "alias",
    "iata",
    "icao",
    "callsign",
    "country",
    "active",
)
ROUTE_FIELDS = (
    "airline",
    "airline_id",
    "src",
    "src_id",
    "dst",
    "dst_id",
    "codeshare",
    "stops",
    "equipment",
)


def read_openflights_file(
    spark: SparkSession, filename: str, fields: Sequence[str]
) -> DataFrame:
    schema = StructType(
        [StructField(field, StringType(), nullable=True) for field in fields]
    )
    return (
        spark.read.schema(schema)
        .option("header", "false")
        .option("sep", ",")
        .option("quote", '"')
        .option("escape", '"')
        .option("nullValue", r"\N")
        .option("mode", "FAILFAST")
        .csv(RAW.rstrip("/") + "/" + filename)
    )


def normalize_strings(dataframe: DataFrame) -> DataFrame:
    for column in dataframe.columns:
        trimmed = F.trim(F.col(column))
        dataframe = dataframe.withColumn(
            column,
            F.when(trimmed == "", F.lit(None).cast("string")).otherwise(trimmed),
        )
    return dataframe


def require_unique_ids(dataframe: DataFrame, id_column: str, table: str) -> None:
    duplicate = (
        dataframe.groupBy(id_column)
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count()
    )
    if duplicate:
        raise ValueError(f"{table} contains duplicate {id_column} values")


def clean_airports(raw_airports: DataFrame) -> DataFrame:
    airports = (
        normalize_strings(raw_airports)
        .withColumn("airport_id", F.col("airport_id").cast("long"))
        .withColumn("lat", F.col("lat").cast("double"))
        .withColumn("lon", F.col("lon").cast("double"))
        .withColumn("alt", F.col("alt").cast("double"))
        .withColumn("timezone", F.col("timezone").cast("double"))
        .filter(F.col("airport_id").isNotNull())
        .withColumn(
            "lat",
            F.when(F.col("lat").between(-90.0, 90.0), F.col("lat")),
        )
        .withColumn(
            "lon",
            F.when(F.col("lon").between(-180.0, 180.0), F.col("lon")),
        )
    )
    require_unique_ids(airports, "airport_id", "airports.dat")
    return airports


def clean_airlines(raw_airlines: DataFrame) -> DataFrame:
    airlines = (
        normalize_strings(raw_airlines)
        .withColumn("airline_id", F.col("airline_id").cast("long"))
        .filter(F.col("airline_id").isNotNull())
    )
    require_unique_ids(airlines, "airline_id", "airlines.dat")
    return airlines


def airport_id_lookup(airports: DataFrame) -> DataFrame:
    return airports.select("airport_id").alias("airport_ids")


def airport_code_lookup(airports: DataFrame) -> DataFrame:
    iata_codes = airports.select(
        F.upper(F.trim(F.col("iata"))).alias("code"),
        F.col("airport_id"),
    ).filter(F.col("code").isNotNull())
    icao_codes = airports.select(
        F.upper(F.trim(F.col("icao"))).alias("code"),
        F.col("airport_id"),
    ).filter(F.col("code").isNotNull())
    all_codes = iata_codes.unionByName(icao_codes).dropDuplicates(["code", "airport_id"])
    return (
        all_codes.groupBy("code")
        .agg(
            F.countDistinct("airport_id").alias("airport_count"),
            F.min("airport_id").alias("airport_id"),
        )
        .filter(F.col("airport_count") == 1)
        .select("code", "airport_id")
    )


def clean_routes(raw_routes: DataFrame, airports: DataFrame) -> DataFrame:
    routes = (
        normalize_strings(raw_routes)
        .withColumn("_raw_src_id", F.col("src_id").cast("long"))
        .withColumn("_raw_dst_id", F.col("dst_id").cast("long"))
        .withColumn("airline_id", F.col("airline_id").cast("long"))
        .withColumn("stops", F.col("stops").cast("int"))
        .withColumn("_src_code", F.upper(F.trim(F.col("src"))))
        .withColumn("_dst_code", F.upper(F.trim(F.col("dst"))))
        .filter(F.col("stops").isNotNull() & (F.col("stops") >= 0))
    )

    airport_ids = airport_id_lookup(airports)
    airport_codes = airport_code_lookup(airports)
    joined = (
        routes.alias("r")
        .join(
            airport_ids.select(F.col("airport_id").alias("src_known_id")).alias("si"),
            F.col("r._raw_src_id") == F.col("si.src_known_id"),
            "left",
        )
        .join(
            airport_ids.select(F.col("airport_id").alias("dst_known_id")).alias("di"),
            F.col("r._raw_dst_id") == F.col("di.dst_known_id"),
            "left",
        )
        .join(
            airport_codes.select(
                F.col("code").alias("src_lookup_code"),
                F.col("airport_id").alias("src_code_id"),
            ).alias("sc"),
            F.col("r._src_code") == F.col("sc.src_lookup_code"),
            "left",
        )
        .join(
            airport_codes.select(
                F.col("code").alias("dst_lookup_code"),
                F.col("airport_id").alias("dst_code_id"),
            ).alias("dc"),
            F.col("r._dst_code") == F.col("dc.dst_lookup_code"),
            "left",
        )
    )

    inconsistent = (
        (
            F.col("si.src_known_id").isNotNull()
            & F.col("sc.src_code_id").isNotNull()
            & (F.col("si.src_known_id") != F.col("sc.src_code_id"))
        )
        | (
            F.col("di.dst_known_id").isNotNull()
            & F.col("dc.dst_code_id").isNotNull()
            & (F.col("di.dst_known_id") != F.col("dc.dst_code_id"))
        )
    )
    cleaned = joined.select(
        F.col("r.airline"),
        F.col("r.airline_id"),
        F.col("r.src"),
        F.coalesce(F.col("si.src_known_id"), F.col("sc.src_code_id")).alias("src_id"),
        F.col("r.dst"),
        F.coalesce(F.col("di.dst_known_id"), F.col("dc.dst_code_id")).alias("dst_id"),
        F.col("r.codeshare"),
        F.col("r.stops"),
        F.col("r.equipment"),
        F.coalesce(inconsistent, F.lit(False)).alias("is_inconsistent"),
    )
    return cleaned.filter(F.col("src_id").isNotNull() & F.col("dst_id").isNotNull())


def main() -> None:
    spark = get_spark("OpenFlightsCleaning")
    try:
        airports = clean_airports(read_openflights_file(spark, "airports.dat", AIRPORT_FIELDS))
        airlines = clean_airlines(read_openflights_file(spark, "airlines.dat", AIRLINE_FIELDS))
        routes = clean_routes(
            read_openflights_file(spark, "routes.dat", ROUTE_FIELDS),
            airports,
        )

        clean_path = CLEAN.rstrip("/")
        airports.write.mode("overwrite").parquet(clean_path + "/airports")
        airlines.write.mode("overwrite").parquet(clean_path + "/airlines")
        routes.write.mode("overwrite").parquet(clean_path + "/routes")

        print(f"Cleaned airports: {airports.count()}")
        print(f"Cleaned airlines: {airlines.count()}")
        print(f"Cleaned routes: {routes.count()}")
        print(
            "Routes marked inconsistent: "
            f"{routes.filter(F.col('is_inconsistent')).count()}"
        )
        print(f"Parquet output: {clean_path}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
