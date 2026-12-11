#!/usr/bin/env python3
"""Analyze the cleaned OpenFlights Parquet tables with PySpark."""

from pyspark.sql import functions as F

from common import CLEAN, RESULTS, get_spark

EARTH_RADIUS_KM = 6371.0
INCONSISTENCY_COLUMNS = (
    "is_inconsistent",
    "inconsistent",
    "is_incoherent",
    "incoherent",
)


def filter_inconsistent_routes(routes):
    marker = next((name for name in INCONSISTENCY_COLUMNS if name in routes.columns), None)
    if marker is None:
        return routes
    return routes.filter(~F.coalesce(F.col(marker).cast("boolean"), F.lit(False)))


def haversine_km(src_lat, src_lon, dst_lat, dst_lon):
    lat1 = F.radians(F.col(src_lat).cast("double"))
    lon1 = F.radians(F.col(src_lon).cast("double"))
    lat2 = F.radians(F.col(dst_lat).cast("double"))
    lon2 = F.radians(F.col(dst_lon).cast("double"))
    a = (
        F.pow(F.sin((lat2 - lat1) / 2), 2)
        + F.cos(lat1) * F.cos(lat2) * F.pow(F.sin((lon2 - lon1) / 2), 2)
    )
    return F.lit(2 * EARTH_RADIUS_KM) * F.asin(F.sqrt(F.least(F.lit(1.0), a)))


def main() -> None:
    spark = get_spark("OpenFlightsAnalysis")
    try:
        # 01_clean.py is expected to write separate airports and routes Parquet tables.
        airports_path = CLEAN.rstrip("/") + "/airports"
        routes_path = CLEAN.rstrip("/") + "/routes"
        airports = spark.read.parquet(airports_path)
        routes = spark.read.parquet(routes_path)
        consistent_routes = filter_inconsistent_routes(routes)

        airport_lookup = (
            airports.select(
                F.col("airport_id").cast("long").alias("airport_id"),
                F.col("name").alias("airport_name"),
                F.col("city").alias("city"),
                F.col("country").alias("country"),
                F.col("iata").alias("iata"),
                F.col("lat").cast("double").alias("lat"),
                F.col("lon").cast("double").alias("lon"),
            )
            .dropna(subset=["airport_id"])
            .dropDuplicates(["airport_id"])
        )
        route_pairs = (
            routes.filter(F.col("stops").cast("int") == 0)
            .select(
                F.col("src_id").cast("long").alias("src_id"),
                F.col("dst_id").cast("long").alias("dst_id"),
            )
            .dropna()
            .dropDuplicates(["src_id", "dst_id"])
        )

        def valid_airport_pairs(route_data):
            return (
                route_data.join(
                    airport_lookup.select(F.col("airport_id").alias("src_id")),
                    on="src_id",
                    how="inner",
                )
                .join(
                    airport_lookup.select(F.col("airport_id").alias("dst_id")),
                    on="dst_id",
                    how="inner",
                )
            )

        direct_routes = valid_airport_pairs(route_pairs)
        consistent_direct_routes = valid_airport_pairs(
            consistent_routes.filter(F.col("stops").cast("int") == 0)
            .select(
                F.col("src_id").cast("long").alias("src_id"),
                F.col("dst_id").cast("long").alias("dst_id"),
            )
            .dropna()
            .dropDuplicates(["src_id", "dst_id"])
        )

        top_hubs = (
            direct_routes.groupBy("src_id")
            .agg(F.countDistinct("dst_id").alias("destination_count"))
            .join(
                airport_lookup.select(
                    F.col("airport_id").alias("src_id"),
                    "iata",
                    "airport_name",
                    "city",
                    "country",
                ),
                on="src_id",
                how="inner",
            )
            .select(
                F.col("src_id").alias("airport_id"),
                "iata",
                "airport_name",
                "city",
                "country",
                "destination_count",
            )
            .orderBy(
                F.desc("destination_count"),
                F.asc("iata"),
                F.asc("airport_id"),
            )
            .limit(10)
        )

        src_airports = airport_lookup.select(
            F.col("airport_id").alias("src_id"),
            F.col("airport_name").alias("src_name"),
            F.col("city").alias("src_city"),
            F.col("country").alias("src_country"),
            F.col("lat").alias("src_lat"),
            F.col("lon").alias("src_lon"),
        )
        dst_airports = airport_lookup.select(
            F.col("airport_id").alias("dst_id"),
            F.col("airport_name").alias("dst_name"),
            F.col("city").alias("dst_city"),
            F.col("country").alias("dst_country"),
            F.col("lat").alias("dst_lat"),
            F.col("lon").alias("dst_lon"),
        )
        longest_routes = (
            consistent_direct_routes.join(src_airports, on="src_id", how="inner")
            .join(dst_airports, on="dst_id", how="inner")
            .filter(
                F.col("src_lat").isNotNull()
                & F.col("src_lon").isNotNull()
                & F.col("dst_lat").isNotNull()
                & F.col("dst_lon").isNotNull()
            )
            .withColumn(
                "distance_km",
                haversine_km("src_lat", "src_lon", "dst_lat", "dst_lon"),
            )
            .select(
                "src_id",
                "src_name",
                "src_city",
                "src_country",
                "dst_id",
                "dst_name",
                "dst_city",
                "dst_country",
                F.round("distance_km", 2).alias("distance_km"),
            )
            .orderBy(F.desc("distance_km"), F.asc("src_id"), F.asc("dst_id"))
            .limit(10)
        )

        print("Top 10 airports by distinct direct destinations:")
        top_hubs.show(10, truncate=False)
        print("Top 10 longest direct routes:")
        longest_routes.show(10, truncate=False)

        results_path = RESULTS.rstrip("/")
        top_hubs.write.mode("overwrite").parquet(results_path + "/top_hubs")
        top_hubs.coalesce(1).write.mode("overwrite").option("header", "true").csv(
            results_path + "/top_hubs_csv"
        )
        longest_routes.write.mode("overwrite").parquet(results_path + "/longest_routes")
        longest_routes.coalesce(1).write.mode("overwrite").option("header", "true").csv(
            results_path + "/longest_routes_csv"
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
