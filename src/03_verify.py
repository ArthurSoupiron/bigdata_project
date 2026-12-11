#!/usr/bin/env python3
"""Verify OpenFlights raw data independently with DuckDB."""

import argparse
import os
from pathlib import Path
from urllib.parse import urlparse

import duckdb


AIRPORT_COLUMNS = {
    "airport_id": "VARCHAR",
    "name": "VARCHAR",
    "city": "VARCHAR",
    "country": "VARCHAR",
    "iata": "VARCHAR",
    "icao": "VARCHAR",
    "lat": "VARCHAR",
    "lon": "VARCHAR",
    "alt": "VARCHAR",
    "timezone": "VARCHAR",
    "dst": "VARCHAR",
    "tz_database": "VARCHAR",
    "type": "VARCHAR",
    "source": "VARCHAR",
}
ROUTE_COLUMNS = {
    "airline": "VARCHAR",
    "airline_id": "VARCHAR",
    "src": "VARCHAR",
    "src_id": "VARCHAR",
    "dst": "VARCHAR",
    "dst_id": "VARCHAR",
    "codeshare": "VARCHAR",
    "stops": "VARCHAR",
    "equipment": "VARCHAR",
}

EARTH_RADIUS_KM = 6371.0


def sql_string(value: str) -> str:
    """Return a safely quoted SQL string literal."""
    return "'" + value.replace("'", "''") + "'"


def dat_path(root: str, filename: str) -> str:
    root = root.rstrip("/")
    if root.startswith(("s3://", "s3a://")):
        return root + "/" + filename
    if root.startswith("file://"):
        return root.rstrip("/") + "/" + filename
    return str(Path(root) / filename).replace("\\", "/")


def prepare_duckdb_for_s3(connection: duckdb.DuckDBPyConnection, path: str) -> str:
    """Load DuckDB's S3 extension and configure an optional S3-compatible endpoint."""
    path = path.replace("s3a://", "s3://", 1) if path.startswith("s3a://") else path
    if not path.startswith("s3://"):
        return path

    connection.execute("INSTALL httpfs")
    connection.execute("LOAD httpfs")

    endpoint = os.environ.get("AWS_S3_ENDPOINT")
    access_key = os.environ.get("AWS_ACCESS_KEY_ID")
    secret_key = os.environ.get("AWS_SECRET_ACCESS_KEY")
    session_token = os.environ.get("AWS_SESSION_TOKEN")
    region = os.environ.get("AWS_DEFAULT_REGION") or os.environ.get("AWS_REGION")
    if endpoint or access_key or secret_key or session_token or region:
        endpoint_url = (
            endpoint if "://" in endpoint else "https://" + endpoint
        ) if endpoint else None
        parsed_endpoint = urlparse(endpoint_url) if endpoint_url else None
        endpoint_host = parsed_endpoint.netloc if parsed_endpoint else None
        use_ssl = not parsed_endpoint or parsed_endpoint.scheme.lower() != "http"
        settings = ["TYPE S3"]
        if access_key:
            settings.append("KEY_ID " + sql_string(access_key))
        if secret_key:
            settings.append("SECRET " + sql_string(secret_key))
        if session_token:
            settings.append("SESSION_TOKEN " + sql_string(session_token))
        if region:
            settings.append("REGION " + sql_string(region))
        if endpoint_host:
            settings.append("ENDPOINT " + sql_string(endpoint_host))
            settings.append("URL_STYLE 'path'")
            settings.append("USE_SSL " + ("true" if use_ssl else "false"))
        connection.execute(
            "CREATE OR REPLACE SECRET openflights_s3 (" + ", ".join(settings) + ")"
        )
    return path


def read_dat_table(
    connection: duckdb.DuckDBPyConnection, table: str, path: str, columns: dict
) -> None:
    column_sql = "{" + ", ".join(
        sql_string(name) + ": " + sql_string(dtype)
        for name, dtype in columns.items()
    ) + "}"
    connection.execute(
        f"""
        CREATE TEMP TABLE {table} AS
        SELECT * FROM read_csv(
            ?, header = false, delim = ',', quote = '"', escape = '"',
            nullstr = '\\N', columns = {column_sql}
        )
        """,
        [path],
    )


def load_spark_hubs(connection: duckdb.DuckDBPyConnection, results_path: str):
    results_path = (
        results_path.replace("s3a://", "s3://", 1)
        if results_path.startswith("s3a://")
        else results_path
    )
    if results_path.startswith("s3://"):
        if results_path.rstrip("/").endswith("/results"):
            results_path = results_path.rstrip("/") + "/top_hubs"
        if not results_path.endswith((".parquet", ".csv")):
            results_path = results_path.rstrip("/") + "/*.parquet"
        results_path = prepare_duckdb_for_s3(connection, results_path)
    else:
        local_path = Path(results_path)
        if local_path.is_dir() and (local_path / "top_hubs").exists():
            local_path = local_path / "top_hubs"
        if local_path.is_dir():
            parquet_files = list(local_path.glob("*.parquet"))
            csv_files = list(local_path.glob("*.csv"))
            if parquet_files:
                results_path = str(local_path / "*.parquet").replace("\\", "/")
            elif csv_files:
                results_path = str(local_path / "*.csv").replace("\\", "/")
            else:
                raise FileNotFoundError(f"No Parquet or CSV results found in {local_path}")
        else:
            results_path = str(local_path).replace("\\", "/")

    if results_path.lower().endswith(".csv") or "*.csv" in results_path.lower():
        relation = (
            "read_csv("
            + sql_string(results_path)
            + """, header = true, delim = ',', quote = '"', escape = '"',
                columns = {
                    'airport_id': 'BIGINT', 'iata': 'VARCHAR',
                    'airport_name': 'VARCHAR', 'city': 'VARCHAR',
                    'country': 'VARCHAR', 'destination_count': 'BIGINT'
                })"""
        )
    else:
        relation = "read_parquet(" + sql_string(results_path) + ", union_by_name = true)"
    rows = connection.execute(
        f"""
        SELECT airport_id::BIGINT, iata, destination_count::BIGINT
        FROM {relation}
        ORDER BY destination_count DESC, iata ASC NULLS LAST, airport_id ASC
        LIMIT 10
        """
    ).fetchall()
    return [(row[0], row[2]) for row in rows]


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Recompute OpenFlights verification metrics directly from the .dat files."
    )
    parser.add_argument(
        "data_path",
        help="Local directory or S3 prefix containing airports.dat and routes.dat",
    )
    parser.add_argument(
        "--results",
        help="Optional Spark top_hubs Parquet/CSV file or output directory to compare",
    )
    args = parser.parse_args()

    connection = duckdb.connect()
    try:
        airports_path = prepare_duckdb_for_s3(
            connection, dat_path(args.data_path, "airports.dat")
        )
        routes_path = prepare_duckdb_for_s3(
            connection, dat_path(args.data_path, "routes.dat")
        )
        read_dat_table(connection, "airports_raw", airports_path, AIRPORT_COLUMNS)
        read_dat_table(connection, "routes_raw", routes_path, ROUTE_COLUMNS)

        connection.execute(
            """
            CREATE TEMP TABLE airports AS
            SELECT TRY_CAST(airport_id AS BIGINT) AS airport_id,
                   name, city, country,
                   NULLIF(TRIM(iata), '') AS iata,
                   NULLIF(TRIM(icao), '') AS icao,
                   TRY_CAST(lat AS DOUBLE) AS lat,
                   TRY_CAST(lon AS DOUBLE) AS lon
            FROM airports_raw
            WHERE TRY_CAST(airport_id AS BIGINT) IS NOT NULL
            """
        )
        connection.execute(
            """
            CREATE TEMP TABLE resolved_routes AS
            SELECT
                COALESCE(
                    (SELECT a.airport_id FROM airports a
                     WHERE a.airport_id = TRY_CAST(r.src_id AS BIGINT) LIMIT 1),
                    (SELECT a.airport_id FROM airports a
                     WHERE UPPER(a.iata) = UPPER(TRIM(r.src))
                     ORDER BY a.airport_id LIMIT 1),
                    (SELECT a.airport_id FROM airports a
                     WHERE UPPER(a.icao) = UPPER(TRIM(r.src))
                     ORDER BY a.airport_id LIMIT 1)
                ) AS src_id,
                COALESCE(
                    (SELECT a.airport_id FROM airports a
                     WHERE a.airport_id = TRY_CAST(r.dst_id AS BIGINT) LIMIT 1),
                    (SELECT a.airport_id FROM airports a
                     WHERE UPPER(a.iata) = UPPER(TRIM(r.dst))
                     ORDER BY a.airport_id LIMIT 1),
                    (SELECT a.airport_id FROM airports a
                     WHERE UPPER(a.icao) = UPPER(TRIM(r.dst))
                     ORDER BY a.airport_id LIMIT 1)
                ) AS dst_id
            FROM routes_raw r
            WHERE TRY_CAST(r.stops AS INTEGER) = 0
            """
        )

        top_hubs = connection.execute(
            """
            SELECT a.iata, a.name, COUNT(DISTINCT r.dst_id) AS destination_count,
                   a.airport_id
            FROM resolved_routes r
            JOIN airports a ON a.airport_id = r.src_id
            JOIN airports destination ON destination.airport_id = r.dst_id
            WHERE r.src_id IS NOT NULL AND r.dst_id IS NOT NULL
            GROUP BY a.iata, a.name, a.airport_id
            ORDER BY destination_count DESC, a.iata ASC NULLS LAST, a.airport_id ASC
            LIMIT 10
            """
        ).fetchall()

        print("Top 10 airports by distinct direct destinations:")
        spark_hubs = load_spark_hubs(connection, args.results) if args.results else None
        for index, row in enumerate(top_hubs):
            iata, name, count, airport_id = row
            if spark_hubs is None:
                print(f"{index + 1:>2}. {iata or '---'} {name}: {count}")
            else:
                spark_row = spark_hubs[index] if index < len(spark_hubs) else None
                status = "OK" if spark_row == (airport_id, count) else "ECART"
                print(f"{status}: {iata or '---'} {name}: {count}")

        distance = connection.execute(
            """
            WITH dfw AS (
                SELECT RADIANS(lat) AS lat, RADIANS(lon) AS lon
                FROM airports WHERE UPPER(iata) = 'DFW' LIMIT 1
            ),
            syd AS (
                SELECT RADIANS(lat) AS lat, RADIANS(lon) AS lon
                FROM airports WHERE UPPER(iata) = 'SYD' LIMIT 1
            ),
            haversine AS (
                SELECT POWER(SIN((syd.lat - dfw.lat) / 2), 2)
                       + COS(dfw.lat) * COS(syd.lat)
                       * POWER(SIN((syd.lon - dfw.lon) / 2), 2) AS a
                FROM dfw CROSS JOIN syd
            )
            SELECT 2 * ? * ASIN(SQRT(LEAST(1.0, a))) FROM haversine
            """,
            [EARTH_RADIUS_KM],
        ).fetchone()
        if distance is None or distance[0] is None:
            raise RuntimeError("Could not calculate DFW-SYD distance from airport coordinates")
        print(f"DFW-SYD distance: {distance[0]:,.1f} km")
    finally:
        connection.close()


if __name__ == "__main__":
    main()
