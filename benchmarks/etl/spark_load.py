"""PySpark job executed inside bench-spark to load staged Parquet into Iceberg with aligned physical sort order."""

from __future__ import annotations

import argparse
from pyspark.sql import SparkSession


def main() -> None:
    parser = argparse.ArgumentParser(description="Load staged Parquet files into Iceberg.")
    parser.add_argument("--staging-dir", required=True, help="Container path to staged Parquet dir.")
    parser.add_argument(
        "--mode",
        choices=["append", "overwrite"],
        default="overwrite",
        help="Write mode for Iceberg tables.",
    )
    args = parser.parse_args()

    spark = SparkSession.builder.appName("bench-iceberg-loader").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    for table in ("dim_pvz", "cargo_movements", "shipment_state"):
        src = f"{args.staging_dir}/{table}"
        df = spark.read.parquet(src)
        if table == "cargo_movements":
            # Align intra-partition Parquet row-group sorting with ClickHouse ORDER BY prefix (sc_id, zone_id, flow_type, event_ts)
            df = df.repartition("event_date").sortWithinPartitions("sc_id", "zone_id", "flow_type", "event_ts")
        elif table == "shipment_state":
            df = df.coalesce(2).sortWithinPartitions("sc_id", "shipment_id")
        else:
            df = df.coalesce(1).sortWithinPartitions("pvz_id")

        writer = df.writeTo(f"iceberg.bench.{table}")
        if args.mode == "overwrite":
            writer.overwritePartitions() if table == "cargo_movements" else writer.replace()
        else:
            writer.append()
        print(f"Loaded iceberg.bench.{table} (physically sorted) from {src}")

    spark.stop()


if __name__ == "__main__":
    main()
