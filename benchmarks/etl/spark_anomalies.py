"""PySpark job executed inside bench-spark for Iceberg mutations and compaction."""

from __future__ import annotations

import argparse
from pyspark.sql import SparkSession


def main() -> None:
    parser = argparse.ArgumentParser(description="Apply Iceberg anomalies or compaction via Spark.")
    parser.add_argument(
        "--action",
        choices=["late_data", "duplicate_batch", "mutations", "compact"],
        required=True,
    )
    parser.add_argument("--staging-file", help="Path to Parquet file for late_data/duplicate_batch.")
    parser.add_argument("--max-shipment-id", type=int, default=500, help="Upper bound of shipment_id to mutate.")
    args = parser.parse_args()

    spark = SparkSession.builder.appName(f"bench-iceberg-{args.action}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    if args.action == "late_data":
        if not args.staging_file:
            raise ValueError("--staging-file is required for late_data")
        df = spark.read.parquet(args.staging_file)
        df.writeTo("iceberg.bench.cargo_movements").append()
        print(f"Appended late_data rows from {args.staging_file} to iceberg.bench.cargo_movements")

    elif args.action == "duplicate_batch":
        if not args.staging_file:
            raise ValueError("--staging-file is required for duplicate_batch")
        df = spark.read.parquet(args.staging_file)
        df.createOrReplaceTempView("dup_batch_src")
        spark.sql("""
            MERGE INTO iceberg.bench.cargo_movements AS t
            USING dup_batch_src AS s
            ON t.event_id = s.event_id AND t.event_date = s.event_date
            WHEN NOT MATCHED THEN INSERT *
        """)
        print(f"Idempotently merged duplicate_batch from {args.staging_file} into iceberg.bench.cargo_movements")

    elif args.action == "mutations":
        limit_id = args.max_shipment_id
        # Retrospective UPDATE (status flip + misrouted flag) on a deterministic slice
        spark.sql(f"""
            UPDATE iceberg.bench.shipment_state
            SET current_status = 'returned',
                is_misrouted = true,
                updated_at = current_timestamp(),
                batch_id = batch_id + 1
            WHERE shipment_id <= {limit_id} AND shipment_id % 5 = 0
        """)
        # Retrospective DELETE of cancelled/test shipments
        spark.sql(f"""
            DELETE FROM iceberg.bench.shipment_state
            WHERE shipment_id <= {limit_id} AND shipment_id % 17 = 0
        """)
        print(f"Applied UPDATE and DELETE mutations on iceberg.bench.shipment_state (id <= {limit_id})")

    elif args.action == "compact":
        spark.sql("CALL iceberg.system.rewrite_data_files(table => 'bench.cargo_movements')")
        spark.sql("CALL iceberg.system.rewrite_data_files(table => 'bench.shipment_state')")
        spark.sql("CALL iceberg.system.expire_snapshots(table => 'bench.cargo_movements', retain_last => 2)")
        print("Iceberg compaction and snapshot expiration completed.")

    spark.stop()


if __name__ == "__main__":
    main()
