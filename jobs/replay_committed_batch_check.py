#!/usr/bin/env python3
"""Exercise the ingestion ledger guard for one already committed file batch."""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession

import shopper_activity as job


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", required=True, help="path to the committed CSV file")
    parser.add_argument("--batch-id", required=True, type=int)
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("replay-committed-batch-check")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        batch_df = spark.read.format("binaryFile").load(args.source)
        job.process_batch(batch_df, args.batch_id)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
