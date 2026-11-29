"""Check every zipped file's recon against what the pipeline read, and fail the job on a mismatch.

Usage: reconcile_zips.py --catalog <catalog> --run-id <job run id> <pipeline_id> [<pipeline_id> ...]

Runs after refresh_pipeline (and park_failed_files) in a generated job whose tables receive zips,
whether they succeeded or not. Each file this run extracted gets a ledger_detail row with its
control count and sum beside the rows read; a zip set to ``block_zip`` with any failed file has all
its files taken out of bronze and quarantine. The task fails when any zip of the run failed,
including one the unpack task already failed.
"""

import argparse
import logging

from pyspark.sql import SparkSession

from lakeflow_framework.backfill import load_config
from lakeflow_framework.zip_ingest import reconcile_zips

log = logging.getLogger("reconcile_zips")

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("pipelines", nargs="+")
    args = parser.parse_args()
    spark = SparkSession.builder.getOrCreate()
    configs = [load_config(spark, args.catalog, pipeline_id) for pipeline_id in args.pipelines]
    written = reconcile_zips(spark, args.catalog, configs, run_id=args.run_id)
    log.info("recon: %d ledger row(s) recorded", len(written))
