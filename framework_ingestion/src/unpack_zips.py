"""Extract the zips waiting for a job's tables, before its pipeline reads the files.

Usage: unpack_zips.py --catalog <catalog> --run-id <job run id> <pipeline_id> [<pipeline_id> ...]

Runs before refresh_pipeline in a generated job whose tables receive zips. Each zip a table's
``zip.glob`` matches in ``<volume>/<zip.folder>/`` is extracted into ``<raw_path>/<grain>/`` and
moved to ``<volume>/_unpacked/<grain>/``, or moved to ``<volume>/_failed/<grain>/`` when it cannot
be taken. Every zip gets a ledger_detail row. When zips failed and none was taken the task fails,
so the pipeline does not run; otherwise reconcile_zips fails the job after the pipeline.
"""

import argparse
import logging

from pyspark.sql import SparkSession

from lakeflow_framework.backfill import load_config
from lakeflow_framework.zip_ingest import unpack_zips

log = logging.getLogger("unpack_zips")

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("pipelines", nargs="+")
    args = parser.parse_args()
    spark = SparkSession.builder.getOrCreate()
    configs = [load_config(spark, args.catalog, pipeline_id) for pipeline_id in args.pipelines]
    outcomes = unpack_zips(spark, args.catalog, configs, run_id=args.run_id)
    log.info("unpack: %d zip row(s) recorded", len(outcomes))
