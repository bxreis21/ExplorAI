"""Run the Spark flattening service as a Databricks job or notebook."""

from __future__ import annotations

import argparse
from pathlib import Path
import sys

from pyspark.sql import SparkSession

SERVICE_DIRECTORY = Path(__file__).parents[2]
sys.path.insert(0, str(SERVICE_DIRECTORY))

from main_spark.model import FlattenInput
from main_spark.repository import ParquetRepository
from main_spark.service import Flatten


def parse_arguments() -> argparse.Namespace:
    """Parse cloud input and output paths."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--input-path", required=True)
    parser.add_argument("--output-path", required=True)
    parser.add_argument("--output-name", default="flattened")
    return parser.parse_args()


def get_spark_session() -> SparkSession:
    """Return the Spark session already managed by Databricks."""
    spark = SparkSession.getActiveSession()
    if spark is None:
        raise RuntimeError(
            "No active SparkSession found. Run this module on Databricks."
        )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def run(
    spark: SparkSession,
    input_path: str,
    output_path: str,
    output_name: str,
) -> None:
    """Read, flatten, and write one Databricks input dataset."""
    documents = (
        spark.read
        .option("multiLine", True)
        .json(input_path)
    )
    output = Flatten(FlattenInput(documents=documents)).result
    ParquetRepository(output_path).save(output, output_name)
    print(
        f"Saved {len(output.tables) + 1} tables and catalog to "
        f"{output_path}/{output_name}"
    )


def main() -> None:
    """Run the Databricks Spark flattening flow."""
    arguments = parse_arguments()
    run(
        get_spark_session(),
        arguments.input_path,
        arguments.output_path,
        arguments.output_name,
    )


if __name__ == "__main__":
    main()
