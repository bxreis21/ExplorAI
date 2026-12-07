"""Run the Spark JSON profiling job in a Databricks notebook or job."""

from __future__ import annotations

import argparse
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from uuid import uuid4
from zipfile import ZIP_DEFLATED, ZipFile

from pyspark.sql import SparkSession

SERVICE_DIRECTORY = Path(__file__).parents[2]
sys.path.insert(0, str(SERVICE_DIRECTORY))

from main.model import ProfileInput
from main.repository import JsonCatalogRepository
from main.service import Profile


def parse_arguments() -> argparse.Namespace:
    """Parse cloud input and output paths."""
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--input-path",
        required=True,
        help="Path to JSON Lines input (preprocess multiline JSON first)",
    )
    parser.add_argument("--output-path", required=True)
    parser.add_argument("--output-name", default="profiled")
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


def distribute_service_package(
    spark: SparkSession,
    temporary_directory: str | Path,
) -> None:
    """Make the Spark service importable by Python workers."""
    package_directory = SERVICE_DIRECTORY / "main"
    archive_path = (
        Path(temporary_directory) / f"main_{uuid4().hex}.zip"
    )
    with ZipFile(archive_path, "w", ZIP_DEFLATED) as archive:
        for source_file in package_directory.rglob("*.py"):
            archive.write(
                source_file,
                source_file.relative_to(SERVICE_DIRECTORY).as_posix(),
            )
    spark.sparkContext.addPyFile(str(archive_path))


def run(
    spark: SparkSession,
    input_path: str,
    output_path: str,
    output_name: str,
) -> None:
    """Read, profile, and write one Databricks input dataset."""
    with TemporaryDirectory(prefix="explorai-spark-package-") as package_dir:
        distribute_service_package(spark, package_dir)
        raw_documents = spark.read.text(input_path)
        output = Profile(
            ProfileInput(
                raw_documents=raw_documents,
            )
        ).result
        JsonCatalogRepository(spark, output_path).save(output, output_name)
        print(f"Saved profile catalog to {output_path}/{output_name}")


def main() -> None:
    """Run the Databricks Spark profiling flow."""
    arguments = parse_arguments()
    run(
        get_spark_session(),
        arguments.input_path,
        arguments.output_path,
        arguments.output_name,
    )


if __name__ == "__main__":
    main()
