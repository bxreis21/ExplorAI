"""Persistence boundary for the JSON profiling catalog."""

from __future__ import annotations

import json
from pathlib import Path

from pyspark.sql import SparkSession

from .model import ProfileOutput


class JsonCatalogRepository:
    """Persist a profile catalog as JSON using Spark's configured filesystem."""

    def __init__(
        self,
        spark: SparkSession,
        output_directory: str | Path,
    ) -> None:
        """Store the Spark session and output directory."""
        self._spark = spark
        self._output_directory = str(output_directory).rstrip("/")

    def save(self, output: ProfileOutput, output_subdirectory: str) -> None:
        """Write the profile catalog as a single-part JSON dataset."""
        output_directory = (
            f"{self._output_directory}/{output_subdirectory}"
        )
        catalog_path = f"{output_directory}/catalog.json"
        spark_context = self._spark.sparkContext
        hadoop_path = spark_context._jvm.org.apache.hadoop.fs.Path(
            catalog_path
        )
        file_system = hadoop_path.getFileSystem(
            spark_context._jsc.hadoopConfiguration()
        )
        if file_system.exists(hadoop_path) and not file_system.delete(
            hadoop_path,
            True,
        ):
            raise OSError(
                f"Could not replace existing catalog at {catalog_path}"
            )

        catalog_json = json.dumps(
            output,
            ensure_ascii=False,
            sort_keys=True,
        )
        spark_context.parallelize([catalog_json], 1).saveAsTextFile(
            catalog_path
        )
