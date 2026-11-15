"""Spark Parquet persistence boundary."""

from __future__ import annotations

from pathlib import Path

from .model import FlattenOutput


class ParquetRepository:
    """Persist Spark tables directly to Parquet."""

    def __init__(self, output_directory: str | Path) -> None:
        """Store the output directory."""
        self._output_directory = str(output_directory).rstrip("/")

    def save(self, output: FlattenOutput, output_subdirectory: str) -> None:
        """Write catalog and all flattened tables using Spark."""
        output_directory = (
            f"{self._output_directory}/{output_subdirectory}"
        )
        output.catalog.write.mode("overwrite").parquet(
            f"{output_directory}/catalog.parquet"
        )
        for table_name, table in output.tables.items():
            table.write.mode("overwrite").parquet(
                f"{output_directory}/{table_name}.parquet"
            )
