"""Persistence boundary for flattening outputs."""

from __future__ import annotations

from pathlib import Path

from .model import FlattenOutput


class ParquetRepository:
    """Persist each flattened table as a Parquet file."""

    def __init__(self, output_directory: Path) -> None:
        """Store the directory where output tables will be written."""
        self._output_directory = output_directory

    def save(self, output: FlattenOutput, output_subdirectory: str) -> None:
        """Write catalog, main document, and auxiliary tables."""
        output_directory = self._output_directory / output_subdirectory
        output_directory.mkdir(parents=True, exist_ok=True)
        for existing_file in output_directory.glob("*.parquet"):
            existing_file.unlink()
        output.catalog.to_parquet(
            output_directory / "catalog.parquet",
            index=False,
        )
        for table_name, table in output.tables.items():
            table.to_parquet(
                output_directory / f"{table_name}.parquet",
                index=False,
            )
