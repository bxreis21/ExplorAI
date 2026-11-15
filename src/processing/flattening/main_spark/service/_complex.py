"""Level-by-level complex-list processing for Spark."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from ._simple import _SimpleFlatten


@dataclass(frozen=True)
class _Level:
    """Represent one table waiting to be processed."""

    table_name: str
    path: str
    frame: DataFrame
    root: bool = False


class _ComplexFlatten(_SimpleFlatten):
    """Process each tree level as a lazy Spark transformation."""

    def __init__(self, documents: DataFrame, catalog: DataFrame) -> None:
        """Store the documents and schema catalog."""
        self._documents = documents
        self._catalog = catalog

    def _complex_fields(
        self,
        schema: T.StructType,
        prefix: str = "",
    ) -> list[tuple[str, T.ArrayType]]:
        """Find complex arrays at any object depth in the current level."""
        fields: list[tuple[str, T.ArrayType]] = []
        for field in schema.fields:
            if field.name.startswith("__"):
                continue
            path = f"{prefix}.{field.name}" if prefix else field.name
            if isinstance(field.dataType, T.StructType):
                fields.extend(self._complex_fields(field.dataType, path))
            elif self._is_complex_list(field.dataType):
                fields.append((path, field.dataType))
        return fields

    @staticmethod
    def _table_name(path: str) -> str:
        """Create the auxiliary table name for a relative field path."""
        return path.replace("[]", "").replace(".", "_")

    def _child(
        self,
        level: _Level,
        field_path: str,
        data_type: T.ArrayType,
    ) -> _Level:
        """Create a lazy child table using posexplode_outer."""
        exploded = level.frame.select(
            F.col("__row_id").alias("__parent_row_id"),
            F.posexplode_outer(F.col(field_path)).alias("__position", "__item"),
        )
        if isinstance(data_type.elementType, T.StructType):
            child = exploded.select(
                "*",
                *[
                    F.col(f"__item.{field.name}").alias(field.name)
                    for field in data_type.elementType.fields
                ],
            ).drop("__item")
        else:
            child = exploded.withColumn("value", F.col("__item")).drop("__item")
        table_name = self._table_name(field_path)
        child = child.withColumn(
            "__row_id",
            F.concat_ws(
                "_",
                F.col("__parent_row_id"),
                F.col("__position"),
            ),
        )
        return _Level(table_name, f"{level.path}.{field_path}[]", child)

    def _table(self, level: _Level) -> DataFrame:
        """Project one level into its output table."""
        expressions = self._simple_columns(level.frame.schema)
        if level.root:
            expressions.insert(0, F.col("__row_id").alias("document_row_id"))
        else:
            expressions[0:0] = [
                F.col("__position").alias("position"),
                F.col("__parent_row_id").alias("parent_row_id"),
                F.col("__row_id").alias(f"{level.table_name}_row_id"),
            ]
        return level.frame.select(*expressions)

    def process(self) -> dict[str, DataFrame]:
        """Process all levels without collecting rows on the driver."""
        root = self._documents.withColumn(
            "__row_id",
            F.concat(F.lit("document_"), F.monotonically_increasing_id()),
        )
        pending: deque[_Level] = deque(
            [_Level("document", "$", root, root=True)]
        )
        tables: dict[str, DataFrame] = {}
        while pending:
            level = pending.popleft()
            tables[level.table_name] = self._table(level)
            for field_path, data_type in self._complex_fields(
                level.frame.schema
            ):
                pending.append(self._child(level, field_path, data_type))
        return tables
