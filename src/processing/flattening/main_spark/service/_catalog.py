"""Schema cataloging for Spark documents."""

from __future__ import annotations

from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import types as T


class _Catalog:
    """Build the hierarchy catalog without collecting document data."""

    def __init__(self, documents: DataFrame) -> None:
        """Store the input DataFrame."""
        self._documents = documents

    @staticmethod
    def _type_name(data_type: T.DataType) -> str:
        """Return the catalog name for a Spark data type."""
        if isinstance(data_type, T.StructType):
            return "object"
        if isinstance(data_type, T.ArrayType):
            return "list"
        if isinstance(data_type, T.StringType):
            return "str"
        if isinstance(data_type, T.BooleanType):
            return "bool"
        if isinstance(data_type, (T.IntegerType, T.LongType)):
            return "int"
        if isinstance(
            data_type,
            (T.FloatType, T.DoubleType, T.DecimalType),
        ):
            return "float"
        return data_type.simpleString()

    @staticmethod
    def _table_name(path: str) -> str:
        """Create a stable table name from a field path."""
        return path.removeprefix("$.").replace("[]", "").replace(".", "_")

    def _walk(
        self,
        data_type: T.DataType,
        path: str,
        parent_path: str | None,
        rows: list[dict[str, Any]],
    ) -> None:
        """Append one schema node and recursively visit its children."""
        type_name = self._type_name(data_type)
        complex_list = isinstance(data_type, T.ArrayType) and isinstance(
            data_type.elementType,
            (T.StructType, T.ArrayType),
        )
        rows.append(
            {
                "field_name": path,
                "parent_path": parent_path,
                "types": [type_name],
                "table_name": self._table_name(path) if complex_list else None,
                "sibling_columns": [],
            }
        )
        if isinstance(data_type, T.StructType):
            for field in data_type.fields:
                self._walk(
                    field.dataType,
                    f"{path}.{field.name}",
                    path,
                    rows,
                )
        elif isinstance(data_type, T.ArrayType):
            self._walk(data_type.elementType, f"{path}[]", path, rows)

    @property
    def result(self) -> DataFrame:
        """Return the catalog as a Spark DataFrame."""
        rows: list[dict[str, Any]] = []
        self._walk(self._documents.schema, "$", None, rows)
        schema = T.StructType(
            [
                T.StructField("field_name", T.StringType(), False),
                T.StructField("parent_path", T.StringType(), True),
                T.StructField(
                    "types",
                    T.ArrayType(T.StringType(), containsNull=False),
                    False,
                ),
                T.StructField("table_name", T.StringType(), True),
                T.StructField(
                    "sibling_columns",
                    T.ArrayType(T.StringType(), containsNull=False),
                    False,
                ),
            ]
        )
        return self._documents.sparkSession.createDataFrame(rows, schema)
