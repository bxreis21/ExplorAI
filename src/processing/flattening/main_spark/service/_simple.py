"""Simple field projection for Spark tables."""

from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql import types as T


class _SimpleFlatten:
    """Create flattened Spark expressions while excluding complex lists."""

    def _simple_columns(
        self,
        schema: T.StructType,
        prefix: str = "",
    ) -> list[Column]:
        """Return expressions for scalar, object, and simple-list fields."""
        expressions: list[Column] = []
        for field in schema.fields:
            if field.name.startswith("__"):
                continue
            path = f"{prefix}.{field.name}" if prefix else field.name
            if isinstance(field.dataType, T.StructType):
                expressions.extend(self._simple_columns(field.dataType, path))
            elif self._is_complex_list(field.dataType):
                continue
            else:
                expressions.append(self._column(path).alias(path))
        return expressions

    @staticmethod
    def _is_complex_list(data_type: T.DataType) -> bool:
        """Identify arrays that require an auxiliary table."""
        return isinstance(data_type, T.ArrayType) and isinstance(
            data_type.elementType,
            (T.StructType, T.ArrayType),
        )

    @staticmethod
    def _column(path: str) -> Column:
        """Create a column expression for a nested field path."""
        from pyspark.sql import functions as F

        return F.col(path)
