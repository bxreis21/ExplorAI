"""Simple object flattening."""

from __future__ import annotations
from collections.abc import Mapping
from typing import Any

import pandas as pd


class _SimpleFlatten:
    """Process scalar and object fields supplied by the complex processor."""

    def __init__(
        self,
        value: Mapping[str, Any],
        catalog: pd.DataFrame,
        path: str = "$",
        catalog_index: dict[str, dict[str, Any]] | None = None,
    ) -> None:
        """Store one mapping root and the shared catalog."""
        self._value = value
        self._catalog = catalog
        self._catalog_index = catalog_index or {
            row["field_name"]: row
            for row in catalog.to_dict("records")
        }
        self._path = path

    def _flatten_object(
        self,
        value: Mapping[str, Any],
        prefix: str,
    ) -> dict[str, Any]:
        """Flatten scalar and object fields while excluding complex lists."""
        row: dict[str, Any] = {}
        for field_name, field_value in value.items():
            field_path = f"{prefix}.{field_name}"
            if isinstance(field_value, Mapping):
                row.update(self._flatten_object(field_value, field_path))
            else:
                row[field_path.removeprefix("$.")] = field_value
        return row

    @staticmethod
    def _type_name(value: Any) -> str:
        """Return the output type label for one value."""
        if value is None:
            return "null"
        if isinstance(value, bool):
            return "bool"
        if isinstance(value, int):
            return "int"
        if isinstance(value, float):
            return "float"
        if isinstance(value, str):
            return "str"
        if isinstance(value, Mapping):
            return "object"
        if isinstance(value, list):
            return "list"
        return type(value).__name__

    @classmethod
    def _split_mixed_columns(cls, table: pd.DataFrame) -> pd.DataFrame:
        """Split mixed columns into typed sibling columns."""
        result = table.copy()
        for column_name in list(result.columns):
            types = {
                cls._type_name(value)
                for value in result[column_name].dropna()
            }
            if len(types) < 2:
                continue
            original_values = table[column_name]
            result = result.drop(columns=column_name)
            for value_type in sorted(types):
                result[f"[{value_type}]{column_name}"] = [
                    value if cls._type_name(value) == value_type else None
                    for value in original_values
                ]
        return result

    def process(self) -> dict[str, Any]:
        """Process the simple fields supplied for this root."""
        return self._flatten_object(self._value, self._path)
