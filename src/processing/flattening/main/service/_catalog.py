"""Input hierarchy cataloging."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import pandas as pd

from ..model import FlattenInput


class _Catalog:
    """Catalog JSON paths, types, and complex-list table names."""

    def __init__(self, input_data: FlattenInput) -> None:
        """Store the input that will be cataloged."""
        self._input = input_data

    @staticmethod
    def _type_name(value: Any) -> str:
        """Return the catalog type name for one JSON value."""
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

    def _catalog_value(
        self,
        value: Any,
        path: str,
        parent_path: str | None,
        catalog: dict[str, dict[str, Any]],
    ) -> None:
        """Catalog one value and recursively inspect its children."""
        entry = catalog.setdefault(
            path,
            {
                "path": path,
                "parent_path": parent_path,
                "types": set(),
            },
        )
        entry["types"].add(self._type_name(value))

        if isinstance(value, Mapping):
            for field_name, field_value in value.items():
                child_path = f"{path}.{field_name}" if path else field_name
                self._catalog_value(
                    field_value,
                    child_path,
                    path or None,
                    catalog,
                )
        elif isinstance(value, list):
            item_path = f"{path}[]" if path else "[]"
            for item in value:
                self._catalog_value(item, item_path, path or None, catalog)

    @staticmethod
    def _table_name(path: str) -> str:
        """Create a table name from a hierarchical field path."""
        return path.removeprefix("$.").replace("[]", "").replace(".", "_")

    @staticmethod
    def _is_complex_list(types: list[str]) -> bool:
        """Identify lists containing objects or nested lists."""
        return "list" in types and any(
            value_type in types for value_type in ("object", "list")
        )

    @staticmethod
    def _sibling_columns(path: str, types: list[str]) -> list[str]:
        """Create typed sibling names for a mixed field."""
        return [
            f"[{value_type}]{path}"
            for value_type in types
            if value_type != "null"
        ]

    @property
    def result(self) -> pd.DataFrame:
        """Return the hierarchy catalog."""
        catalog: dict[str, dict[str, Any]] = {}
        for document in self._input.documents:
            self._catalog_value(document, "$", None, catalog)

        rows = []
        for entry in sorted(catalog.values(), key=lambda item: item["path"]):
            types = sorted(entry["types"])
            complex_list = self._is_complex_list(types)
            rows.append(
                {
                    "field_name": entry["path"],
                    "parent_path": entry["parent_path"],
                    "types": types,
                    "table_name": (
                        self._table_name(entry["path"])
                        if complex_list
                        else None
                    ),
                    "sibling_columns": (
                        self._sibling_columns(entry["path"], types)
                        if len(types) > 1
                        else []
                    ),
                }
            )

        return pd.DataFrame(
            rows,
            columns=[
                "field_name",
                "parent_path",
                "types",
                "table_name",
                "sibling_columns",
            ],
        )
