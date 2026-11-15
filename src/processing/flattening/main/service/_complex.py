"""Complex-list flattening."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import pandas as pd

from ._simple import _SimpleFlatten


class _ComplexFlatten(_SimpleFlatten):
    """Separate simple fields and recursively process complex lists."""

    def __init__(
        self,
        values: list[Any],
        catalog: pd.DataFrame,
        path: str,
        root: bool = False,
        parent_row_id: str | None = None,
        catalog_index: dict[str, dict[str, Any]] | None = None,
    ) -> None:
        """Store one list or the document collection as a processing root."""
        super().__init__({}, catalog, path, catalog_index)
        self._values = values
        self._root = root
        self._parent_row_id = parent_row_id

    def _catalog_row(self, field_path: str) -> dict[str, Any] | None:
        """Find metadata for one field path using the path index."""
        return self._catalog_index.get(field_path)

    def _is_complex_list(self, field_path: str, value: Any) -> bool:
        """Check whether a field is a cataloged complex list."""
        row = self._catalog_row(field_path)
        return (
            isinstance(value, list)
            and row is not None
            and isinstance(row["table_name"], str)
        )

    def _partition(
        self,
        value: Mapping[str, Any],
        prefix: str,
    ) -> tuple[dict[str, Any], list[tuple[str, list[Any]]]]:
        """Separate simple fields from complex-list fields."""
        simple_fields: dict[str, Any] = {}
        complex_fields: list[tuple[str, list[Any]]] = []
        for field_name, field_value in value.items():
            field_path = f"{prefix}.{field_name}"
            if self._is_complex_list(field_path, field_value):
                complex_fields.append((field_path, field_value))
            elif isinstance(field_value, Mapping):
                simple_nested, complex_nested = self._partition(
                    field_value,
                    field_path,
                )
                simple_fields[field_name] = simple_nested
                complex_fields.extend(complex_nested)
            else:
                simple_fields[field_name] = field_value
        return simple_fields, complex_fields

    def _table_name(self) -> str:
        """Return the table name for this processing root."""
        if self._root:
            return "document"
        row = self._catalog_row(self._path)
        if row is None or not isinstance(row["table_name"], str):
            raise ValueError(f"No table name found for complex path {self._path}")
        return row["table_name"]

    def _item_path(self) -> str:
        """Return the catalog path used by one item."""
        return "$" if self._root else f"{self._path}[]"

    def _process_into(
        self,
        table_rows: dict[str, list[dict[str, Any]]],
    ) -> None:
        """Accumulate rows and recurse without creating intermediate tables."""
        rows: list[dict[str, Any]] = []
        table_name = self._table_name()

        for position, item in enumerate(self._values):
            item_value = item if isinstance(item, Mapping) else {"value": item}
            item_path = self._item_path()
            simple_fields, complex_fields = self._partition(
                item_value,
                item_path,
            )
            row = _SimpleFlatten(
                simple_fields,
                self._catalog,
                item_path,
                self._catalog_index,
            ).process()
            row_id = f"{table_name}_{position}"
            if self._root:
                row["document_row_id"] = f"document_{position:04d}"
            else:
                row["position"] = position
                row["parent_row_id"] = self._parent_row_id
                row[f"{table_name}_row_id"] = row_id
            rows.append(row)

            for child_path, child_values in complex_fields:
                _ComplexFlatten(
                    child_values,
                    self._catalog,
                    child_path,
                    root=False,
                    parent_row_id=row_id,
                    catalog_index=self._catalog_index,
                )._process_into(table_rows)

        table_rows.setdefault(table_name, []).extend(rows)

    def process(self) -> dict[str, pd.DataFrame]:
        """Process all roots and create each output table once."""
        table_rows: dict[str, list[dict[str, Any]]] = {}
        self._process_into(table_rows)
        return {
            name: self._split_mixed_columns(pd.DataFrame(rows))
            for name, rows in table_rows.items()
        }
