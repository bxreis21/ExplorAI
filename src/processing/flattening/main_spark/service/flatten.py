"""Spark flattening orchestration."""

from __future__ import annotations

from ..model import FlattenInput, FlattenOutput
from ._catalog import _Catalog
from ._complex import _ComplexFlatten


class Flatten:
    """Catalog and flatten Spark documents by tree level."""

    def __init__(self, input_data: FlattenInput) -> None:
        """Store the input contract."""
        self._input = input_data

    @property
    def result(self) -> FlattenOutput:
        """Return a lazy catalog and lazily evaluated output tables."""
        catalog = _Catalog(self._input.documents).result
        tables = _ComplexFlatten(
            self._input.documents,
            catalog,
        ).process()
        return FlattenOutput(catalog=catalog, tables=tables)
