"""Flattening orchestration service."""

from __future__ import annotations

import pandas as pd

from ..model import FlattenInput, FlattenOutput
from ._catalog import _Catalog
from ._complex import _ComplexFlatten

import pandas as pd

class Flatten:
    """Catalog input and delegate each value scope to a specialized service."""

    def __init__(self, input_data: FlattenInput) -> None:
        """Store the input that will be processed."""
        self._input = input_data

    @property
    def catalog(self) -> pd.DataFrame:
        """Return the enriched hierarchy catalog."""
        return _Catalog(self._input).result

    @property
    def result(self) -> FlattenOutput:
        """Run cataloging and the initial object/list processing stages."""
        catalog = self.catalog
        catalog_index = {
            row["field_name"]: row
            for row in catalog.to_dict("records")
        }
        tables = _ComplexFlatten(
            values=self._input.documents,
            catalog=catalog,
            path="$",
            root=True,
            catalog_index=catalog_index,
        ).process()
        return FlattenOutput(catalog=catalog, tables=tables)