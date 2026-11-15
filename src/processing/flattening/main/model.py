"""Pydantic models for the flattening service contract."""

from __future__ import annotations

from typing import Any

import pandas as pd
from pydantic import BaseModel, ConfigDict, Field


class FlattenInput(BaseModel):
    """Represent the JSON objects received after preprocessing."""

    documents: list[dict[str, Any]] = Field(min_length=1)


class FlattenOutput(BaseModel):
    """Represent catalog metadata and processed Pandas tables."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    catalog: pd.DataFrame
    tables: dict[str, pd.DataFrame]
