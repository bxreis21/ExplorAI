"""Spark implementation of the flattening service."""

from .model import FlattenInput, FlattenOutput
from .service import Flatten

__all__ = ["Flatten", "FlattenInput", "FlattenOutput"]
