# Flattening Service

## Concept
Uses Spark to flatten semi-structured JSON into a root table and auxiliary
tables for complex arrays, with a value-level hierarchy catalog.

## Responsibilities
- Catalog observed JSON paths, non-null types, and explicit null counts.
- Create lazy Spark DataFrames for the root and complex-array tables.
- Persist the catalog and flattened tables as Parquet datasets.

## Input and output contracts
`FlattenInput` in `main/model.py` accepts both the parsed `documents` DataFrame
and the original JSON Lines `raw_documents` DataFrame. `FlattenOutput` returns
the catalog DataFrame and a mapping of table names to Spark DataFrames.

## Notes
Run the local debug entry point at `test/debug/run_flattening.py`. The
Databricks entry point at `test/debug_databricks/run_flattening.py` expects
preprocessed JSON Lines input. See
`../../../.github/docs/flattening-flow.md` for the execution flow and
limitations.
