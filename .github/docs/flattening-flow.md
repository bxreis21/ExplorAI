# Flattening Flow

This document describes the current Spark implementation of the flattening
service.

## Index

- [Input preparation](#input-preparation)
- [Spark input](#spark-input)
- [Distributed catalog](#distributed-catalog)
- [Flattening tables](#flattening-tables)
- [Writing Parquet](#writing-parquet)
- [Memory and execution](#memory-and-execution)
- [Limitations](#limitations)

## Input preparation

The local debug runner accepts JSON files containing individual objects,
top-level arrays of objects, or multiple JSON objects in a file. The
preprocessor in `test/preprocess_json.py` converts array and multiline inputs
to compact JSON Lines: one JSON object per line. It uses `ijson` to iterate
over top-level documents rather than loading an entire input file at once.
Each individual document is still materialized while it is encoded.

If all input files are already JSON Lines with one object per non-empty line,
the preprocessor reuses them without rewriting. Empty lines are ignored by
the catalog.

## Spark input

The service receives two DataFrames representing the same prepared JSON Lines
files:

```python
raw_documents = (
    spark.read
    .option("recursiveFileLookup", "true")
    .text(str(prepared_input_path))
)
documents = (
    spark.read
    .option("recursiveFileLookup", "true")
    .json(str(prepared_input_path))
)
output = Flatten(
    FlattenInput(
        documents=documents,
        raw_documents=raw_documents,
    )
).result
```

`raw_documents` preserves each JSON line as text for value-level cataloging.
`documents` is parsed by Spark and is used to construct the flattened tables.
The `FlattenInput` contract is defined in `main/model.py`.

The Databricks runner in `test/debug_databricks/run_flattening.py` accepts a
preprocessed JSON Lines path, reads both DataFrames from it, and distributes
the `main` Python package to workers with `SparkContext.addPyFile`. The local
preprocessor uses local filesystem paths; prepare cloud input as JSON Lines
before invoking the Databricks runner.

## Distributed catalog

`Flatten.result` passes `raw_documents` to `_Catalog` and then passes the
catalog together with the parsed `documents` to `_ComplexFlatten`:

```python
catalog = _Catalog(self._input.raw_documents).result
tables = _ComplexFlatten(
    self._input.documents,
    catalog,
).process()
```

The catalog inspects JSON values rather than relying on Spark's inferred
schema. It records hierarchical paths such as `$.orders[].status`, the parent
path, distinct non-null types, whether a list contains complex values, and the
number of explicit JSON `null` values.

Each RDD operation in `_Catalog.result` has a different role:

```python
summaries = (
    self._raw_documents.rdd
    .mapPartitions(_Catalog._summarize_partition)
    .reduceByKey(_Catalog._merge_summaries)
    .map(_Catalog._catalog_row)
)
```

1. `raw_documents.rdd` exposes the DataFrame's distributed rows as an RDD.
   The rows have a `value` field containing the raw JSON line.
2. `mapPartitions` passes an iterator of rows from one partition to
   `_summarize_partition`. That method parses each JSON object and creates a
   local summary per field path.
3. `reduceByKey` groups `(field_path, summary)` pairs by field path and calls
   `_merge_summaries` to combine summaries from different partitions. Types
   are combined as sets, null counts are summed, and the complex-list flags
   are combined.
4. `map` calls `_catalog_row` once per aggregated pair. It converts each pair
   into the tuple matching the catalog's output schema; it does not aggregate.
5. `createDataFrame(summaries, schema)` wraps those rows in a Spark DataFrame.

The callbacks are passed without calling them directly. Spark supplies their
arguments according to each operation's contract when an action triggers
execution:

```text
mapPartitions: Iterator[Row] -> Iterator[(field_path, summary)]
reduceByKey:   (summary, summary) -> summary
map:           (field_path, summary) -> catalog row tuple
```

The catalog schema contains:

| Column | Meaning |
| --- | --- |
| `field_name` | JSON path for the field |
| `parent_path` | Parent JSON path |
| `types` | Sorted distinct non-null value types |
| `table_name` | Auxiliary table name for a complex list, otherwise null |
| `sibling_columns` | Type-specific column names when multiple non-null types occur |
| `null_count` | Number of explicit JSON `null` values at the path |

Missing fields are not counted as null. Nulls do not appear in `types`.

## Flattening tables

`_ComplexFlatten` creates a root DataFrame with an internal row identifier,
then examines each level's schema for arrays containing objects or nested
arrays. Simple fields become dotted columns in the current table. Complex
arrays are expanded with `posexplode_outer` into child tables that include
the array position and parent row identifier.

The Python queue stores table descriptions and lazy DataFrame transformations,
not collected rows. Creating a child DataFrame defines the next Spark
transformation; Spark processes its rows when an action runs.

The output is a `FlattenOutput` with a catalog DataFrame and a mapping of
table names to Spark DataFrames. The model is defined in `main/model.py`.

## Writing Parquet

`ParquetRepository.save` writes the catalog and each flattened table:

```python
output.catalog.write.mode("overwrite").parquet(
    f"{output_directory}/catalog.parquet"
)

for table_name, table in output.tables.items():
    table.write.mode("overwrite").parquet(
        f"{output_directory}/{table_name}.parquet"
    )
```

These writes are Spark actions: they trigger the lazy transformations and
write distributed Parquet output. Each `.parquet` destination is a directory
containing one or more part files.

## Memory and execution

The driver builds the plan and coordinates tasks. Spark divides input into
partitions and schedules work on executors. The catalog callback processes
one partition at a time and keeps a local summary for each path found there.
`reduceByKey` may shuffle those summaries so matching paths can be combined;
it moves summaries, not the original JSON documents, between partitions.

The catalog scans and parses every JSON line, so it adds a full pass over the
input and CPU work in Python. Its partition-local summaries reduce the amount
of data sent to the aggregation, but each partition's summary still grows with
the number of distinct paths it encounters.

## Limitations

- The catalog observes types from raw JSON, but flattened table values still
  come from Spark's inferred DataFrame schema. A heterogeneous value can
  therefore be coerced or represented differently in the flattened output.
- Typed sibling columns in the catalog describe observed mixed types; the
  flattening stage does not yet use them to preserve each type in separate
  output columns.
- `null_count` counts explicit JSON nulls only, not fields that are missing.
- The local preprocessor streams documents, but a single very large document
  must still be materialized as a Python object.
- Writing multiple output tables can recompute shared upstream transformations
  because the DataFrames are lazy and are not explicitly cached.
