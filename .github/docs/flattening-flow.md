# Flattening Flow

This document compares the original Pandas implementation with the Spark implementation. Both implementations transform semi-structured documents into a main `document` table and auxiliary tables for complex lists.

## Example input

The examples use two documents:

```json
[
  {
    "customer_id": 1,
    "profile": {
      "name": "Ana",
      "address": {
        "city": "Sao Paulo"
      }
    },
    "orders": [
      {
        "order_id": "A1",
        "items": [
          {"sku": "P1", "quantity": 2},
          {"sku": "P2", "quantity": 1}
        ]
      }
    ]
  },
  {
    "customer_id": 2,
    "profile": {
      "name": "Bruno",
      "address": {
        "city": "Recife"
      }
    },
    "orders": []
  }
]
```

The field `orders` is a complex list because its items are objects. The field `items` is another complex list nested inside `orders`.

## Shared concepts

The two implementations follow the same logical model:

```text
simple fields at the current level -> current table
complex lists at the current level -> auxiliary table
```

The `document` table contains simple fields from the root. Complex list contents are not duplicated into the root table. Relationships are represented by technical identifiers such as `document_row_id` and `parent_row_id`.

## Original flow: Pandas

The original implementation receives a Python list of dictionaries through `FlattenInput`.

### Step 1: receive documents

The input is held in memory as Python objects:

```python
FlattenInput(documents=[document_1, document_2])
```

At this point, all documents are already loaded in the Python process.

### Step 2: build the catalog

`_Catalog` recursively visits every value and records its path and observed types:

```text
$                                  -> object
$.customer_id                      -> int
$.profile                          -> object
$.profile.name                     -> str
$.profile.address                  -> object
$.profile.address.city             -> str
$.orders                           -> list
$.orders[]                         -> object
$.orders[].order_id                -> str
$.orders[].items                   -> list
$.orders[].items[]                 -> object
$.orders[].items[].sku             -> str
$.orders[].items[].quantity        -> int
```

The catalog marks complex lists with table names:

| field_name | table_name |
| --- | --- |
| `$.orders` | `orders` |
| `$.orders[].items` | `orders_items` |

The catalog is materialized as a Pandas DataFrame and later written to `catalog.parquet`.

### Step 3: start the complex processor

`Flatten` creates a path index for the catalog and starts `_ComplexFlatten` with:

```text
values = all documents
path = $
root = true
```

The processor uses the root flag to name the first table `document`.

### Step 4: partition each object

For the first document, `_ComplexFlatten` separates fields into simple and complex values:

```text
simple:
  customer_id
  profile.name
  profile.address.city

complex:
  orders
```

The second document has the same simple fields and an empty `orders` list.

### Step 5: process simple fields

`_SimpleFlatten` flattens nested objects into dotted column names:

| customer_id | profile.name | profile.address.city |
| ---: | --- | --- |
| 1 | Ana | Sao Paulo |
| 2 | Bruno | Recife |

The root technical identifier is added:

| customer_id | profile.name | profile.address.city | document_row_id |
| ---: | --- | --- | --- |
| 1 | Ana | Sao Paulo | document_0000 |
| 2 | Bruno | Recife | document_0001 |

This becomes the `document` table.

### Step 6: recurse into complex lists

For each `orders` item, the processor creates an auxiliary row:

| position | parent_row_id | orders_row_id | order_id |
| ---: | --- | --- | --- |
| 0 | document_0000 | orders_0 | A1 |

The `items` list is complex, so it is sent to another `_ComplexFlatten` call. Its parent is `orders_0`:

| position | parent_row_id | orders_items_row_id | sku | quantity |
| ---: | --- | --- | --- | ---: |
| 0 | orders_0 | orders_0_0 | P1 | 2 |
| 1 | orders_0 | orders_0_1 | P2 | 1 |

The recursion continues until no complex lists remain.

### Step 7: create DataFrames

Rows are accumulated by table name:

```text
table_rows["document"] -> list of root dictionaries
table_rows["orders"] -> list of order dictionaries
table_rows["orders_items"] -> list of item dictionaries
```

Each list is converted into one Pandas DataFrame after traversal:

```text
document
orders
orders_items
```

The result is held in memory as `dict[str, pandas.DataFrame]`.

### Step 8: write Parquet

The repository writes:

```text
catalog.parquet
document.parquet
orders.parquet
orders_items.parquet
```

The complete input, intermediate row lists, and final DataFrames may coexist in memory during processing.

## Spark flow

The Spark implementation receives a Spark DataFrame instead of a Python list:

```python
FlattenInput(documents=documents_dataframe)
```

The DataFrame is distributed across Spark partitions.

The runner invokes the service with:

```python
output = Flatten(FlattenInput(documents=documents)).result
```

Inside `Flatten.result`, the same DataFrame is passed to the catalog and
complex processor:

```python
catalog = _Catalog(self._input.documents).result
tables = _ComplexFlatten(
    self._input.documents,
    catalog,
).process()
```

`_Catalog` receives the input to inspect its schema. `_ComplexFlatten`
receives the input and catalog, and `.process()` returns the table-name to
DataFrame mapping used by `FlattenOutput`.

### Step 1: receive a distributed DataFrame

Conceptually, the input looks like this:

| customer_id | profile | orders |
| ---: | --- | --- |
| 1 | `{name: Ana, address: ...}` | `[{order_id: A1, items: ...}]` |
| 2 | `{name: Bruno, address: ...}` | `[]` |

The rows are not collected into a Python list. A Spark DataFrame is a logical
description of distributed data, not an in-memory copy of all input rows.
Spark keeps the source data in files and reads only the partitions needed by
each task. A task loads a partition into executor memory while it is running.
If an operation needs more memory than is available, Spark can use temporary
disk space for intermediate data, depending on the operation and its
configuration. The driver keeps the execution plan and metadata, not the
complete dataset.

This does not make every individual record safe automatically. One extremely
large JSON record or one extremely large array can still exceed the memory
available to a task.

The Databricks runner receives the session and paths:

```python
def run(
    spark: SparkSession,
    input_path: str,
    output_path: str,
    output_name: str,
) -> None:
```

It passes the input path to Spark's JSON reader:

```python
documents = (
    spark.read
    .option("multiLine", True)
    .json(input_path)
)
```

`spark` is the active `SparkSession`; `.option("multiLine", True)` allows
multi-line JSON; and `.json(input_path)` returns the distributed DataFrame
passed to `FlattenInput(documents=documents)`.

### Step 2: build the structural catalog

`_Catalog` walks the Spark schema rather than visiting every value:

```text
struct
  customer_id: int
  profile: struct
    name: string
    address: struct
      city: string
  orders: array
    element: struct
      order_id: string
      items: array
        element: struct
          sku: string
          quantity: int
```

The resulting catalog is a Spark DataFrame. It identifies:

| field_name | table_name |
| --- | --- |
| `$.orders` | `orders` |
| `$.orders[].items` | `orders_items` |

Unlike the Pandas catalog, this version describes the schema inferred by
Spark. It does not inspect every value to build a complete list of observed
types. For example, if a field is inferred as `string` because most values are
strings, the current catalog records that field as `str`; it does not create
typed sibling columns such as `[str]field` and `[int]field`.

The different value is not intentionally discarded by the catalog. Spark's
JSON reader must choose one physical schema for the column. Depending on the
values and Spark's inference rules, an incompatible value may be coerced to
the chosen type, represented as `null`, or cause a read/schema problem. The
current Spark implementation does not preserve such variations with the
typed-column strategy used by the Pandas implementation. That is a known
compatibility gap.

The catalog is built from the DataFrame schema:

```python
rows: list[dict[str, Any]] = []
self._walk(self._documents.schema, "$", None, rows)
return self._documents.sparkSession.createDataFrame(rows, schema)
```

`_walk` receives the current Spark type, path, parent path, and metadata
list. It recurses through structs and arrays without reading document rows.
`createDataFrame(rows, schema)` receives the metadata rows and an explicit
schema, which avoids inference errors when optional metadata contains only
`None`.

### Step 3: create root identifiers

`_ComplexFlatten` adds an internal row identifier:

```text
__row_id = document_<Spark-generated-id>
```

The identifier is used to connect child rows to their parent rows.

The identifier expression is created with:

```python
root = self._documents.withColumn(
    "__row_id",
    F.concat(F.lit("document_"), F.monotonically_increasing_id()),
)
```

`withColumn` receives the new column name and expression. `lit` creates the
prefix, `monotonically_increasing_id` creates a distributed numeric expression,
and `concat` combines both. This defines the ID lazily; it does not iterate
through rows in Python.

### Step 4: project simple root fields

`_SimpleFlatten` recursively creates Spark column expressions:

```text
customer_id
profile.name
profile.address.city
```

The root table is defined lazily:

| customer_id | profile.name | profile.address.city | document_row_id |
| ---: | --- | --- | --- |
| 1 | Ana | Sao Paulo | document_<id-1> |
| 2 | Bruno | Recife | document_<id-2> |

Here, "defined lazily" means that Spark has only built a logical plan
containing operations such as `select`, nested-field projection, and
identifier creation. It has not yet iterated over the rows or written this
table. No rows are materialized in Python at this point. The plan is evaluated
later when an action, such as `write.parquet(...)`, is called.

`_SimpleFlatten._simple_columns(schema, prefix)` creates these projections.
For a scalar field it calls:

```python
self._column(path).alias(path)
```

`_column(path)` returns `F.col(path)`. Thus,
`F.col("profile.address.city")` selects the nested field and `.alias(path)`
preserves its flattened dotted name. These are Spark expressions, not values
collected into Python. Structs recurse through `_simple_columns`; complex
arrays are left for the next steps because `_is_complex_list(...)` returns
`True`.

### Step 5: find complex lists in the current schema

The processor scans the schema of the current level and finds:

```text
orders: array<struct>
```

It adds this level to a queue:

```text
queue = [orders]
```

The queue contains table descriptions and lazy DataFrame transformations, not
collected rows. A queue entry can be understood as:

```text
table name: orders
source: current level DataFrame
operation: posexplode_outer(orders)
parent identifier: __row_id
```

Creating that entry does not execute the explosion. It only records the next
operation Spark must perform. When the queue removes `orders`, the processor
uses its schema to find `items`, creates another lazy transformation, and
appends `orders_items` to the queue. The Python loop controls the dependency
order between levels, while Spark executes the row-level operations inside
distributed tasks.

The queue is initialized with a level description:

```python
pending: deque[_Level] = deque(
    [_Level("document", "$", root, root=True)]
)
```

`_Level` receives the table name, catalog path, lazy DataFrame, and root
flag. A queue item therefore describes the next operation and its source
plan; it does not contain the rows produced by that operation.

### Step 6: explode the first complex list

The `orders` DataFrame is created with `posexplode_outer`:

```text
parent row             position   item
document_<id-1>        0          {order_id: A1, items: [...]}
document_<id-2>        null       null
```

The resulting `orders` table contains:

```text
position  parent_row_id    orders_row_id             order_id
0         document_<id-1>  document_<id-1>_0         A1
          document_<id-2>  document_<id-2>_null
```

The blank `position` and `order_id` cells represent `null`, not empty
strings. The second row exists because the second document has an empty
`orders` list. `posexplode_outer` preserves the parent row and fills the
child-specific values with `null`.

The text `<id-1>` is only a readable placeholder used in this document. It
must be written inside a fenced code block when showing aligned output:
otherwise Markdown treats the text between angle brackets as an HTML tag and
can hide it. The actual implementation uses a Spark-generated numeric
identifier, so the real value is not literally `<id-1>` and should not be
treated as a stable business identifier.

The child transformation is built by `_child(level, field_path, data_type)`:

```python
exploded = level.frame.select(
    F.col("__row_id").alias("__parent_row_id"),
    F.posexplode_outer(F.col(field_path)).alias(
        "__position",
        "__item",
    ),
)
```

`level.frame` is the current lazy DataFrame and `field_path` is `orders`.
`posexplode_outer` receives the array and emits its position and item. Its
outer behavior preserves a parent row for null or empty arrays. The aliases
name the generated columns.

### Step 7: enqueue the next level

The schema of the `orders` level contains:

```text
items: array<struct>
```

The processor creates a child transformation and appends it to the queue:

```text
queue = [orders_items]
```

The child table is generated by another `posexplode_outer`:

```text
position  parent_row_id            orders_items_row_id        sku  quantity
0         document_<id-1>_0        document_<id-1>_0_0        P1   2
1         document_<id-1>_0        document_<id-1>_0_1        P2   1
```

For struct items, child fields are projected with
`F.col(f"__item.{field.name}").alias(field.name)`. The child relationship
identifier combines the parent and position:

```python
F.concat_ws(
    "_",
    F.col("__parent_row_id"),
    F.col("__position"),
)
```

`concat_ws("_", ...)` joins the two expressions with `_`, producing IDs such
as `document_123_0` while preserving the parent-child relationship.

### Step 8: process the level queue

The queue is processed breadth-first:

```text
queue: [document]
queue: [orders]
queue: [orders_items]
queue: []
```

The output dictionary contains lazy Spark DataFrames:

```text
tables["document"]
tables["orders"]
tables["orders_items"]
```

The Python driver stores references to transformations and metadata. It does not store all flattened rows.

The implementation controls this order with:

```python
while pending:
    level = pending.popleft()
    tables[level.table_name] = self._table(level)
    for field_path, data_type in self._complex_fields(level.frame.schema):
        pending.append(self._child(level, field_path, data_type))
```

`popleft()` removes the next level. `_table(level)` creates the current
projection, `_complex_fields(level.frame.schema)` finds arrays in that
schema, and `_child(...)` creates the next lazy DataFrame. The driver keeps
these plans and metadata; executors process rows when an action runs.

### Step 9: write Parquet

The repository triggers Spark actions only when writing:

```text
catalog.write.mode("overwrite").parquet(...)
document.write.mode("overwrite").parquet(...)
orders.write.mode("overwrite").parquet(...)
orders_items.write.mode("overwrite").parquet(...)
```

Spark executes the transformations in partitions and can spill intermediate data to disk when configured to do so.

The repository triggers that action with:

```python
output.catalog.write.mode("overwrite").parquet(
    f"{output_directory}/catalog.parquet"
)

for table_name, table in output.tables.items():
    table.write.mode("overwrite").parquet(
        f"{output_directory}/{table_name}.parquet"
    )
```

`.write` creates a `DataFrameWriter`, `.mode("overwrite")` sets the
replacement policy, and `.parquet(path)` passes the destination and starts
execution. Spark writes distributed Parquet datasets, so each output is a
directory containing `part-*` files.

## Main difference

The Pandas flow is value-driven and eager:

```text
Python objects
  -> recursive Python calls
  -> lists of dictionaries
  -> Pandas DataFrames
  -> Parquet
```

The Spark flow is schema- and transformation-driven:

```text
Spark DataFrame
  -> schema catalog
  -> lazy projections
  -> lazy list explosions
  -> level queue
  -> distributed Parquet writes
```

The Spark version changes the execution model because recursive Python loops and accumulated dictionaries would move the large part of the work back to the driver. Spark-native expressions allow the work to remain distributed.

## Memory behavior

### Pandas

The main memory consumers are:

1. the original list of documents;
2. accumulated dictionaries for every output table;
3. the final Pandas DataFrames;
4. temporary objects created during recursive processing.

This makes the current implementation appropriate for moderate datasets, but unsuitable for loading a full terabyte into one Python process.

### Spark

The main memory consumers are distributed among executors:

1. the current input partitions;
2. shuffle and `explode` intermediates;
3. executor-side Parquet buffers;
4. the driver-side plan and metadata.

Spark does not automatically make a single oversized JSON record safe. A document containing an extremely large array can still create a large partition or task. Partition sizing, executor memory, shuffle configuration, and handling for unusually large records remain operational concerns.

## Important limitations of the current Spark version

The Spark implementation is the first native execution model, not yet a complete behavioral replacement for the Pandas implementation:

- The catalog uses the Spark schema and does not yet merge value-level mixed types.
- Typed sibling columns such as `[int]year` and `[str]year` are not yet generated.
- The current Spark implementation assumes fields can be addressed as Spark columns without special escaping.
- Table naming and nested-list paths should be compared against the Pandas output for additional irregular schemas.
- Each output table is lazy, but writing multiple tables can recompute shared upstream transformations unless intermediate results are explicitly materialized or persisted.

These limitations should be resolved before treating both implementations as interchangeable.

