---
name: bauplan-data-pipeline
description: "Creates bauplan data pipeline projects that are fast from the first version, with SQL models as first nodes and Python models after them. Use when starting a new pipeline, defining DAG transformations, writing models, or setting up bauplan project structure from scratch."
allowed-tools:
  - Skill
  - Bash(bauplan:*)
  - Read
  - Write
  - Glob
  - Grep
  - WebFetch(domain:docs.bauplanlabs.com)
---

# Creating a New Bauplan Data Pipeline

This skill guides you through creating a new bauplan data pipeline project from
scratch, including the project configuration and transformation models.

## Performance First

**STOP. Load the `bauplan-performance-optimization` skill now, before reading
the source tables and before writing any file.** Invoke it with the Skill tool,
or read [its SKILL.md](../bauplan-performance-optimization/SKILL.md). This skill
explains how to write a model. That one decides which models to write, in which
language, and what each one stores, and those decisions are not repeated here.

Then follow its section "Writing a new pipeline". There is no exception for easy
cases. **A pipeline made of one SQL file needs it too**: a single query can
still join in a slow way, rewrite a whole table every day, or leave a large
output without partitions, and this skill does not explain how to avoid it. Do
it also for one model added to an existing project, and when the user does not
mention speed.

The first of its rules is that **every source table is read first by a SQL
model**, which joins, cleans and aggregates it before any Python model. This
holds if the user is fine with SQL: see
[Required User Input](#required-user-input).

## CRITICAL: Branch Safety

> **NEVER run pipelines on `main` branch.**
> ALWAYS use a separate data branch for development.

Branch naming convention: `<username>.<branch_name>` (e.g.,
`john.feature-pipeline`). Get your username by running `bauplan info`.

## Environment Setup

Before writing pipeline code, check whether the project uses `uv` (look for
`pyproject.toml` or `uv.lock`). If so, use `uv run` to execute commands and
`uv add` to install packages. Otherwise, use `pip install`.

Ensure the environment has a typed SDK build (0.3.0+). Typed declarations are
only available with SDK 0.3.0+: older versions are *not* compatible. Use that
same environment for all CLI commands and verify connectivity with
`bauplan info`. Models declare their own runtime dependencies via
`@bauplan.python('3.13', pip={...})`; annotation imports require `pyarrow`
locally too.

## Table References

- Source tables must already exist in the Bauplan before building a pipeline.
- Verify source tables exist and understand their schema before writing any
  code.
- Always use fully-qualified names: `<namespace>.<table_name>` (e.g.,
  `bauplan.taxi_fhvhv`).
- Default namespace: `bauplan`.

## Required User Input

Before writing a pipeline, you MUST gather the following from the user:

1. **Pipeline purpose** (required): What transformations should the DAG perform?
   What is the business logic or goal?
2. **Source tables** (required): Which tables should be used as inputs? Verify
   they exist with `bauplan table get <namespace>.<table_name>`.
3. **Output tables** (required): Which tables should be materialized as final
   outputs?
4. **Materialization strategy** (optional, default: `REPLACE`): What must each
   output table contain after a run? See
   [Materialization Strategies](#materialization-strategies).
5. **SQL or Python only** (required): Is the user fine with SQL models as first
   nodes? Ask it together with the other questions, and say that SQL is the
   recommended choice because it reads and reduces large tables faster. Do not
   ask if they have already said it, or if the project already has SQL models.
   - **Yes**, or no way to ask: use SQL first nodes, and say so in the summary.
   - **No**: write every model in Python with Polars. Tell the user once, in one
     sentence, which models would be faster in SQL. Do not insist, and do not
     add SQL files anyway.
6. **Documentation** (optional, default: ask): Should table and column
   documentation be added to the schema classes? Follow the
   **`bauplan-data-semantics`** skill for details.

**If any required item is missing, ask the user before writing any code.**

## Pipelines

A bauplan pipeline is a DAG of functions (models). Key concepts:

- **Models**: SQL queries or Python functions that transform data.
- **Source Tables**: Existing tables: the entry points to your DAG.
- **Inputs**: A SQL Model reads the Source Tables in its query. A Python Model
  takes multiple tables via `Annotated[pa.Table, bauplan.Model(...)]`
  parameters, either from the outputs of previous Models or as Source Tables.
- **Outputs**: Each Model produces exactly one table. The output name is the
  function name (`def clean_trips()` → `clean_trips`) or the name of the SQL
  file, unless the decorator sets another one:
  `@bauplan.model(name='analytics.clean_trips')` also chooses the namespace,
  which must already exist on the branch.
- **Topology**: Implicitly defined by input references — Bauplan determines the
  execution order.
- **Expectations**: Data quality functions that take tables as input and return
  a boolean. Generated by the `bauplan-data-quality-checks` skill — do not write
  expectations directly in this skill.

### Example DAG

```text
[taxi_fhvhv] ──┐
               ├──→ [borough_days] ──→ [borough_trends]
[taxi_zones] ──┘       (SQL)               (Python)
```

- `taxi_fhvhv` and `taxi_zones` are Source Tables (already in the catalog)
- `borough_days` is a SQL Model: it joins the two tables and aggregates hundreds
  of millions of trips into one row per borough and day
- `borough_trends` is a Python Model: it receives a few thousand rows and
  applies the logic that SQL cannot express

## SQL Models

**Start every branch of the DAG with a SQL model**, unless the user prefers
Python only. The engine reads the source tables in parallel, and joins and
aggregates them without building the intermediate tables in the memory of a
Python process. Only the reduced result is passed to the Python models, which
then need less time and less memory. The gain grows with the size of the source
tables.

A SQL model is a `.sql` file. The filename is the name of the output table, and
the query defines the inputs:

```sql
-- borough_days.sql
-- bauplan: output_schema = BoroughDays
SELECT
    zones.Borough AS borough,
    CAST(trips.pickup_datetime AS DATE) AS day,
    count(*) AS trips,
    sum(trips.trip_miles) AS miles
FROM bauplan.taxi_fhvhv trips
LEFT JOIN bauplan.taxi_zones zones ON trips.PULocationID = zones.LocationID
WHERE trips.pickup_datetime >= $start_date
    AND trips.pickup_datetime < $end_date
GROUP BY 1, 2
```

The output schema is a class in any Python file at the top level of the project,
such as `models.py` or `schemas.py`. The documentation of the table and of its
columns is written there:

```python
import bauplan


class BoroughDays(bauplan.TableSchema):
    """Trips and miles per borough and day."""

    borough: bauplan.String | None
    day: bauplan.Date32 | None
    trips: bauplan.Int64 | None
    miles: bauplan.Float64 | None
```

The output is not materialized by default. Add
`-- bauplan: materialization_strategy = REPLACE` if something reads it after the
run, and `-- bauplan: partitioned_by = month(day)` to partition it.

**Put as much as possible in this first query.** Cleaning, casts, joins,
deduplication, window functions and aggregations of source tables can all go in
one SQL model, one CTE per step. Stop where the logic walks rows in order,
carries state from one period to the next, calls a Python library, or is needed
by several outputs at different grains.

**Limitations:**

- A SQL model reads catalog tables only, never the output of another model of
  the same run. This is why SQL comes first: later steps are Python models.
- `OVERWRITE_PARTITIONS` does not work, because the `overwrite_filter` header is
  ignored. The dry run passes and the full run fails. If the final table is
  written by window, aggregate in a SQL model that is not materialized, and
  write its result from a short Python model.
- `UNION` must be inside a CTE, and window functions need an explicit `CAST`.
  See `sql.md` in the `bauplan-performance-optimization` skill.

## Python Models

Use Python models for the steps after the SQL ones: logic that walks rows in
order, carries state between periods or calls a Python library, and any step
that reads the output of another model. They are Python functions registered
with decorators.

### Base Python Model

```python
from typing import Annotated

import bauplan
import pyarrow as pa


class TripColumns(bauplan.TableSchema):
    """Trip fields needed to filter positive mileage."""

    pickup_datetime: bauplan.TimestampMicro | None
    PULocationID: bauplan.Int64 | None
    trip_miles: bauplan.Float64 | None


class CleanTripsSchema(bauplan.TableSchema):
    """Trips with positive mileage."""

    pickup_datetime: bauplan.TimestampMicro | None
    PULocationID: bauplan.Int64 | None
    trip_miles: bauplan.Float64 | None


@bauplan.model(
    # persist output as an Iceberg table; omit for intermediate models
    materialization_strategy="REPLACE"
)
# specify Python version and dependencies; prefer Polars or DuckDB over Pandas
@bauplan.python("3.13", pip={"polars": "2.2.0"})
def clean_trips(
    # Projection and filtering restrict the data read before the function runs
    data: Annotated[
        pa.Table,
        bauplan.Model(
            "trips", projection_schema=TripColumns, filter="trip_miles > 0"
        ),
    ],
) -> Annotated[pa.Table, CleanTripsSchema]:
    """
    Filters trips to include only those with positive mileage.

    | pickup_datetime     | PULocationID | trip_miles |
    |---------------------|--------------|------------|
    | 2022-12-01 08:00:00 | 123          | 5.2        |
    """
    # Import processing dependencies inside the function for its model environment
    import polars as pl

    df = pl.DataFrame(data)
    df = df.filter(pl.col("trip_miles") > 0.0)
    return df.to_arrow()
```

### Python Model with Multiple Inputs

Models can take multiple tables as input — add more `bauplan.Model()`
parameters. See [examples.md](examples.md#python-model-with-multiple-inputs) for
complete examples.

### Best Practices

The skill `bauplan-performance-optimization`, already loaded in
[Performance First](#performance-first), decides the structure, the
materialization and the partitioning.

#### Output Columns Validation

Declare model outputs with `-> Annotated[pa.Table, OutputSchema]`, where
`OutputSchema` inherits directly from `bauplan.TableSchema`. The return
annotation is mandatory and must take this exact form: a bare `-> pa.Table` and
a missing annotation are both rejected at parse time. The contract is exhaustive
and enforced on every run with no flag to opt in: the returned table must carry
exactly the declared columns, so an extra column fails the run with
`ModelOutputContractError` just as a missing one does. The `columns` keyword is
no longer accepted by `@bauplan.model()`, it only worked for SDK versions <
0.3.0. Inspect source column types with `bauplan table get <namespace>.<table>`
and derive output types from the transformation; ask when a type cannot be
determined. Give schema classes descriptive docstrings and names unique across
project files. Use `Annotated[FieldType, bauplan.TableField(doc=...)]` when a
column needs documentation, and `lineage=` when it should point at a field of
another schema class in the same file. Use `name=` (0.3.3+) when the column name
is not a valid Python identifier:
`trip_miles: Annotated[bauplan.Float64 | None, bauplan.TableField(name="trip miles")]`.
A `lineage=` pointing at such a field uses its attribute name, not its column
name: `lineage=OtherSchema['trip_miles']`. Those three are the only `TableField`
parameters: anything else fails at parse time with
`Unexpected TableField parameter: <name>`.

Use the field type mapping as below:

| SDK type | Arrow type | Iceberg type (catalog) |
|---|---|---|
| Bool | bool | boolean |
| Int32 | int32 | int |
| Int64 | int64 | long |
| Float64 | float64 | double |
| String | large_string | string |
| Date32 | date32 (days) | date |
| Date64 | date64 (milliseconds) | none: a materialized model with this type fails, use `Date32` |
| TimestampMicro | timestamp('us') | timestamp |
| TimestampNano | timestamp('ns') | timestamp_ns (Iceberg v3 only) |
| TimestampMicroUTC | timestamp('us', tz='UTC') | timestamptz |
| TimestampNanoUTC | timestamp('ns', tz='UTC') | timestamptz_ns (Iceberg v3 only) |
| Binary | large_binary | binary |
| Any | passthrough, whatever the artifact carries | any type, not validated |

Return an actual `pa.Table`.

Nullability is part of the type, not a parameter: a bare `bauplan.Int64`
declares a **required** column, `bauplan.Int64 | None` an optional one. In an
`Annotated` field the union goes on the data type, as
`Annotated[bauplan.Int64 | None, bauplan.TableField(doc=...)]`; wrapping the
whole annotation is rejected.

The two positions are decided differently. A projection schema must mirror the
source: an optional source column cannot satisfy a required field, so read the
`NULLABLE` column of `bauplan table get` and use `| None` for every column it
marks nullable. An output schema is your declaration about the data the model
produces: it is checked by counting actual nulls in the returned table, not by
reading Arrow's nullability flag, and it becomes the written column's
nullability in the catalog. `| None` is the safe default there too; declare an
output column required only when the transformation guarantees no nulls, such as
a count or other aggregate, a `fill_null`, or a column the filter cannot leave
null.

Bauplan widens a column to the declared type when no value can be lost, for
example `Int32` to `Int64` or `TimestampMicro` to `TimestampNano`. It never
narrows: an `int64` column declared `Int32` fails with
`ModelOutputContractError`. Cast unsigned aggregation counts to signed integers,
and cast explicitly wherever the function produces a wider type than the one
declared. Decimal columns and nested list, struct, and map fields have no
supported schema type: annotate them as `bauplan.Any`, the SDK's own passthrough
type and not `typing.Any` (the column still carries its real Arrow type at
runtime, it is just not pinned by the contract), and report the limitation.

Run parameters use plain Python types in annotations, for example
`rate: Annotated[float, bauplan.Parameter("rate")]`, matching the parameter's
`type` in `bauplan_project.yaml`.

#### Docstrings with Output Schema

Every Python model should have a docstring describing the transformation and
showing the output table structure as an ASCII table. If the table is too wide,
show only key columns; if values are too large, truncate them.

This docstring is published metadata, not just a comment: it is written to
Iceberg as the table's `comment`, and each field's `TableField(doc=...)` is
written as that column's doc. `bauplan table get` surfaces
table and column documentation (`properties.comment` and `doc`, respectively).
Table documentation is displayed first, then the table schema is displayed with
an extra column, `DOC`. When a model has no docstring the output schema's
docstring is used instead. Both are passed through `inspect.cleandoc`, so
indentation is normalized and a whitespace-only doc means no documentation at
all. Write them as documentation the reader of the catalog will see. See the
**`bauplan-data-semantics`** skill for more guidelines and details for
documentation to support a semantic layer.

#### I/O Pushdown with `projection_schema` and `filter`

Use `projection_schema` and `filter` in `bauplan.Model()` to restrict the data
read at the storage level. Declare only needed columns and their types in a
projection `TableSchema`. The supported `Model` arguments are `name`,
`projection_schema`, and `filter`.

- `projection_schema`: a `TableSchema` class containing only the fields your
  model needs.
- `filter`: a literal SQL-like string to restrict rows (e.g.,
  `filter="price > 0"`). `$param` interpolation is supported; Python variables
  and f-strings are NOT.

**Note well**: the use of `filter=` on models applies only to tables read
from the catalog; when applied to other models (nodes in the DAG) it results in
an error. Move this filter inside the body of the function.

See [examples.md](examples.md#io-pushdown-with-column-selection-and-filtering)
for a complete guide.

#### Use Polars

Use Polars for data processing inside Python models.

**Do not use Pandas.** Bauplan models receive and return Apache Arrow tables.
Polars operate natively on Arrow with zero-copy reads and multi-threaded
execution.

**Polars** is best for DataFrame-style transformations (filter, join, group_by,
with_columns). Convert with `pl.DataFrame(data)` on input, `result.to_arrow()`
on output. Prefer `pl.DataFrame` over `pl.from_arrow` for type-checking
purposes.

Note: `client.query()` in the SDK returns a PyArrow table directly — no
`.to_arrow()` needed. Inside models, the `data` parameter is also already an
Arrow table. The only place you call `.to_arrow()` is when converting a Polars
DataFrame back to Arrow for the model return value.

## Project Structure

A bauplan project is a folder containing:

```text
my-project/
  bauplan_project.yaml   # Required: project configuration
  models.py              # Python models (one file can contain the entire pipeline)
  expectations.py        # Optional: written by bauplan-data-quality-checks
```

By default, a run ships only the `.py` and `.sql` files at the top level of the
folder. Python code in subfolders is not available to the models. SQL files in
subfolders are, once their folder is listed in the project file under
`include_paths`.

You should *not* scaffold a project manually, but rather
generate one automatically using `bauplan init <PATH> --name <NAME>`.

### `bauplan_project.yaml`

Every project requires this configuration file:

```yaml
project:
  id: <unique-uuid4>
  name: <project_name>    # Descriptive name for the project
```

Generate the ID once and never change it: secrets are encrypted for that ID and
become unreadable under another one.

### Parameters

Use a parameter for any value that changes between runs, such as the dates to
process. Declare it in the project file with a type (`str`, `int`, `float`,
`bool` or `secret`) and either a default or `required: true`. A parameter with
neither reaches the model as `None`. There is no date type: declare dates as
`str` in ISO format.

```yaml
parameters:
  start_date:
    type: str
    default: "2026-09-01"
  top_n:
    type: int
    required: true
```

Use it as `$start_date` in SQL models, in `filter` and in `overwrite_filter`, or
as a function argument, `top_n: Annotated[int, bauplan.Parameter("top_n")]`.
Compare the column directly, `order_date >= $start_date`, because the engine
casts the string to the type of the column. Pass values when the run starts:

```bash
bauplan run --param start_date=2026-09-01 --param top_n=10
```

Never write a secret in the project file or in the code. Ask the user to store
it themselves with
`bauplan parameter set <name> '<value>' --type secret --required`, which
encrypts it.

## Running Pipelines

### Type Checking

The annotations are what make a pipeline checkable without running it, so use
them. Before any `bauplan` command, run the type checker from the project
directory with `uvx ty check`. Model runtime dependencies (polars, duckdb, local
utility modules) live in the remote model environment, so the checker reports
them as unresolved imports. Fix that by adding them to the project's dev
dependencies, `uv add --dev polars`, at the version pinned in
`@bauplan.python(pip={...})`: it only affects the local checker, never what the
model runs with, and it keeps the report clean without suppression comments.
Unresolved `bauplan` symbols are a different matter and always a real error.

### Dry Run

A dry run executes every model and expectation and checks every output contract,
without writing any table. Always dry-run before a full run, and use
`--preview head` to print the first rows of each model.

```bash
bauplan run --dry-run --preview head
```

It does not exercise the write, which means that errors in the write settings,
such as a missing `overwrite_filter` or a type that Iceberg cannot store, appear
only in the full run.

If the dry run fails, read the error output, fix the issue, and dry-run again.
Don't proceed to a full run until the dry run passes.

### Full Run

```bash
bauplan run
```

This executes the pipeline and materializes all models that have a
`materialization_strategy` set. After a successful run, verify the output:

```bash
bauplan table get <namespace>.<output_table>
bauplan query "SELECT * FROM <namespace>.<output_table> LIMIT 5"
```

### Strict Mode

Strict mode is on by default: a failing expectation fails the run. There is no
`--strict` flag to pass. `--no-strict` is a bare flag that disables enforcement
for the whole run; the SDK equivalent is `client.run(..., strict=False)`, and
`strict`, `cache`, and `transaction` all default to `True`.

## Materialization Checklist

After writing models, verify each model has the correct
`materialization_strategy`:

- Intermediate models (not final outputs): **no** `materialization_strategy` →
  `@bauplan.model()`
- Final output tables: a strategy chosen from the table below

### Materialization Strategies

| After a run, the table must contain | Strategy | Watch out for |
|---|---|---|
| Nothing, only other models of this pipeline read it | none (the default) | The table does not exist after the run |
| Exactly the output of this run | `REPLACE` | Rewrites the whole table every time |
| The previous rows, with one window recomputed | `OVERWRITE_PARTITIONS` | Needs `partitioned_by` and an `overwrite_filter` on partition columns only. Not available in SQL models |
| The previous rows plus rows that are new by construction | `APPEND` | A rerun over the same data stores the rows twice |

With `OVERWRITE_PARTITIONS`, give the input the same window as
`overwrite_filter`. Bauplan does not check the returned rows against the filter:
a row outside it is duplicated, and a deleted period that is not recomputed
stays empty. See [examples.md](examples.md) for the code, and the
`bauplan-performance-optimization` skill for late data and for the choice of
partitions.

## Workflow Checklist

- [ ] Step 1: Load the `bauplan-performance-optimization` skill (see
      [Performance First](#performance-first))
- [ ] Step 2: Get username → `bauplan info`
- [ ] Step 3: Checkout main → `bauplan branch checkout main`
- [ ] Step 4: Create dev branch →
      `bauplan branch create <username>.<branch_name>`
- [ ] Step 5: Checkout dev branch →
      `bauplan branch checkout <username>.<branch_name>`
- [ ] Step 6: Verify source tables →
      `bauplan table get <namespace>.<table_name>`
- [ ] Step 7: Create project folder with `bauplan_project.yaml`
- [ ] Step 8: Design the DAG with its section "Writing a new pipeline", and
      tell the user the result
- [ ] Step 9: Write the SQL models that read the source tables, then the Python
      models that need what SQL cannot do. If the user prefers Python only,
      write all of them with Polars
- [ ] Step 10: Add documentation, if requested → invoke the
      `bauplan-data-semantics` skill with the project path. The skill reads
      `models.py` and the source tables' existing documentation, then drafts the
      docstrings and `TableField(doc=)` text to apply.
- [ ] Step 11: Verify materialization (see Materialization Checklist)
- [ ] Step 12: Type check → `uvx ty check`, fix everything it reports
- [ ] Step 13: Dry run → `bauplan run --dry-run --preview head`
- [ ] Step 14: Full run → `bauplan run`
- [ ] Step 15: Verify output → `bauplan table get` + `bauplan query`
- [ ] Step 16: Offer to add data quality checks → invoke the
      `bauplan-data-quality-checks` skill with the project path. The skill reads
      `models.py`, derives checks from how the pipeline uses each table, and
      generates `expectations.py`.
- [ ] Step 17: Review → `bauplan branch diff main`, then give the user the
      branch name and the merge commands. Do not merge. For a pipeline that will
      run on a schedule, tell the user that the code should go through a pull
      request and that the scheduled job then writes the production tables.

## Advanced Examples

See [examples.md](examples.md) for:

- APPEND materialization strategy
- DuckDB queries in Python models
- Data quality expectations
- Multi-stage pipelines

## Reference

When unsure about a method signature, CLI flag, or concept, fetch the relevant
doc page rather than guessing. Pages are markdown and
LLM-friendly.

**Python SDK:** `https://docs.bauplanlabs.com/reference/bauplan.md`
**SDK types:** `https://docs.bauplanlabs.com/reference/bauplan-sdk-types.md`
**Standard expectations:**
`https://docs.bauplanlabs.com/reference/bauplan-standard-expectations.md`

**Relevant concept pages:**

- Semantic annotations: `https://docs.bauplanlabs.com/concepts/semantics.md`
- Models:
  `https://docs.bauplanlabs.com/how-to/build-pipelines/write-a-pipeline.md`
- Pipelines and execution model:
  `https://docs.bauplanlabs.com/concepts/pipelines.md`
- Projects:
  `https://docs.bauplanlabs.com/how-to/build-pipelines/set-up-a-project.md`
- Expectations:
  `https://docs.bauplanlabs.com/how-to/build-pipelines/add-expectations-to-a-pipeline.md`
- Parameters:
  `https://docs.bauplanlabs.com/how-to/build-pipelines/parametrize-a-pipeline.md`

**Full doc index:** `https://docs.bauplanlabs.com/llms.txt`

**CLI:** The `bauplan` CLI is self-documenting:

- `bauplan --help` — lists all available commands
- `bauplan <command> --help` — shows arguments and options for a specific
  command (e.g., `bauplan run --help`, `bauplan table --help`)

**Validating generated Python:** After writing or updating `models.py` or
`expectations.py`, run `uvx ruff check` and `uvx ruff format` to catch syntax
errors and style issues, and `uvx ty check` to catch type errors: these verify
the code compiles and the annotations and SDK calls are well-formed without
executing it.
