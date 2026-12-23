---
name: bauplan-data-quality-checks
description: "Generates data quality check code for bauplan pipelines and ingestion workflows. Invoked by the bauplan-data-pipeline and bauplan-safe-ingestion skills, or directly by the user. Produces expectations.py for pipelines or validation logic for WAP scripts. Output is always code, never reports."
allowed-tools:
  - Bash(bauplan:*)
  - Read
  - Write
  - Glob
  - Grep
  - WebFetch(domain:docs.bauplanlabs.com)
---

# Data Quality Checks

This skill writes data quality check code. It produces one of two things:

1. **Pipeline expectations** — an `expectations.py` file using
   `@bauplan.expectation()` that runs as part of `bauplan run`.
2. **Ingestion validation** — a `validate_import()` function using the bauplan
   SDK, embedded in a WAP script between `import_data()` and the hand-off.

Output is always working code. Not reports, not profiling summaries, not
markdown.

This skill is invoked by the `bauplan-data-pipeline` and
`bauplan-safe-ingestion` workflow skills when they determine that quality checks
are needed. It can also be invoked directly by the user. Either way, the skill
needs to know three things before it can write code:

1. **What table(s) and branch** — `namespace.table_name` and the ref to validate
   against
2. **What context** — pipeline or ingestion, which determines the code form
3. **What to check** — this comes in one of two forms:
   - **User specifications**: the user states checks directly ("user_id must be
     unique, age must be positive"). Translate to code.
   - **Pipeline code**: a `models.py` exists that consumes the table. Read it,
     derive checks, propose them to the user for confirmation, then write code.

If the skill is invoked without enough information, ask for what's missing. But
ask for specifics — "which columns and what properties?" — not for a general
description of the pipeline's purpose.

## CRITICAL: Branch Safety

> **NEVER run checks or pipelines on `main`.**
> All validation targets a development or import branch.

Branch naming convention: `<username>.<branch_name>`. Get your username with
`bauplan info`.

## Environment Setup

Before writing any Python, check whether the project uses `uv` (look for
`pyproject.toml` or `uv.lock`). If so, use `uv run python` to execute scripts
and `uv add` to install packages. Otherwise, use the system `python` and
`pip install`.

Ensure the Bauplan SDK is installed.

Models declare their own runtime dependencies via
`@bauplan.python('3.13', pip={...})`; annotation imports require `pyarrow`
locally too.

**Do not use pandas.** Bauplan's `client.query()` returns a PyArrow table
directly: no `.to_arrow()` call needed. In pipeline expectations, model inputs
arrive as Arrow tables too. Polars reads Arrow natively with zero-copy
(`pl.DataFrame(table)`).

## Writing Effective Checks

This section is the foundation. It applies to both pipeline expectations and
ingestion validation — the thinking is identical, only the code form differs.

When the user provides explicit specifications, much of this thinking is already
done. Translate their specs to code, using the methodology below to fill in gaps
(e.g., a check the user phrased as a warning: either give it a threshold worth
stopping the run on, or leave it out).

When deriving checks from pipeline code, this methodology is the primary tool.

### Profiling Is Not Testing

**Profiling** is exploratory — you compute statistics to learn what the data
looks like. You don't know the shape yet. Use the `bauplan-explore-data` skill
for this.

**Testing** is confirmatory — you know what the data should look like and you
verify that it does. Every check encodes a specific expectation that can pass or
fail.

The workflow is: profile once to understand the data, form assumptions from what
you learn, then encode those assumptions as tests using this skill. If the user
hasn't profiled the data and can't state what they expect, they're not ready for
this skill yet — point them to `bauplan-explore-data` first.

### Every Check Needs a Reason

For each column you check, state why you're checking it and what you expect. If
you can't state why, drop the check. Each check tests one thing. Ten focused
checks with clear assertions beat a hundred random queries nobody reads.

The anti-pattern: running null counts, uniqueness checks, and range queries on
every column in a table because they exist. This produces numbers, not insights.
Nobody acts on "column X has 3.2% nulls" unless they know whether 3.2% is
acceptable.

### State Assumptions Before Writing Code

Every check encodes a hypothesis. Before writing any expectation or validation
query, state it:

> "I expect **[column]** to be **[property]** because **[consumer/reason]**;
> otherwise **[impact]**."

Examples:

- "I expect `order_id` to have no nulls because the billing pipeline joins on
  it; otherwise every downstream table breaks."
- "I expect `event_time` to be within the last 24 hours because the dashboard
  shows daily metrics; otherwise the dashboard shows stale numbers."
- "I expect `price` to be positive because the revenue model sums it; otherwise
  revenue totals are wrong."

**If you cannot fill in this template for a check, you do not have enough
context to write it.** Ask the user, inspect the schema, or read the downstream
models.

When the user provides specifications directly, the "because" clause may be
implicit. That's fine — they've done the reasoning. But if a spec is phrased as
a warning, decide whether it is worth stopping the run on.

### Deriving Checks from Pipeline Code

When a `models.py` exists, find `bauplan.Model()` inside
`Annotated[pa.Table, ...]` parameters and read each referenced projection and
output `TableSchema`.

- **`projection_schema` fields** → those columns are needed downstream. Check
  completeness on critical ones. If no projection is declared, inspect the body
  to identify columns used.
- **Output schemas and `TableField` metadata** → declared types, nullability
  (`Type | None` for optional, a bare type for required), documentation, and
  lineage describe the contract. Use them alongside the transformation to derive
  value-level checks; a declared type alone does not prove uniqueness or valid
  ranges.
- **`filter` expressions** → the model assumes data matching this condition.
  Check that the assumption holds (e.g., `filter="total > 0"` → check for
  non-positive values).
- **Joins** (multiple `bauplan.Model()` inputs joined on a key) → the join
  column needs uniqueness in the parent table and no nulls in both.
- **Arithmetic in the model body** (divisions, sums, averages) → denominators
  need non-zero checks, aggregated columns need non-null checks.

Example: given this model input, with string identifiers and a double-precision
total confirmed from the source schema:

```python
from typing import Annotated

import bauplan
import pyarrow as pa


class OrderCheckColumns(bauplan.TableSchema):
    """Order fields used by the downstream consumer."""

    order_id: bauplan.String | None
    total: bauplan.Float64 | None
    customer_id: bauplan.String | None


# Input parameter declaration inside the consuming model's signature
data: Annotated[
    pa.Table,
    bauplan.Model(
        "orders", projection_schema=OrderCheckColumns, filter="total > 0"
    ),
]
```

Derive:

- `order_id`: selected column, likely a key → no nulls (FAIL), unique (FAIL)
- `total`: filtered to positive → no nulls (FAIL), all values > 0 (FAIL)
- `customer_id`: selected column → no nulls (FAIL); if joined to a customers
  table → unique in that table

Place each check where a wrong value would start to spread. Data that comes from
outside, such as vendors, partner teams or APIs, is checked on the source table,
before anything is built on it. A transformation is checked on its output,
including intermediate models that are never materialized: an expectation reads
them like any other model.

**Always propose derived checks to the user for confirmation before writing
code.** State each as a plain-language assumption and let the user approve,
modify, or remove.

### Organize Checks by Quality Dimension

Six dimensions, each producing a specific kind of assertion:

**Completeness** — are required values present?

- Null rates on critical columns
- Missing rows or gaps in time series
- Built-in: `expect_column_no_nulls`, `expect_column_some_null`,
  `expect_column_all_null`

**Uniqueness** — are identifiers actually unique?

- Primary key uniqueness
- Duplicate record detection
- Built-in: `expect_column_all_unique`, `expect_column_not_unique`

**Validity** — do values conform to expected format and range?

- Numeric bounds (min, max, mean)
- Allowed values for categorical columns
- Data type conformance through pipeline schema contracts; explicit schema
  checks remain relevant for ingestion
- Built-in: `expect_column_accepted_values`, `expect_column_mean_greater_than`,
  `expect_column_mean_smaller_than`, `expect_column_mean_greater_or_equal_than`,
  `expect_column_mean_smaller_or_equal_than`

**Freshness** — is the data current enough for its purpose?

- Most recent timestamp vs. expected cadence
- Staleness relative to current time or a deadline
- No built-in; write custom checks

**Consistency** — do related values agree?

- Cross-column rules (end_date >= start_date)
- Referential integrity (foreign keys exist in parent table)
- Column derivation rules
- Built-in: `expect_column_equal_concatenation`; custom for most cases

**Volume** — is the amount of data within expected bounds?

- Row count vs. expected range
- Sudden drops or spikes relative to prior loads
- No built-in; write custom checks

Not every table needs all six dimensions. Pick the ones that matter for this
table's consumers.

### Every Check Fails the Run

Strict mode is on by default: a `False` fails the job and nothing is
materialized. Before writing a check, decide whether a failure is worth stopping
the run.

**Worth stopping on**: downstream use is unsafe. Examples: missing primary key,
zero rows, wrong schema, broken join column, negative values in a revenue column
that gets summed. Write it as an expectation.

**Not worth stopping on**: quality is degraded but the output is still safe to
publish. Examples: a slightly higher null rate in a non-critical column, data 2
hours stale against a 24-hour SLA. Tighten the threshold until a breach is worth
stopping on, or leave the check out.

**If you cannot decide, you do not understand the impact yet.** Go back to the
consumer analysis.

### Pin Checks to a Data State

Every check must run against a specific branch and ref. Never check "whatever
main looks like right now."

- In pipelines: `bauplan run` handles this — the run executes against the
  checked-out branch.
- In ingestion: all `client.query()` calls use `ref=branch_name` explicitly.

This ensures checks are reproducible. If a check fails, you can go back to
exactly that data state and investigate.

## Pipeline Expectations

### Where They Live

```text
my-pipeline/
  bauplan_project.yaml
  models.py
  expectations.py        ← quality checks live here
```

Expectations are Python functions in `expectations.py` in the pipeline project
directory, alongside `models.py`.

### How Expectations Work

An expectation is a function decorated with `@bauplan.expectation()` that takes
one or more tables via `Annotated[pa.Table, bauplan.Model(...)]` parameters and
declares `-> bool`.

```python
from typing import Annotated

import bauplan
import pyarrow as pa


class OrderIdCheckColumns(bauplan.TableSchema):
    """Order identifier checked for completeness."""

    order_id: bauplan.String | None


@bauplan.expectation()
@bauplan.python("3.13")
def test_no_null_order_ids(
    data: Annotated[
        pa.Table,
        bauplan.Model("clean_orders", projection_schema=OrderIdCheckColumns),
    ],
) -> bool:
    """order_id must not be null because billing joins on it."""
    from bauplan.standard_expectations import expect_column_no_nulls

    return expect_column_no_nulls(data, "order_id")
```

Key mechanics:

- Read column types from catalog metadata or the producing model's output schema
  before declaring projection fields. Never infer types from names alone. Schema
  classes inherit directly from `TableSchema`, have docstrings, and use names
  unique across project files.
- `Model` accepts only `name`, `projection_schema`, and literal `filter`;
  `$param` templating is supported. Run parameters use
  `Annotated[<Python type>, bauplan.Parameter("name")]`, matching the YAML
  parameter type.
- Expectations run as DAG nodes during `bauplan run`, after the model they
  depend on completes.
- They receive the model's output as an Arrow table — same as a downstream model
  would.
- `True` = pass, `False` = fail. Strict mode is on by default, so a `False`
  fails the run; `--no-strict` (`strict=False` in the SDK) disables it for the
  whole run, not per check.

### Using bauplan.standard_expectations

The built-in library provides vectorized, SIMD-optimized checks.
**Always prefer these over hand-rolled equivalents** — they are faster, more
memory-efficient, and easier to maintain.

Each function takes an Arrow table and returns a boolean:

| Function                                                      | Dimension    | What it checks                        |
|---------------------------------------------------------------|--------------|---------------------------------------|
| `expect_column_no_nulls(table, col)`                          | Completeness | Column has zero null values           |
| `expect_column_some_null(table, col)`                         | Completeness | Column has at least one null          |
| `expect_column_all_null(table, col)`                          | Completeness | Column is entirely null               |
| `expect_column_all_unique(table, col)`                        | Uniqueness   | All values are distinct               |
| `expect_column_not_unique(table, col)`                        | Uniqueness   | Column has at least one duplicate     |
| `expect_column_accepted_values(table, col, values)`           | Validity     | All values are in allowed set         |
| `expect_column_mean_greater_than(table, col, val)`            | Validity     | Mean exceeds threshold                |
| `expect_column_mean_smaller_than(table, col, val)`            | Validity     | Mean below threshold                  |
| `expect_column_mean_greater_or_equal_than(table, col, val)`   | Validity     | Mean >= threshold                     |
| `expect_column_mean_smaller_or_equal_than(table, col, val)`   | Validity     | Mean <= threshold                     |
| `expect_column_equal_concatenation(table, target, cols, sep)` | Consistency  | Column equals concatenation of others |

`bauplan` is available both locally and in the model environment, so these
imports work inside the function body, as here, and at the top of the file.
Third-party packages such as Polars must be imported inside the function:

```python
class EventTypeCheckColumns(bauplan.TableSchema):
    """Event category checked against accepted values."""

    event_type: bauplan.String | None


@bauplan.expectation()
@bauplan.python("3.13")
def test_valid_event_types(
    data: Annotated[
        pa.Table,
        bauplan.Model("staging", projection_schema=EventTypeCheckColumns),
    ],
) -> bool:
    """event_type must be known because downstream filters depend on it."""
    from bauplan.standard_expectations import expect_column_accepted_values

    return expect_column_accepted_values(
        data, "event_type", ["view", "cart", "purchase", "remove"]
    )
```

### Writing Custom Expectations

For checks not covered by the built-in library — freshness, volume, cross-column
logic, referential integrity — write custom expectations using the Arrow table
directly or with Polars/DuckDB.

**Fail with a message.** Count what breaks the rule and `assert` on it, then
`return True`. The message appears in `bauplan job logs <job_id>`, whereas a
bare `False` says only that the check failed.

**Decide what a null means.** Comparing a null gives a null, and a Polars
`filter` drops that row, hence a rule on two columns silently passes the rows
where either is null. State in the docstring whether they pass or fail. An
aggregate over an empty or all-null column is `None`, and comparing it in Python
raises a `TypeError` instead of a readable failure.

**Freshness check:**

```python
class SummaryDateCheckColumns(bauplan.TableSchema):
    """Summary timestamp checked for freshness."""

    date: bauplan.TimestampMicro | None


@bauplan.expectation()
@bauplan.python("3.13", pip={"polars": "2.0.0"})
def test_data_freshness(
    data: Annotated[
        pa.Table,
        bauplan.Model(
            "daily_summary", projection_schema=SummaryDateCheckColumns
        ),
    ],
) -> bool:
    """Most recent date must be within 2 days for the daily dashboard."""
    import polars as pl
    from datetime import datetime, timedelta

    df = pl.DataFrame(data)
    max_date = df.select(pl.col("date").max()).item()
    threshold = datetime.now() - timedelta(days=2)

    # An empty or all-null column has no maximum
    assert max_date is not None, "daily_summary has no dated rows"
    assert max_date >= threshold, (
        f"latest date is {max_date}, older than {threshold}"
    )
    return True
```

**Volume check:**

```python
@bauplan.expectation()
@bauplan.python("3.13")
def test_minimum_row_count(
    data: Annotated[pa.Table, bauplan.Model("staging")],
) -> bool:
    """Table must have at least 1000 rows to meet the expected source volume."""
    row_count = data.num_rows
    assert row_count >= 1000, f"{row_count} rows, expected at least 1000"
    return True
```

**Cross-column consistency:**

```python
class TripTimeCheckColumns(bauplan.TableSchema):
    """Trip timestamps checked for chronological consistency."""

    pickup_datetime: bauplan.TimestampMicro | None
    dropoff_datetime: bauplan.TimestampMicro | None


@bauplan.expectation()
@bauplan.python("3.13", pip={"polars": "2.0.0"})
def test_dates_ordered(
    data: Annotated[
        pa.Table, bauplan.Model("trips", projection_schema=TripTimeCheckColumns)
    ],
) -> bool:
    """dropoff must not be before pickup. Rows with a null timestamp pass."""
    import polars as pl

    df = pl.DataFrame(data)
    violations = df.filter(
        pl.col("dropoff_datetime") < pl.col("pickup_datetime")
    )
    assert violations.height == 0, (
        f"{violations.height} trips end before they start"
    )
    return True
```

### Output Column Validation

Models declare output contracts with `-> Annotated[pa.Table, OutputSchema]`. The
return annotation is mandatory and must take this exact form: a bare
`-> pa.Table` and a missing annotation are both rejected at parse time. The
schema declares columns and their types, with `Type | None` for an optional
column and a bare type for a required one. A required output column is enforced
by counting nulls in the returned data, so it doubles as a not-null check and
makes a separate no-nulls expectation on that column redundant. This example
assumes string IDs, double-precision totals, and day-precision dates:

```python
class CleanOrdersSchema(bauplan.TableSchema):
    """Order fields retained for downstream consumers."""

    order_id: bauplan.String | None
    customer_id: bauplan.String | None
    total: bauplan.Float64 | None
    order_date: bauplan.Date32 | None


@bauplan.model(materialization_strategy="REPLACE")
@bauplan.python("3.13")
def clean_orders(
    data: Annotated[
        pa.Table,
        bauplan.Model("raw_orders", projection_schema=CleanOrdersSchema),
    ],
) -> Annotated[pa.Table, CleanOrdersSchema]:
    """Retain the order fields required downstream."""
    return data
```

Output schemas are exhaustive and enforced on every run with no flag to opt in:
the returned table must carry exactly the declared columns, so a missing column,
an extra one, or a type that cannot be widened to the declared one fails the run
with `ModelOutputContractError`. Lossless widening, such as `Int32` to `Int64`,
is applied automatically. Value-level expectations still check ranges,
uniqueness, freshness, and business rules. Flag existing dtype-only expectations
as potentially redundant when the corresponding contract covers them; propose
replacements without deleting checks silently. Decimal columns and nested output
fields have no supported schema type and are annotated `bauplan.Any`, so the
contract does not constrain them and they still need explicit checks.

SQL models use `-- bauplan: output_schema = SchemaName` referencing a
`TableSchema` in the sibling `models.py`.

### Running and Verifying

Type check first: the annotations on expectations and projection schemas make
`uvx ty check` a local gate that catches misspelled field types, unknown
`bauplan` symbols, and schema classes that do not resolve, in seconds and
without submitting a job. Imports of model runtime dependencies (polars, duckdb)
resolve only in the remote environment, so add them to the project's dev
dependencies (`uv add --dev polars`) to keep the report clean. Only then go to
the platform.

```bash
# First gate: annotations are checked locally, before any job is submitted
uvx ty check

# Validate declarations and schema references without materializing
bauplan run --dry-run

# Execute with blocking expectations and output contract validation
bauplan run
```

After a run, expectation results appear in the run output. Use
`bauplan job logs <job_id>` to review results from a previous run.

When an expectation fails, fix the model that produces the data, or the source,
and not the expectation. If the bad rows must be dropped, filter them at the end
of the producing model. Change the expectation only when the user confirms that
the rule itself is wrong.

## Ingestion Validation

### Where It Lives

Validation logic is embedded directly in the WAP (Write-Audit-Publish) script,
between `import_data()` and the hand-off to the user, who decides whether to
merge. No separate file, no decorators — SDK calls and assertions in Python.

```python
# === IMPORT PHASE ===
client.import_data(
    table=table_name, search_uri=SOURCE_URI, branch=branch_name, ...
)

# === VALIDATION PHASE ===    ← checks go here
validate_import(client, table_name, branch_name, namespace)

# === HAND-OFF PHASE ===
# The user reviews the branch and merges it, the script never does
print(f"To merge: bauplan checkout main && bauplan branch merge {branch_name}")
```

Never add a merge into `main` to the script, and never run one yourself.

### Extending an Existing Script

If the user already has a working ingestion script and wants to add or
strengthen validation:

1. Read the script to find the current validate phase — look for the code that
   follows `import_data()`.
2. Note what checks already exist (typically just a row count).
3. Generate a `validate_import()` function using either the user's
   specifications or checks derived from pipeline code.
4. Replace the existing validate phase with a call to `validate_import()`.

Do not rewrite the import or hand-off phases. Only touch the validation logic.

### Validation Structure

Write a validation function that runs all checks and raises on failure:

```python
def validate_import(client, table_name, branch, namespace="bauplan"):
    fq_table = f"{namespace}.{table_name}"

    # FAIL checks: assert to stop before the hand-off
    result = client.query(f"SELECT COUNT(*) as n FROM {fq_table}", ref=branch)
    row_count = result.column("n")[0].as_py()
    assert row_count > 0, f"{fq_table} has 0 rows after import"

    # WARN checks — print, don't assert
    result = client.query(
        f"SELECT MIN(total) as lo FROM {fq_table}", ref=branch
    )
    if result.column("lo")[0].as_py() < 0:
        print(f"⚠ negative totals found")

    # ... see examples/ingestion_validation.py for complete implementation
```

### Key Differences from Pipeline Expectations

| Aspect           | Pipeline (`expectations.py`)      | Ingestion (WAP script)           |
|------------------|-----------------------------------|----------------------------------|
| Decorator        | `@bauplan.expectation()`          | None — plain Python              |
| Input            | Arrow table via `bauplan.Model()` | SDK queries via `client.query()` |
| Execution        | Automatic during `bauplan run`    | Called explicitly in script      |
| Data access      | In-memory Arrow table             | SQL queries against branch       |
| Failure handling | Return `False` (strict mode)      | Raise to block the merge         |
| Environment      | Containerized per-function        | Local Python process             |

### Query Patterns by Dimension

All queries must use `ref=branch_name` to pin to the import branch.

**Volume:**

```python
result = client.query(f"SELECT COUNT(*) as n FROM {fq_table}", ref=branch)
row_count = result.column("n")[0].as_py()
```

**Schema:**

```python
table_meta = client.get_table(table=table_name, ref=branch, namespace=namespace)
actual_columns = {f.name for f in table_meta.fields}
actual_types = {f.name: f.type for f in table_meta.fields}
```

**Completeness (null count):**

```python
result = client.query(
    f"SELECT COUNT(*) - COUNT({col}) as nulls FROM {fq_table}", ref=branch
)
```

**Uniqueness (duplicate count):**

```python
result = client.query(
    f"SELECT COUNT({col}) - COUNT(DISTINCT {col}) as dupes FROM {fq_table}",
    ref=branch,
)
```

**Validity (bounds):**

```python
result = client.query(
    f"SELECT MIN({col}) as lo, MAX({col}) as hi FROM {fq_table}", ref=branch
)
```

**Freshness:**

```python
result = client.query(
    f"SELECT MAX({time_col}) as latest FROM {fq_table}", ref=branch
)
```

**Consistency (cross-column):**

```python
result = client.query(
    f"SELECT COUNT(*) as violations FROM {fq_table} WHERE {col_a} > {col_b}",
    ref=branch,
)
```

## Reference

When unsure about a method signature, CLI flag, or concept, fetch the relevant
doc page via `WebFetch` rather than guessing. Pages are markdown and
LLM-friendly.

**Python SDK:** `https://docs.bauplanlabs.com/reference/bauplan.md`
**Standard expectations:**
`https://docs.bauplanlabs.com/reference/bauplan-standard-expectations.md`

**Relevant concept pages:**

- Semantic annotations: `https://docs.bauplanlabs.com/concepts/semantics.md`
- Expectations:
  `https://docs.bauplanlabs.com/how-to/build-pipelines/add-expectations-to-a-pipeline.md`

**Full doc index:** `https://docs.bauplanlabs.com/llms.txt`

**CLI:** The `bauplan` CLI is self-documenting:

- `bauplan --help` — lists all available commands
- `bauplan <command> --help` — shows arguments and options for a specific
  command (e.g., `bauplan run --help`, `bauplan job --help`)

**Validating generated Python:** After writing or updating `expectations.py` or
validation code, run `uvx ruff check` and `uvx ruff format` to catch syntax
errors and style issues, and `uvx ty check` to catch type errors: these verify
the code compiles and the annotations and SDK calls are well-formed without
executing it.
