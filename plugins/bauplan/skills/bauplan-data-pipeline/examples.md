# Advanced Pipeline Examples

This document contains advanced examples and edge cases for bauplan pipelines.

> **Default to a SQL model as first node** of every branch of the DAG, to join,
> clean and aggregate the source tables. Python models come after it. If the
> user prefers Python only, write the same steps with Polars.

## Contents

- [Output Columns Validation Example](#output-columns-validation-example)
- [Materialization Strategies](#materialization-strategies) (REPLACE, APPEND)
- [DuckDB in Python Models](#duckdb-in-python-models)
- [Python Model with Multiple Inputs](#python-model-with-multiple-inputs)
- [I/O Pushdown with Column Selection and Filtering](#io-pushdown-with-column-selection-and-filtering)
- [Data Quality Expectations](#data-quality-expectations)
- [Multi-Stage Pipeline Example](#multi-stage-pipeline-example)
- [Available Built-in Expectations](#available-built-in-expectations)

## Output Columns Validation Example

This example declares output columns and their types with a `TableSchema` return
annotation.

**Scenario**: Source table `titanic` has the following schema:

| passenger_id | name    | age | sex    | embarked |
|--------------|---------|-----|--------|----------|
| 1            | Alice   | 30  | female | S        |
| 2            | Bob     | 25  | male   | C        |

A model that drops the `embarked` column should declare its output columns in
the following way:

```python
from typing import Annotated

import bauplan
import pyarrow as pa


class PassengerColumns(bauplan.TableSchema):
    """Passenger fields read before dropping embarkation."""

    passenger_id: bauplan.Int64 | None
    name: bauplan.String | None
    age: bauplan.Int64 | None
    sex: bauplan.String | None
    embarked: bauplan.String | None


class CleanPassengerSchema(bauplan.TableSchema):
    """Passenger output without embarkation."""

    passenger_id: bauplan.Int64 | None
    name: bauplan.String | None
    age: bauplan.Int64 | None
    sex: bauplan.String | None


@bauplan.model()
@bauplan.python("3.13")
def titanic_clean(
    data: Annotated[
        pa.Table, bauplan.Model("titanic", projection_schema=PassengerColumns)
    ],
) -> Annotated[pa.Table, CleanPassengerSchema]:
    """
    Removes the embarked column from titanic data.

    | passenger_id | name  | age | sex    |
    |--------------|-------|-----|--------|
    | 1            | Alice | 30  | female |
    | 2            | Bob   | 25  | male   |
    """
    return data.drop_columns(["embarked"])
```

**Key points:**

1. First, check the source table schema with `bauplan table get bauplan.titanic`
2. Determine which columns your transformation produces
3. Declare `-> Annotated[pa.Table, OutputSchema]` for output validation
4. Reason on how the tables change as they flow through the pipeline, so that
   you can accurately declare output schemas for all the downstream models as
   well

## Materialization Strategies

The `materialization_strategy` parameter controls how model output is persisted.

The first three Python examples use this minimal event schema for both
projection and output because they preserve the selected fields:

```python
from typing import Annotated

import bauplan
import pyarrow as pa


class EventSchema(bauplan.TableSchema):
    """Event identifiers and dates preserved by materialization examples."""

    event_id: bauplan.String | None
    date: bauplan.Date32 | None
```

### NONE (default) - In-memory only

Streams output as Arrow table without persisting to storage:

```python
@bauplan.model()  # No materialization_strategy = NONE
@bauplan.python("3.13")
def intermediate_transform(
    data: Annotated[
        pa.Table, bauplan.Model("source", projection_schema=EventSchema)
    ],
) -> Annotated[pa.Table, EventSchema]:
    """Intermediate step, not persisted to lakehouse."""
    return data
```

### REPLACE - Full table overwrite

Replaces entire table on each run. Use for most pipelines:

```python
@bauplan.model(materialization_strategy="REPLACE")
@bauplan.python("3.13")
def daily_summary(
    data: Annotated[
        pa.Table, bauplan.Model("events", projection_schema=EventSchema)
    ],
) -> Annotated[pa.Table, EventSchema]:
    """Overwrites previous results completely."""
    return data
```

### APPEND - Incremental loads

Adds new rows to existing table:

```python
@bauplan.model(materialization_strategy="APPEND")
@bauplan.python("3.13")
def event_log(
    data: Annotated[
        pa.Table,
        bauplan.Model(
            "new_events",
            projection_schema=EventSchema,
            filter="date = CURRENT_DATE",
        ),
    ],
) -> Annotated[pa.Table, EventSchema]:
    """Appends today's events to historical table."""
    return data
```

### SQL Syntax

For SQL models,define the materialization strategy using a comment:

```sql
-- product_catalog.sql
-- bauplan: materialization_strategy=REPLACE
-- bauplan: output_schema = ProductCatalogSchema

SELECT product_id, name, price FROM raw_products
```

Define the SQL output schema in the sibling `models.py`:

```python
class ProductCatalogSchema(bauplan.TableSchema):
    """Product fields returned by the SQL catalog model."""

    product_id: bauplan.String | None
    name: bauplan.String | None
    price: bauplan.Float64 | None
```

### OVERWRITE_PARTITIONS - Selective partition replacement

Replaces rows matching `overwrite_filter` while preserving others. Requires
`partitioned_by`:

```python
class PartitionedTripSchema(bauplan.TableSchema):
    """Trip timestamp and mileage for partition replacement."""

    pickup_datetime: bauplan.TimestampMicro | None
    trip_miles: bauplan.Float64 | None


@bauplan.model(
    partitioned_by=["day(pickup_datetime)"],
    materialization_strategy="OVERWRITE_PARTITIONS",
    overwrite_filter="pickup_datetime >= '2024-01-15' AND pickup_datetime < '2024-01-16'",
)
@bauplan.python("3.13")
def partitioned_trips(
    data: Annotated[
        pa.Table,
        bauplan.Model(
            "trips",
            projection_schema=PartitionedTripSchema,
            filter="pickup_datetime >= '2024-01-15' AND pickup_datetime < '2024-01-16'",
        ),
    ],
) -> Annotated[pa.Table, PartitionedTripSchema]:
    """Replaces only the specified day partition."""
    return data
```

The input `filter` selects the same window as `overwrite_filter`. Bauplan
appends every returned row without checking it against `overwrite_filter`, and a
row outside the window would be duplicated on every rerun.

## DuckDB in Python Models

Use DuckDB for SQL-like transformations in Python. DuckDB can be imported like
any other Python dependency using the `@bauplan.python()` decorator: Use
`projection_schema` for needed columns and a literal `filter` for I/O pushdown:

```python
class PurchaseEventColumns(bauplan.TableSchema):
    """Event fields needed for purchase aggregation."""

    user_session: bauplan.String | None
    event_time: bauplan.TimestampMicro | None
    event_type: bauplan.String | None
    price: bauplan.Float64 | None


class PurchaseAnalyticsSchema(bauplan.TableSchema):
    """Purchase counts and revenue per session and hour."""

    purchase_session: bauplan.String | None
    event_hour: bauplan.TimestampMicro | None
    session_count: bauplan.Int64 | None
    total_revenue: bauplan.Float64 | None
    avg_order_value: bauplan.Float64 | None


@bauplan.model(materialization_strategy="REPLACE")
@bauplan.python("3.13", pip={"duckdb": "2.0.0"})
def purchase_analytics(
    # Projection and filtering apply before the function receives the table (pushdown)
    events: Annotated[
        pa.Table,
        bauplan.Model(
            "ecommerce_events",
            projection_schema=PurchaseEventColumns,
            filter="event_type = 'purchase'",
        ),
    ],
) -> Annotated[pa.Table, PurchaseAnalyticsSchema]:
    """
    Aggregates purchase events by session and hour.

    | purchase_session | event_hour          | ... | avg_order_value |
    |------------------|---------------------|-----|-----------------|
    | abc123           | 2024-01-01 10:00:00 | ... | 50.00           |
    """
    import duckdb

    con = duckdb.connect()
    con.register("events", events)

    query = """
        SELECT
            user_session AS purchase_session,
            DATE_TRUNC('hour', event_time) AS event_hour,
            COUNT(*) AS session_count,
            SUM(price) AS total_revenue,
            AVG(price) AS avg_order_value
        FROM events
        GROUP BY 1, 2
        ORDER BY 2 ASC
    """
    return con.sql(query).to_arrow_table()
```

### Python Model with Multiple Inputs

Models can take multiple tables as input - just add more `bauplan.Model()`
parameters:

```python
class SessionTripColumns(bauplan.TableSchema):
    """Trip fields needed to attach zone names."""

    user_session: bauplan.String | None
    pickup_datetime: bauplan.TimestampMicro | None
    trip_miles: bauplan.Float64 | None
    PULocationID: bauplan.Int64 | None


class ZoneColumns(bauplan.TableSchema):
    """Zone lookup key and labels."""

    LocationID: bauplan.Int64 | None
    Borough: bauplan.String | None
    Zone: bauplan.String | None


class TripsWithZonesSchema(bauplan.TableSchema):
    """Trips with zone labels and without join keys."""

    user_session: bauplan.String | None
    pickup_datetime: bauplan.TimestampMicro | None
    trip_miles: bauplan.Float64 | None
    Borough: bauplan.String | None
    Zone: bauplan.String | None


@bauplan.model(materialization_strategy="REPLACE")
@bauplan.python("3.13", pip={"polars": "2.2.0"})
def trips_with_zones(
    trips: Annotated[
        pa.Table,
        bauplan.Model("taxi_trips", projection_schema=SessionTripColumns),
    ],
    zones: Annotated[
        pa.Table, bauplan.Model("taxi_zones", projection_schema=ZoneColumns)
    ],
) -> Annotated[pa.Table, TripsWithZonesSchema]:
    """
    Joins trips with zone information.

    | user_session | pickup_datetime     | trip_miles | Borough   | Zone    |
    |--------------|---------------------|------------|-----------|---------|
    | abc123       | 2024-01-01 10:00:00 | 5.2        | Manhattan | Midtown |
    """
    import polars as pl

    trips_df = pl.DataFrame(trips)
    zones_df = pl.DataFrame(zones)

    result = trips_df.join(
        zones_df, left_on="PULocationID", right_on="LocationID"
    ).select("user_session", "pickup_datetime", "trip_miles", "Borough", "Zone")

    return result.to_arrow()
```

## I/O Pushdown with Column Selection and Filtering

> **CRITICAL**: Use `projection_schema` to select needed fields and a literal
> `filter` to restrict rows when applicable. This restricts data at the storage
> level, dramatically reducing data transfer and improving performance. `$param`
> templating inside the literal is supported; f-strings and filter variables are
> not.

```python
class DecemberTripColumns(bauplan.TableSchema):
    """Trip fields needed for the December zone join."""

    pickup_datetime: bauplan.TimestampMicro | None
    dropoff_datetime: bauplan.TimestampMicro | None
    PULocationID: bauplan.Int64 | None
    DOLocationID: bauplan.Int64 | None
    trip_miles: bauplan.Float64 | None
    base_passenger_fare: bauplan.Float64 | None


class DecemberTripsSchema(bauplan.TableSchema):
    """December trips with zone labels."""

    pickup_datetime: bauplan.TimestampMicro | None
    dropoff_datetime: bauplan.TimestampMicro | None
    PULocationID: bauplan.Int64 | None
    DOLocationID: bauplan.Int64 | None
    trip_miles: bauplan.Float64 | None
    base_passenger_fare: bauplan.Float64 | None
    Borough: bauplan.String | None
    Zone: bauplan.String | None


# ZoneColumns is defined in the multiple-input example above
@bauplan.model()
@bauplan.python("3.13")
def optimized_model(
    trips: Annotated[
        pa.Table,
        bauplan.Model(
            "taxi_fhvhv",
            projection_schema=DecemberTripColumns,
            filter="pickup_datetime >= '2022-12-01' AND pickup_datetime < '2023-01-01'",
        ),
    ],
    zones: Annotated[
        pa.Table, bauplan.Model("taxi_zones", projection_schema=ZoneColumns)
    ],
) -> Annotated[pa.Table, DecemberTripsSchema]:
    """
    Joins trips with zone data for December 2022.

    | pickup_datetime     | ... | trip_miles | Borough   | Zone    |
    |---------------------|-----|------------|-----------|---------|
    | 2022-12-01 08:00:00 | ... | 5.2        | Manhattan | Midtown |
    """
    result = trips.join(zones, "PULocationID", "LocationID")
    return result.combine_chunks()
```

## Data Quality Expectations

Create `expectations.py` in your project folder:

```python
from typing import Annotated

import bauplan
import pyarrow as pa
from bauplan.standard_expectations import (
    expect_column_no_nulls,
    expect_column_all_unique,
    expect_column_mean_smaller_than,
)


@bauplan.expectation()
@bauplan.python("3.13")
def test_no_null_ids(
    data: Annotated[pa.Table, bauplan.Model("clean_orders")],
) -> bool:
    """Order identifiers must be present."""
    return expect_column_no_nulls(data, "order_id")


@bauplan.expectation()
@bauplan.python("3.13")
def test_unique_order_ids(
    data: Annotated[pa.Table, bauplan.Model("clean_orders")],
) -> bool:
    """Order identifiers must be unique."""
    return expect_column_all_unique(data, "order_id")


@bauplan.expectation()
@bauplan.python("3.13")
def test_reasonable_trip_distance(
    data: Annotated[pa.Table, bauplan.Model("clean_trips")],
) -> bool:
    """Mean trip distance must remain below the expected bound."""
    # Average trip should be < 50 miles
    return expect_column_mean_smaller_than(data, "trip_miles", 50.0)
```

## Multi-Stage Pipeline Example

This example demonstrates an e-commerce analytics pipeline with:

- A SQL model as first node, which cleans and aggregates the raw events
- A Python model that works on the aggregated rows
- Only the final output materialized
- Data quality expectations on the model that is not materialized

### Pipeline DAG

```text
[raw_ecommerce_events]     ← source table, one row per event
           │
           ▼
   [session_metrics]       ← SQL model (cleans, aggregates to sessions)
           │
           ▼
   [daily_summary]         ← Python model (final output, materialized)
```

### Project Structure

```text
ecommerce-pipeline/
  bauplan_project.yaml
  session_metrics.sql   # First node
  models.py             # Schemas and daily_summary
  expectations.py       # Data quality checks
```

### session_metrics.sql

Each step of the cleaning is a CTE of the same query. The raw events never reach
a Python model.

```sql
-- bauplan: output_schema = SessionMetrics
WITH events AS (
    SELECT
        user_session,
        event_time,
        product_id,
        lower(event_type) AS event_type,
        price
    FROM bauplan.raw_ecommerce_events
    WHERE event_time IS NOT NULL AND price > 0
)

SELECT
    user_session,
    min(event_time) AS session_start,
    max(event_time) AS session_end,
    count(*) AS total_events,
    count(DISTINCT product_id) AS products_viewed,
    count(CASE WHEN event_type = 'purchase' THEN 1 END) AS purchases,
    sum(CASE WHEN event_type = 'purchase' THEN price ELSE 0.0 END)
        AS session_revenue
FROM events
GROUP BY user_session
```

### models.py

```python
from typing import Annotated

import bauplan
import pyarrow as pa


class SessionMetrics(bauplan.TableSchema):
    """Session time windows, counts, and purchase revenue."""

    user_session: bauplan.String | None
    session_start: bauplan.TimestampMicro | None
    session_end: bauplan.TimestampMicro | None
    total_events: bauplan.Int64 | None
    products_viewed: bauplan.Int64 | None
    purchases: bauplan.Int64 | None
    session_revenue: bauplan.Float64 | None


class DailySummary(bauplan.TableSchema):
    """Daily counts, session conversion rate, and revenue across all sessions."""

    date: bauplan.Date32 | None
    total_sessions: bauplan.Int64 | None
    total_purchases: bauplan.Int64 | None
    conversion_rate: bauplan.Float64 | None
    total_revenue: bauplan.Float64 | None
    avg_session_revenue: bauplan.Float64 | None


@bauplan.model(materialization_strategy="REPLACE")
@bauplan.python("3.13", pip={"polars": "2.2.0"})
def daily_summary(
    sessions: Annotated[pa.Table, bauplan.Model("session_metrics")],
) -> Annotated[pa.Table, DailySummary]:
    """
    Daily metrics across all sessions; conversion is the percentage with at
    least one purchase.

    | date       | total_sessions | ... | avg_session_revenue |
    |------------|----------------|-----|---------------------|
    | 2024-01-01 | 500            | ... | 30.00               |
    """
    import polars as pl

    return (
        pl.DataFrame(sessions)
        .group_by(pl.col("session_start").dt.date().alias("date"))
        .agg(
            # Polars counts are unsigned unless cast to the contract type
            pl.len().cast(pl.Int64).alias("total_sessions"),
            pl.col("purchases").sum().alias("total_purchases"),
            # A session converts once even when it contains multiple purchases
            ((pl.col("purchases") > 0).mean() * 100)
            .round(2)
            .alias("conversion_rate"),
            pl.col("session_revenue").sum().round(2).alias("total_revenue"),
            pl.col("session_revenue")
            .mean()
            .round(2)
            .alias("avg_session_revenue"),
        )
        .sort("date")
        .to_arrow()
    )
```

### expectations.py

An expectation reads a model that is not materialized like any other. A failed
one stops the run before anything is written.

```python
from typing import Annotated

import bauplan
import pyarrow as pa
from bauplan.standard_expectations import expect_column_no_nulls


class SessionStarts(bauplan.TableSchema):
    """The column this expectation checks."""

    session_start: bauplan.TimestampMicro | None


@bauplan.expectation()
@bauplan.python("3.13")
def test_no_null_session_start(
    data: Annotated[
        pa.Table,
        bauplan.Model("session_metrics", projection_schema=SessionStarts),
    ],
) -> bool:
    """session_start must not be null: daily_summary groups by its day."""
    return expect_column_no_nulls(data, "session_start")
```

### Running the Pipeline

```bash
# 1. Verify source table exists
bauplan table get bauplan.raw_ecommerce_events

# 2. Create a branch to run
bauplan checkout -b <username>.<branch_name>

# 3. Dry run
bauplan run --dry-run --preview head

# 4. Execute pipeline
bauplan run

# 5. Verify outputs
bauplan table get bauplan.daily_summary
bauplan query "SELECT * FROM bauplan.daily_summary LIMIT 5"
```

## Available Built-in Expectations

> **Note**: The table below shows example expectations from
> `bauplan.standard_expectations`. For the latest and complete list, consult the
> official SDK documentation:
> <https://docs.bauplanlabs.com/reference/bauplan-standard-expectations.md>

| Function                                   | Description                           |
|--------------------------------------------|---------------------------------------|
| `expect_column_no_nulls`                   | Column has no null values             |
| `expect_column_all_null`                   | Column is entirely null               |
| `expect_column_some_null`                  | Column has at least one null          |
| `expect_column_all_unique`                 | All values in column are unique       |
| `expect_column_not_unique`                 | Column has duplicate values           |
| `expect_column_accepted_values`            | Values are within allowed set         |
| `expect_column_mean_greater_than`          | Mean exceeds threshold                |
| `expect_column_mean_smaller_than`          | Mean below threshold                  |
| `expect_column_mean_greater_or_equal_than` | Mean >= threshold                     |
| `expect_column_mean_smaller_or_equal_than` | Mean <= threshold                     |
| `expect_column_equal_concatenation`        | Column equals concatenation of others |
