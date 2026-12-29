# SQL: faster queries and SQL model limits

SQL models and `client.query` both run on DataFusion, and the advice here
applies to both unless stated otherwise.

## When SQL is the right place

Make the first node over a catalog table a SQL model, if the user is fine with
SQL. Joins, aggregations,
deduplications, window functions and casts belong there. When a Python model
needs totals per customer and month, let a SQL model group the rows and pass
only the groups: the Python model then holds a much smaller table. Python
remains the better choice for logic that walks rows in order, carries state
between periods, or would need a chain of self-joins, and even then a SQL model
should prepare its input.

A query that only selects columns and filters rows is not faster than the same
`projection_schema=` and `filter=` on a Python input. The gain comes from
reducing the rows before Python receives them.

A SQL model reads catalog tables only. A step that needs the output of another
model in the same run must be a Python model, which can still run SQL through
DuckDB. To chain several SQL steps, write them as CTEs of one model. Split them
into two projects, with a materialized table between them, only if that table is
also read by something else.

## Several joins on a large table

In a hash join the engine holds one side in memory and streams the other. After
an `INNER JOIN` the planner may expect few rows, and at the next join it can
decide to hold the large table instead of the lookup. A chain of inner joins on
a large table can therefore be **much slower** than the same chain of outer
joins. The other symptom is memory: a query that needs far more of it than its
rows suggest is probably holding the wrong side. The order of the inner joins
does not matter, and with a single join there is nothing to gain.

This is an optimization for a chain of joins that is measurably slow, not a
general rule. Everywhere else, write the join that the logic needs.

**If rows without a match must go**, drop them while reading the large table,
then use `LEFT JOIN`. The result is that of the inner joins, whatever the data:

```sql
WITH trips AS (
    SELECT trip_miles, PULocationID, DOLocationID
    FROM bauplan.taxi_fhvhv
    WHERE pickup_datetime >= '2023-01-01' AND pickup_datetime < '2023-02-01'
        AND PULocationID IN (SELECT LocationID FROM bauplan.taxi_zones)
        AND DOLocationID IN (SELECT LocationID FROM bauplan.taxi_zones)
)
SELECT t.trip_miles, pickup.Zone AS pickup_zone, dropoff.Zone AS dropoff_zone
FROM trips t
LEFT JOIN bauplan.taxi_zones pickup ON t.PULocationID = pickup.LocationID
LEFT JOIN bauplan.taxi_zones dropoff ON t.DOLocationID = dropoff.LocationID
```

**If every row is certain to have a match**, the two `IN` conditions can be left
out. Counting the unmatched rows today is not enough for a pipeline that runs
again on new data: something must guarantee the match, such as a lookup that
includes a row for unknown keys. Without that guarantee, an unmatched row stays
in the output with nulls in the lookup columns, and no error.

Do not drop the rows after the joins, with
`WHERE pickup.LocationID IS NOT NULL AND dropoff.LocationID IS NOT NULL`. The
planner turns the outer joins back into inner joins, and the query is slow
again.

## Null-safe join keys

`IS NOT DISTINCT FROM` lets a null key match a null key. Do not mix it with `=`
in the same `ON` clause.

```sql
-- Slow: the plain key alone has few distinct values
ON t.license = k.license AND t.base IS NOT DISTINCT FROM k.base

-- Fast: every key is null-safe
ON t.license IS NOT DISTINCT FROM k.license AND t.base IS NOT DISTINCT FROM k.base

-- Fast: every key is a plain equality
ON t.license = k.license AND coalesce(t.base, '<null>') = coalesce(k.base, '<null>')
```

The first and third forms do not match a null `license`, whereas the second
does. Choose the one whose null behavior the output needs, and use a `coalesce`
marker that cannot occur in the data.

## Text columns in large outputs

A query that groups by text columns can compute quickly and then spend most of
its time producing its output. The sign is that `SELECT count(*)` over the same
query is fast and returning its rows is not. Cast the text columns of the final
`SELECT` to large strings:

```sql
WITH grouped AS (
    SELECT customer_name, product_code, sum(amount) AS amount
    FROM sales.orders
    GROUP BY customer_name, product_code
)
SELECT
    arrow_cast(customer_name, 'LargeUtf8') AS customer_name,
    arrow_cast(product_code, 'LargeUtf8') AS product_code,
    amount
FROM grouped
```

## What SQL models refuse

`UNION` is rejected at the top level of a SQL model and of `client.query`. Put
it in a CTE and select from it:

```sql
WITH all_orders AS (
    SELECT order_id FROM sales.orders_eu
    UNION ALL
    SELECT order_id FROM sales.orders_us
)
SELECT order_id FROM all_orders
```

**A SQL model cannot use `OVERWRITE_PARTITIONS`.** The header accepts
`materialization_strategy`, `partitioned_by` and `output_schema`, but an
`overwrite_filter` line is ignored. A dry run passes and the real run then fails
with "requires overwrite_filter to be set". Write the model in Python when it
must replace a window. `APPEND` works from SQL, but a rerun stores the same rows
twice.

The planner infers the type of each output column and compares it with the
output schema. It needs an explicit cast in some cases:

| Expression | Problem | Fix |
| --- | --- | --- |
| `row_number() OVER (...)` | The type is reported as `Unknown` | `CAST(... AS BIGINT)` |
| `CASE WHEN fee > 0 THEN fee ELSE 0 END`, with `fee` an `Int32` | The literal turns the result into `Int64` | `CAST(0 AS INT)` |
| `date_trunc('month', ts)`, with `ts` a timestamp with time zone | The result keeps the time zone | Declare `TimestampMicroUTC`, or cast to `DATE` |
| `CAST(x AS TIMESTAMP)` | The result is in nanoseconds, and does not fit `TimestampMicro` | `arrow_cast(x, 'Timestamp(Microsecond, None)')` |
| A dictionary-encoded column | The type is reported as `Unknown` | Cast it to text |

## Find the slow step

`EXPLAIN` is not available through `client.query`. Rebuild the query one join at
a time instead, wrapping each version in a `SELECT count(*)` with a few sums,
and time it with `cache="off"`. The step at which the time jumps is the one to
change. Keep the filters of the real query in every version, and run one version
at a time: concurrent queries share the same compute and distort each other's
timings.

If the full query is fast when counted and slow when returned, the cost is in
the output and not in a join.
