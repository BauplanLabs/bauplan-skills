# Performance patterns

## 0. Imports

Every snippet below assumes this header:

```python
from typing import Annotated

import bauplan
import pyarrow as pa
from bauplan import Date32, Float64, Model, String, TableSchema, TimestampMicro
```

## 1. One function to named steps

Before: a single model does everything, reads its inputs whole, and every
intermediate result exists only inside it.

```python
class MonthlyBilling(TableSchema):
    """Billed amount per account and month."""

    account_id: String | None
    month: TimestampMicro | None
    amount: Float64 | None


@bauplan.model(materialization_strategy="REPLACE")
@bauplan.python("3.13", pip={"polars": "2.0.0"})
def monthly_billing(
    transactions: Annotated[pa.Table, Model("raw.transactions")],
    accounts: Annotated[pa.Table, Model("raw.accounts")],
) -> Annotated[pa.Table, MonthlyBilling]:
    """Billed amount per account and month."""
    import polars as pl

    tx = pl.DataFrame(transactions).with_columns(
        pl.col("account_id").str.to_uppercase()
    )
    acc = pl.DataFrame(accounts).with_columns(
        pl.col("account_id").str.to_uppercase()
    )
    lines = tx.join(acc, on="account_id", how="left")
    return (
        lines.group_by(
            "account_id", pl.col("posted_at").dt.month_start().alias("month")
        )
        .agg(pl.col("amount").sum())
        .to_arrow()
    )
```

After: every step works on catalog tables and can be written in SQL, hence one
SQL model does all of it, with a CTE per step. The raw rows never reach a Python
process.

```sql
-- monthly_billing.sql
-- bauplan: materialization_strategy = REPLACE
-- bauplan: output_schema = MonthlyBilling
WITH transactions AS (
    SELECT upper(account_id) AS account_id, posted_at, amount
    FROM raw.transactions
)

SELECT
    account_id,
    date_trunc('month', posted_at) AS month,
    sum(amount) AS amount
FROM transactions
GROUP BY 1, 2
```

The original joined `raw.accounts` without using any of its columns, and the
join is gone. Check that the key is unique before removing a join like this one:
a duplicated account would have multiplied the amounts.

**When a step cannot be written in SQL**, keep in SQL everything before it, and
write one Python model for each transformation that follows. The rest of this
pattern shows that split on the same example, as if the preparation needed
Python: a projection on every catalog input, an output schema per model, and
only the final output materialized.

```python
class TransactionColumns(TableSchema):
    """The transaction columns needed for billing."""

    account_id: String | None
    amount: Float64 | None
    posted_at: TimestampMicro | None


class PreparedTransactions(TableSchema):
    """Transactions with a normalized account key."""

    account_id: String | None
    amount: Float64 | None
    posted_at: TimestampMicro | None


class AccountColumns(TableSchema):
    """The account columns needed for billing."""

    account_id: String | None
    segment: String | None


class PreparedAccounts(TableSchema):
    """Accounts with a normalized account key."""

    account_id: String | None
    segment: String | None


class BillingLines(TableSchema):
    """Transactions with their account attributes."""

    account_id: String | None
    amount: Float64 | None
    posted_at: TimestampMicro | None
    segment: String | None


@bauplan.model()
@bauplan.python("3.13", pip={"polars": "2.2.0"})
def prepared_transactions(
    transactions: Annotated[
        pa.Table,
        Model("raw.transactions", projection_schema=TransactionColumns),
    ],
) -> Annotated[pa.Table, PreparedTransactions]:
    """Normalize the account key of every transaction."""
    import polars as pl

    return (
        pl.DataFrame(transactions)
        .with_columns(pl.col("account_id").str.to_uppercase())
        .to_arrow()
    )


@bauplan.model()
@bauplan.python("3.13", pip={"polars": "2.2.0"})
def prepared_accounts(
    accounts: Annotated[
        pa.Table, Model("raw.accounts", projection_schema=AccountColumns)
    ],
) -> Annotated[pa.Table, PreparedAccounts]:
    """Normalize the account key of every account."""
    import polars as pl

    return (
        pl.DataFrame(accounts)
        .with_columns(pl.col("account_id").str.to_uppercase())
        .to_arrow()
    )


@bauplan.model()
@bauplan.python("3.13", pip={"polars": "2.0.0"})
def billing_lines(
    transactions: Annotated[pa.Table, Model("prepared_transactions")],
    accounts: Annotated[pa.Table, Model("prepared_accounts")],
) -> Annotated[pa.Table, BillingLines]:
    """Attach account attributes to every transaction."""
    import polars as pl

    return (
        pl.DataFrame(transactions)
        .join(pl.DataFrame(accounts), on="account_id", how="left")
        .to_arrow()
    )


@bauplan.model(materialization_strategy="REPLACE")
@bauplan.python("3.13", pip={"polars": "2.0.0"})
def monthly_billing(
    lines: Annotated[pa.Table, Model("billing_lines")],
) -> Annotated[pa.Table, MonthlyBilling]:
    """Billed amount per account and month."""
    import polars as pl

    return (
        pl.DataFrame(lines)
        .group_by(
            "account_id", pl.col("posted_at").dt.month_start().alias("month")
        )
        .agg(pl.col("amount").sum())
        .to_arrow()
    )
```

The output schemas are exhaustive: each model must return exactly the declared
columns and types. When a model stops carrying a column, remove it from its
schema as well.

## 2. Materialize by consumption

Before, in a larger DAG than pattern 1, where `prepared_accounts` is also read
by three other projects: every model has `materialization_strategy="REPLACE"`,
so each is written to the lake and read back by its child.

After: keep it only where a reason exists.

| Model | Read by | Materialize |
| --- | --- | --- |
| `prepared_transactions` | `billing_lines` only | No |
| `billing_lines` | `monthly_billing` only | No |
| `monthly_billing` | dashboard, another project | Yes |
| `prepared_accounts` | three other projects | Yes |

## 3. Projections and catalog filters

```python
class EventColumns(TableSchema):
    """The event columns needed for the reporting window."""

    event_id: String | None
    account_id: String | None
    event_type: String | None
    event_date: Date32 | None


class RecentEvents(TableSchema):
    """Events of the reporting window."""

    event_id: String | None
    account_id: String | None
    event_type: String | None
    event_date: Date32 | None


@bauplan.model()
@bauplan.python("3.13")
def recent_events(
    events: Annotated[
        pa.Table,
        Model(
            "raw.events",
            projection_schema=EventColumns,
            filter="event_date >= '2025-01-01'",
        ),
    ],
) -> Annotated[pa.Table, RecentEvents]:
    """Events of the reporting window."""
    return events
```

`filter=` is a string literal: no f-strings, no variables. It works here because
`raw.events` is a catalog table. The same `filter=` on `Model("recent_events")`
in a child model of the same project is rejected by the planner; filter inside
the child's body instead, or materialize `recent_events` and read it from a
later project. Use a parameter for values that change per run:
`filter="event_date >= $start_date"`, with `start_date` declared under
`parameters` in `bauplan_project.yaml`. Keep the filtered column bare:
`LOWER(event_type) = 'click'` cannot prune files.

## 4. One shared preparation

Before: three models each load `raw.fx_rates` whole and derive monthly rates
their own way.

After: one narrow SQL model that all three depend on.

```sql
-- monthly_fx_rates.sql
-- bauplan: output_schema = MonthlyFxRates
WITH ranked AS (
    SELECT
        currency,
        CAST(date_trunc('month', rate_date) AS DATE) AS month,
        rate,
        row_number() OVER (
            PARTITION BY currency, date_trunc('month', rate_date)
            ORDER BY rate_date DESC
        ) AS position
    FROM raw.fx_rates
)

SELECT currency, month, rate
FROM ranked
WHERE position = 1
```

```python
class MonthlyFxRates(TableSchema):
    """Last available rate per currency and month."""

    currency: String | None
    month: Date32 | None
    rate: Float64 | None
```

Consumers declare `fx: Annotated[pa.Table, Model("monthly_fx_rates")]`.

## 5. Parent computes, children derive

```python
@bauplan.model()
@bauplan.python("3.13", pip={"polars": "2.2.0"})
def revenue_base(
    lines: Annotated[pa.Table, Model("billing_lines")],
    fx: Annotated[pa.Table, Model("monthly_fx_rates")],
) -> Annotated[pa.Table, RevenueBase]:
    """Revenue lines in the reporting currency, shared by every revenue output."""
    ...


@bauplan.model(materialization_strategy="REPLACE")
@bauplan.python("3.13", pip={"polars": "2.2.0"})
def recurring_revenue(
    base: Annotated[pa.Table, Model("revenue_base")],
) -> Annotated[pa.Table, RecurringRevenue]:
    """Recurring revenue per account and month."""
    ...


@bauplan.model(materialization_strategy="REPLACE")
@bauplan.python("3.13", pip={"polars": "2.2.0"})
def one_off_revenue(
    base: Annotated[pa.Table, Model("revenue_base")],
) -> Annotated[pa.Table, OneOffRevenue]:
    """One-off revenue per transaction."""
    ...
```

`RevenueBase`, `RecurringRevenue` and `OneOffRevenue` are `TableSchema` classes
declared as in pattern 1. The expensive join and conversion run once instead of
once per output.

## 6. Merge a whole-table handoff

Before: project A materializes `stage_one`; project B reads `stage_one` whole,
with no `filter=`, and nothing else reads it.

After: B's models move into A, and `stage_one` becomes a non-materialized model.
If B needs a filtered slice of `stage_one`, the split must stay, because
`filter=` only applies to catalog inputs.

## 7. Partition for read pruning

```python
class EventDateColumns(TableSchema):
    """The event columns kept after cleaning."""

    event_id: String | None
    account_id: String | None
    event_date: Date32 | None


class CleanEvents(TableSchema):
    """Cleaned events, partitioned by month because consumers read one month."""

    event_id: String | None
    account_id: String | None
    event_date: Date32 | None


@bauplan.model(
    materialization_strategy="REPLACE", partitioned_by=["month(event_date)"]
)
@bauplan.python("3.13")
def events_clean(
    events: Annotated[
        pa.Table, Model("raw.events", projection_schema=EventDateColumns)
    ],
) -> Annotated[pa.Table, CleanEvents]:
    """Cleaned events, partitioned by month because consumers read one month."""
    return events
```

Consumers in later projects filter on the date and touch only that month's
files:

```python
Model(
    "analytics.events_clean",
    projection_schema=EventDateColumns,
    filter="event_date >= '2026-08-01' AND event_date < '2026-09-01'",
)
```

Accepted transforms are `year`, `month`, `day` and `hour`, plus plain columns;
there is no `bucket()` or `truncate()`.

## 8. Incremental output

```python
class LineColumns(TableSchema):
    """The line columns needed for monthly totals."""

    account_id: String | None
    posted_at: TimestampMicro | None
    amount: Float64 | None


class MonthlyTotals(TableSchema):
    """Billed amount per account and month, rewritten only for the open months."""

    month: Date32
    account_id: String | None
    amount: Float64 | None


@bauplan.model(
    materialization_strategy="OVERWRITE_PARTITIONS",
    partitioned_by=["month"],
    overwrite_filter="month >= $first_open_month",
)
@bauplan.python("3.13", pip={"polars": "2.2.0"})
def monthly_totals(
    lines: Annotated[
        pa.Table,
        Model(
            "raw.lines",
            projection_schema=LineColumns,
            filter="posted_at >= $first_open_month",
        ),
    ],
) -> Annotated[pa.Table, MonthlyTotals]:
    """Recompute only the open months and leave closed months untouched."""
    ...
```

`first_open_month` is a parameter declared in `bauplan_project.yaml` and passed
on each run as the first day of a month (`YYYY-MM-01`); it is used only inside
the filter strings, so the function does not need a `Parameter` argument. Every
row the model returns must fall inside `overwrite_filter`, and every row the
filter deletes must be recomputed: the runtime appends all returned rows without
checking them. `month` is an explicit date column because the output is
aggregated per month; for row-level outputs, a transform partition such as
`month(posted_at)` with `overwrite_filter` on `posted_at` works too. Use only
when earlier periods cannot change.

## 9. Rules on distinct keys

A business rule often depends on a few columns, such as the product and the
customer, while the table repeats each combination many times. Compute the rule
once per combination and join the result back:

```python
keys = ["product", "customer"]

# The rule reads only the key columns, hence one evaluation per combination is enough
levels = frame.select(keys).unique().with_columns(level=level_rule)

# nulls_equal keeps the level of the rows whose key is null,
# which a plain join would leave empty
frame = frame.join(levels, on=keys, how="left", nulls_equal=True)
```

Check first that the rule reads nothing else. A rule that also depends on the
amount or the date of the row gives a different result on the distinct keys. The
pattern pays off when the rule is expensive and the combinations are far fewer
than the rows; for a simple expression the join costs more than it saves.

## 10. Do not expand rows early

Repeating every key over every month, only to aggregate per month afterwards,
builds a table much larger than both its input and its output. Aggregate the
original rows first, and generate the missing combinations at the end, only if
the output must contain them. The same applies to copies of rows shifted by one
or twelve months: compute the earlier value with a join on the shifted month
where it is needed, instead of storing the copies.

## 11. Aggregate before Python

When a Python model starts with a `group_by` on a catalog table, move that step
into a SQL model with the default `NONE` strategy:

```sql
-- customer_months.sql
-- bauplan: output_schema = CustomerMonths
SELECT
    customer_id,
    CAST(date_trunc('month', order_date) AS DATE) AS month,
    sum(amount) AS amount
FROM sales.orders
GROUP BY 1, 2
```

The Python model reads `bauplan.Model("customer_months")` and receives only the
groups. This works for catalog tables only, because a SQL model cannot read
another model of the same run.

## 12. Do not filter once per period

A loop that filters a large frame once for each month reads all the rows once
per month. If the periods do not depend on each other, replace the loop with a
`group_by`, which can usually move to the SQL model. If each period needs the
state of the previous one, split the frame once and iterate over its parts:

```python
# One pass over the rows, instead of one filter per month
for (month,), rows in frame.sort("month").group_by(
    "month", maintain_order=True
):
    state = step(state, rows)
```
