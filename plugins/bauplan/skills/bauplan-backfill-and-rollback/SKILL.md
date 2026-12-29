---
name: bauplan-backfill-and-rollback
description: "Repairs Bauplan tables that hold wrong, missing or outdated data: rolls a table back to an earlier healthy state, or recomputes a range of past periods with the scheduled pipeline. Finds the commit that introduced the problem and the tables it affected, does the work on a branch and verifies it. Use when bad data has reached 'main', for example 'roll back orders to yesterday', 'undo the last run', 'restore the table I deleted', or when past periods must be computed again, for example 'backfill October', 'recompute the last 30 days', 'we fixed a bug, rerun the history', 'fill the new table with past data'. Do NOT use for a run that failed without publishing anything (use bauplan-debug-and-fix-pipeline) or to change the schema of a table (use bauplan-table-migration)."
allowed-tools:
  - Bash(bauplan:*)
  - Bash(uv:*)
  - Bash(uvx:*)
  - Bash(cp:*)
  - Bash(mkdir:*)
  - Bash(ls:*)
  - Read
  - Write
  - Edit
  - Glob
  - Grep
  - WebFetch(domain:docs.bauplanlabs.com)
---

# Roll back or recompute tables

> **NEVER write on `main` and NEVER merge into it.** Do not call `revert_table`
> with `into_branch="main"`, even if the user has the rights and is in a hurry.
> Do not start `backfill.py` with `--base-branch main`: it merges by itself.
> Prepare the repair, try it on a branch of the user, and give the user the
> command that publishes it.

## Which one

| Situation | Do |
| --- | --- |
| A bad write reached the table, and an earlier state is good | Roll back |
| A table was deleted by mistake | Roll back |
| The code was wrong for a period and is now fixed | Backfill that period |
| Source data was delivered late or again | Backfill those periods |
| A new table needs its history | Backfill |
| A bad write was followed by good ones, and you can tell which periods are wrong | Backfill only those periods. Each run overwrites its own partitions, and the good rows of the other periods stay |
| A bad write was followed by good ones, and the wrong rows are spread over the table | Roll back, then backfill from the bad write to now: a rollback also discards the good rows written after it |

If the pipeline that wrote the bad data still has the bug, fix it first
(`bauplan-debug-and-fix-pipeline`), and wait until the schedule runs the fixed
code. Otherwise the next scheduled run writes the same data again.

**Keep the schedule running.** Do not ask the user to pause the scheduled runs:
late data and missed periods would cost more than the repair. The schedule and
the repair write the same tables, and conflicts are checked per table, even when
the two touch different partitions. The repair must therefore reach `main` in
the time between two scheduled merges. A rollback takes seconds and fits in it.
A backfill does not, and step 3 separates the long computation from the short
publication.

## 1. Find the damage

List the recent commits, with the job that made each one:

```python
import bauplan

client = bauplan.Client()

for commit in client.get_commits("main", limit=20):
    print(
        commit.ref.hash,
        commit.authored_date,
        commit.subject,
        commit.properties.get("bpln_job_id"),
    )
```

Take the commit before the bad write, and compare it with `main` on a query that
shows the problem, such as rows per day, nulls in a column, or a total:

```bash
bauplan query --ref main "<check>"
bauplan query --ref main@<hash> "<check>"
```

Do not rely on the date of a commit alone. The check must fail on `main` and
pass on the candidate commit.

Then list the tables affected. Read the pipelines that take the bad table as
input, directly or through other tables, and check whether they ran after the
bad write. Those tables hold data computed from it, and must be repaired
together. Show the user the commit, the evidence and the list of tables before
going on.

## 2. Roll back

Revert every affected table on one branch, which makes them reach `main` in a
single commit:

```python
import bauplan

client = bauplan.Client()

NAMESPACE = "sales"
TABLES = ["orders", "daily_revenue"]
healthy_ref = "main@<hash>"
branch = f"{client.info().user.username}.rollback-orders"

client.create_branch(branch=branch, from_ref="main")

for table in TABLES:
    # replace=True because the table exists on the branch.
    # Leave it out for a deleted table
    client.revert_table(
        table=table,
        namespace=NAMESPACE,
        source_ref=healthy_ref,
        into_branch=branch,
        replace=True,
    )
```

`RevertIdenticalTableError` or `SameRefError` means that there is nothing to
revert: the chosen commit is wrong, or this table was not affected. All the
other tables keep their current state.

Run the check of step 1 on the branch, then hand over. If good rows were written
after the bad write, prepare the backfill of that period before the rollback is
published, and tell the user to start it right after: until it ends, those rows
are missing from `main`.

## 3. Backfill

A backfill runs the projects of the schedule over past periods. Do not write a
second implementation of the transformation.

### How it is published

Computing a period usually takes longer than the time between two scheduled
merges, and a branch that takes that long to compute almost always conflicts.
Computing it again would conflict again. The template computes each interval
once and repeats only the publication:

1. **Compute.** A work branch is created from the base branch, and the scheduled
   projects run on it. It is never merged.
2. **Stage.** A project copies the rows that the interval rewrote into a stage
   namespace of the work branch.
3. **Swap.** Outside the minutes in which the scheduled runs merge, a swap
   branch is created from the latest base branch. `revert_table` copies the
   stage tables into it, and the publish projects overwrite the same partitions
   with the staged rows. The stage namespace is then deleted.
4. **Merge.** The swap branch is merged, again outside those minutes. If it
   conflicts, a scheduled run has merged in the meantime: a new swap branch
   starts from what that run wrote, and only steps 3 and 4 are repeated.

Do not merge the work branch, and do not copy whole published tables from it.
Both would undo what the scheduled runs wrote after it was created.

Each interval is published before the next one starts. If the backfill stops,
the intervals already merged stay published, and it can be started again from
the first missing one.

### Before writing it

**Check that a run rewrites only its window.** Each materialized model of the
scheduled projects must use `OVERWRITE_PARTITIONS`, with the same run parameters
in the input `filter` and in `overwrite_filter`. If a model uses `APPEND`, stop:
running it over a past period duplicates its rows. Propose to the user to change
it first (`bauplan-data-pipeline`).

**Treat separately the tables that are not written by window.** A table that the
schedule rebuilds in full with `REPLACE` needs no backfill if its inputs are the
tables being repaired: leave its project out, and the next scheduled run updates
it. A table with one result per entity over its whole history, such as the
totals of an experiment, is computed once, after the last interval, with a stage
and a publish project of its own.

**Check that the inputs still exist** for the whole range. A window whose input
is empty is deleted and not written again. Count the input rows per period
before starting.

**Choose the interval.** The template works on whole days, one or more per
interval. An interval that differs from the window of the scheduled run, such as
a day for an hourly pipeline, can change the rows that are written. Read the
scheduled code and look for these cases:

- **Late arrivals.** An hourly run may read the files received in the hour
  before, the hour itself and the hour after. A run over a whole day reads all
  the files of the day, and also keeps the rows that arrived several hours late,
  which the schedule had dropped.
- **The edges of the window.** If the schedule reads something after the end of
  the window, the last hour of each interval needs it too. Compute past the end
  of the interval, and stage only the interval.
- **Deduplication and lookbacks.** A row can have its duplicate, or the record
  it joins, before the start of the window. The lookback must be the one of the
  schedule, measured from the start of the interval.
- **Periods in another time zone.** An interval of one UTC day touches two local
  days. A table by local day needs both rewritten, reading from the local
  midnight before the interval, and is complete only once the next interval is
  published.
- **The clock.** A model that uses the current time gives another result when it
  runs on the past.

Compute one period both ways on two branches, with the scheduled window and with
the chosen interval, and compare the rows. If they differ, explain the
difference to the user and let them decide.

**Choose the range.** End it where the current code of the schedule took over.
Leave out the periods that the scheduled runs are still rewriting, because the
backfill would replace late rows that they have just added.

### Write it

Create a folder at the root of the repository, outside those that the
orchestrator runs, and copy the template into it:

```bash
mkdir -p backfills/<YYYYMMDDHHMMSS>_<short_description>
cp -R <this skill's directory>/template/. backfills/<folder>/
```

A backfill is tied to the code and the data of the day it was written. Write a
new one instead of editing an old one, and leave the folders in the repository
as a record.

1. **[config.py](template/config.py)** holds everything that changes: the
   scheduled projects in the order of the DAG, their namespaces, the interval,
   the minutes to avoid, and the parameters. `scheduled_parameters` must build
   them as the orchestrator does, lookbacks included.
2. **[projects/stage](template/projects/stage/models.py)** has one model per
   published table. Its filter is the `overwrite_filter` of the scheduled model.
3. **projects/publish_&lt;namespace&gt;**, one project per published namespace,
   has one model per table, as in
   [this example](template/projects/publish_sales/models.py). Copy
   `partitioned_by`, `overwrite_filter` and the docstring from the scheduled
   model: a write also sets the documentation of the table.
4. **[schemas.py](template/projects/stage/schemas.py)**, the same file in each
   of these projects, declares the full schema of the tables, docs included.
   Replace the example with the tables on `main`, printed by the
   `describe_table.py` script of the `bauplan-table-migration` skill. If a
   schema changes before the backfill ends, update it here too.
5. **`bauplan_project.yaml`**, in each of these projects, comes from
   `bauplan init`, which also writes a `models.py` to discard. Declare in it all
   the parameters that `copy_parameters` returns, since a run fails on a
   parameter that its project does not declare.
6. **[backfill.py](template/backfill.py)** is used as it is. If the repository
   has an orchestrator, port its functions to tasks with the same structure, and
   let only the catalog calls be retried: a merge that conflicts must go back to
   a new swap branch.
7. **`README.md`** says which tables and periods the backfill rewrites, why,
   what must have run before it, where its rows differ from those of the
   schedule, and the command.

Take `UNSAFE_MERGE_FROM_MINUTE` and `UNSAFE_MERGE_TO_MINUTE` from the past jobs
of the schedule: from the creation of the first branch to the last merge, with a
margin. A merge inside those minutes makes the scheduled run fail, not the
backfill. For a schedule that is not hourly, change `wait_for_safe_merge_minute`
accordingly.

If a partition can hold more than 2 GiB of text in one column, cast that column
to `pa.large_string()` in the publish model. The write joins the rows of a
partition into one array, and 32-bit offsets overflow.

### Try it on a branch

Create a branch of the user from `main` and publish two intervals into it, which
also tests the passage from one to the next:

```bash
bauplan branch create <username>.backfill-test --from-ref main
python backfills/<folder>/backfill.py \
  --start 2026-10-01 --end 2026-10-03 \
  --base-branch <username>.backfill-test
```

Run it from the root of the repository, because the paths of the scheduled
projects are relative to it. Check the result as in step 4. Measure the time of
the computation and of the swap: the swap must fit in the minutes that the
schedule leaves free, and the computation times the number of intervals gives
the total to tell the user.

## 4. Hand over

Verify on the branch before saying that the repair is ready:

1. The check of step 1 passes;
2. Rows per period in the repaired range look like those of the neighboring
   periods, with no empty period;
3. Periods outside the range are unchanged;
4. Partitioning, table documentation and column documentation are unchanged;
5. `bauplan branch diff main <branch>` lists the expected tables and nothing
   else, and no stage namespace.

**For a rollback**, give the user the evidence and the commands, to be run
outside the minutes in which the schedule merges:

```bash
bauplan checkout main
bauplan branch merge <branch>
bauplan branch rm <branch>
```

If the merge conflicts, a scheduled run has written one of these tables. Merging
the same branch again fails in the same way: create a new branch from the
current `main`, repeat the reverts, which take seconds, and hand it over again.

**For a backfill**, give the user the evidence from the test branch, the
expected duration, and the command:

```bash
python backfills/<folder>/backfill.py \
  --start <start> --end <end> --base-branch main
```

It keeps running for the whole range, and needs a machine that stays on, or the
orchestrator. If it stops, it prints the `--start` to resume from. The work and
swap branches are deleted in every case, while the transactional branch of a
failed run stays and can be queried (`bauplan-debug-and-fix-pipeline`).

If the swaps keep conflicting, the scheduled runs last longer than the minutes
in `config.py`. Widen them or, if an interval covers several days, make the swap
shorter by lowering `INTERVAL_DAYS`. Do not pause the schedule.

Once it has ended, repeat the checks on `main`, then delete the test branch.

## Reference

- Roll back a table:
  `https://docs.bauplanlabs.com/how-to/operate/roll-back-a-table.md`
- Backfill a table:
  `https://docs.bauplanlabs.com/how-to/operate/backfill-a-table.md`
- Merge conflicts:
  `https://docs.bauplanlabs.com/how-to/publish/handle-merge-conflicts.md`
- Incremental workloads:
  `https://docs.bauplanlabs.com/how-to/performance/run-incremental-workloads.md`
