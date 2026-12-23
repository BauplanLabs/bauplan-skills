# Jobs: how many, how large, and when to run them together

## Fewer jobs

Every job pays to be submitted and planned, and reads its own inputs. When a
pipeline is split into many small jobs, look at their number before looking at
the code inside them. Merge jobs that run one after the other and hand over
whole tables, since inside one project the intermediate table is neither written
nor read back.

Do not split a DAG into jobs to make it parallel. Bauplan already runs
independent models of the same run at the same time. Independent chains that
share no tables belong in separate projects for a different reason: one can fail
without stopping the publication of the other.

When a later project reads a few columns or a small subset of a wide table,
consider writing a narrow table for it from the job that already holds the data.
This is worth an extra write only if the scan it avoids is large or repeated.

## Windows

Cut a step into windows when one job cannot hold its data, or when only recent
periods change. Use as few windows as memory allows, because each one is a job
with its own fixed cost, and reads again the tables that the windows share. Cut
along the column the output is partitioned by, usually a date, and pass the
bounds as run parameters.

The cut must not split a group. Every grouping key, window partition and join
key of the step must contain the column used for the cut, or be computed inside
one of its periods. If one operation needs another key, such as a total per
customer over all periods, do it in a later step, on the rows already reduced.

Write each window with `OVERWRITE_PARTITIONS`, with the same half-open interval
in the input `filter` and in `overwrite_filter`. A retry then replaces its
window. With `APPEND`, a retry duplicates it.

Windows of the same table must run one after another. Two jobs that write the
same table at the same time conflict when they merge their transactions, and the
second is rejected.

If the window boundaries or the partitioning have changed since the table was
first written, compare rows per partition with the source before relying on it:
partitions that no current window overwrites keep their old rows.

To recompute past windows with a scheduled pipeline, use the
`bauplan-backfill-and-rollback` skill.

## Late data

Rows often arrive after the period they belong to has been processed. Make each
run recompute the current period and a few before it. The length of this
lookback is a decision for the user: a longer one catches more late rows and
reprocesses more data, and rows that arrive after it are lost.

Partition the output by the time the event happened, since that is what
consumers filter on. Read the input by arrival time, which usually matches the
layout of the raw files, and also filter on event time to keep every returned
row inside `overwrite_filter`:

```python
filter = (
    "received_at >= $window_start AND received_at < $window_end "
    "AND created_at >= $window_start AND created_at < $window_end"
)
```

Without the second condition, an older event would be written next to the copy
already in the table. Compute the window from the scheduled time of the run and
not from the clock, because a delayed or retried run must cover the same window.

## Concurrency

Jobs that write different tables and do not read each other's outputs can run
together from a thread pool of bounded size. Start with few workers and raise
the number while each job keeps its usual duration. All jobs of an organization
share the same compute, and beyond that point they wait for each other. A light
job beside a heavy one often shortens the total; several heavy jobs together may
not. Decide on the end-to-end time.

Share one client between threads, but create one per process when using
`multiprocessing`, with the `spawn` start method.

## Driving runs from Python

An attached `client.run` has a timeout, 3600 seconds by default, and reaching it
cancels the remote job. For long runs, submit with `detach=True` and poll the
job:

```python
import time

import bauplan

# A tuple, because JobState is not hashable
TERMINAL_STATES = (
    bauplan.JobState.COMPLETE,
    bauplan.JobState.FAIL,
    bauplan.JobState.ABORT,
)


def wait_for_job(
    client: bauplan.Client,
    job_id: str | None,
    timeout_seconds: int,
    interval_seconds: int = 10,
) -> None:
    """Poll until the job stops, and raise unless it completed."""
    # A run that could not be submitted returns a state without a job ID
    if job_id is None:
        raise RuntimeError("the job was not submitted: no job ID returned")

    deadline = time.monotonic() + timeout_seconds

    # Past the deadline, cancel the job, otherwise it keeps using compute
    while (job := client.get_job(job_id)).status not in TERMINAL_STATES:
        if time.monotonic() > deadline:
            client.cancel_job(job_id)
            raise TimeoutError(
                f"job {job_id} did not finish in {timeout_seconds} seconds"
            )

        time.sleep(interval_seconds)

    # FAIL and ABORT do not raise on their own
    if job.status != bauplan.JobState.COMPLETE:
        raise RuntimeError(
            f"job {job_id} {job.human_readable_status}: {job.error_message}"
        )
```

Run on a data branch, never on `main`, and leave the merge to the user.

## Measuring

Compare two versions on the same branch state, with cache disabled and with no
other heavy job of yours running. Alternate them and repeat each at least three
times: the first run is often slower, and the same job varies between runs. A
gain smaller than that variation is not a result. Take the duration of a job
from its creation and finish times, not from the clock of the orchestrator,
which includes the polling. Record the job IDs with the timings, which lets
anyone return to the logs of a run that looks odd.
