import time
from datetime import UTC, date, datetime, timedelta
from typing import Annotated

import bauplan
import config
import typer
from bauplan.exceptions import MergeConflictError

# Whole days only: a time would be lost, since the projects filter on dates
DATE_FORMATS = ["%Y-%m-%d"]
TERMINAL_STATES = (
    bauplan.JobState.COMPLETE,
    bauplan.JobState.FAIL,
    bauplan.JobState.ABORT,
)


def split_range(start: date, end: date) -> list[tuple[date, date]]:
    """Split [start, end) into consecutive half-open intervals, oldest first."""
    intervals = []

    # The last interval is shorter when the range does not divide evenly
    while start < end:
        interval_end = min(start + timedelta(days=config.INTERVAL_DAYS), end)
        intervals.append((start, interval_end))
        start = interval_end

    return intervals


def wait_for_safe_merge_minute() -> None:
    """Sleep while the scheduled runs may be merging into the base branch."""
    now = datetime.now(UTC)

    # Modulo 60, because the unsafe minutes can run into the next hour, such as from 50 to 10
    window_length = (
        config.UNSAFE_MERGE_TO_MINUTE - config.UNSAFE_MERGE_FROM_MINUTE
    ) % 60
    minutes_into_window = (now.minute - config.UNSAFE_MERGE_FROM_MINUTE) % 60

    # Wait until the first safe minute starts
    if minutes_into_window < window_length:
        minutes_left = window_length - minutes_into_window
        time.sleep(minutes_left * 60 - now.second)


def create_timestamped_branch(
    client: bauplan.Client, prefix: str, from_ref: str
) -> str:
    """Create a new branch, failing on a name already taken instead of reusing the branch of another run."""
    stamp = datetime.now(UTC).strftime("%Y%m%d%H%M%S")
    branch = f"{client.info().user.username}.{prefix}-{stamp}"
    client.create_branch(branch=branch, from_ref=from_ref)
    return branch


def run_project(
    client: bauplan.Client,
    project_dir: str,
    branch: str,
    namespace: str,
    parameters: dict[str, str | int | float | bool | None],
) -> None:
    """Run a project and wait for it, failing when the job does not complete."""
    # Detached, because an attached run that loses its client is cancelled
    state = client.run(
        project_dir=project_dir,
        ref=branch,
        namespace=namespace,
        parameters=parameters,
        detach=True,
    )
    if state.job_id is None:
        raise RuntimeError(f"{project_dir} was not submitted: {state.error}")

    deadline = time.monotonic() + config.RUN_TIMEOUT.total_seconds()

    while (job := client.get_job(state.job_id)).status not in TERMINAL_STATES:
        # A run left behind would keep writing on a branch about to be deleted
        if time.monotonic() > deadline:
            client.cancel_job(state.job_id)
            raise TimeoutError(
                f"{project_dir} still running after {config.RUN_TIMEOUT}: {job.id}"
            )

        time.sleep(5)

    if job.status != bauplan.JobState.COMPLETE:
        raise RuntimeError(
            f"{project_dir} {job.human_readable_status} in job {job.id}: {job.error_message}"
        )


def compute_and_stage(
    client: bauplan.Client, work_branch: str, start: date, end: date
) -> None:
    """Run every scheduled project over the interval, and copy the rows it rewrote into the stage namespace."""
    for project_dir, namespace in config.SCHEDULED_PROJECTS:
        run_project(
            client=client,
            project_dir=project_dir,
            branch=work_branch,
            namespace=namespace,
            parameters=config.scheduled_parameters(start, end),
        )

    client.create_namespace(
        config.STAGE_NAMESPACE, branch=work_branch, if_not_exists=True
    )
    run_project(
        client=client,
        project_dir=config.STAGE_PROJECT,
        branch=work_branch,
        namespace=config.STAGE_NAMESPACE,
        parameters=config.copy_parameters(start, end),
    )


def swap_from_stage(
    client: bauplan.Client,
    swap_branch: str,
    work_branch: str,
    start: date,
    end: date,
) -> None:
    """Overwrite the interval in the published tables of the swap branch with the staged rows."""
    stage_tables = [
        table.name
        for table in client.get_tables(
            ref=work_branch, filter_by_namespace=config.STAGE_NAMESPACE
        )
    ]

    # The base branch has no stage namespace, hence these copies never conflict
    client.create_namespace(
        config.STAGE_NAMESPACE, branch=swap_branch, if_not_exists=True
    )
    for table in stage_tables:
        client.revert_table(
            table=table,
            namespace=config.STAGE_NAMESPACE,
            source_ref=work_branch,
            into_branch=swap_branch,
        )

    for project_dir, namespace in config.PUBLISH_PROJECTS:
        run_project(
            client=client,
            project_dir=project_dir,
            branch=swap_branch,
            namespace=namespace,
            parameters=config.copy_parameters(start, end),
        )

    # The stage namespace must not reach the base branch
    for table in stage_tables:
        client.delete_table(
            table=table, branch=swap_branch, namespace=config.STAGE_NAMESPACE
        )
    client.delete_namespace(config.STAGE_NAMESPACE, branch=swap_branch)


def publish_with_swap(
    client: bauplan.Client, base_branch: str, start: date, end: date
) -> None:
    """Compute the interval once on a work branch, then publish it through short swap branches, retrying only the swap when the merge conflicts."""
    # The work branch is never merged, hence it can be created at any minute
    work_branch = create_timestamped_branch(
        client=client, prefix="backfill-work", from_ref=base_branch
    )

    try:
        # The expensive part runs once, however many swaps it takes to publish it
        compute_and_stage(
            client=client, work_branch=work_branch, start=start, end=end
        )

        for _ in range(config.MAX_MERGE_ATTEMPTS):
            # The swap branch must hold every merge of the scheduled runs that precedes its own,
            # hence it is created once they are done
            wait_for_safe_merge_minute()
            swap_branch = create_timestamped_branch(
                client=client, prefix="backfill-swap", from_ref=base_branch
            )

            try:
                swap_from_stage(
                    client=client,
                    swap_branch=swap_branch,
                    work_branch=work_branch,
                    start=start,
                    end=end,
                )

                # The swap can end inside the unsafe minutes, hence the second check
                wait_for_safe_merge_minute()
                client.merge_branch(
                    source_ref=swap_branch,
                    into_branch=base_branch,
                    commit_message=f"Merge {swap_branch} into {base_branch}",
                )
                return
            except MergeConflictError:
                # A scheduled run merged after the swap branch was created. Merging again would
                # conflict again, while a new swap branch starts from what that run wrote
                continue
            finally:
                client.delete_branch(swap_branch, if_exists=True)

        raise RuntimeError(
            f"merge into {base_branch} still conflicting after {config.MAX_MERGE_ATTEMPTS} swaps"
        )
    finally:
        client.delete_branch(work_branch, if_exists=True)


def main(
    start: Annotated[
        datetime,
        typer.Option(
            formats=DATE_FORMATS, help="First day of the range, in UTC"
        ),
    ],
    end: Annotated[
        datetime,
        typer.Option(
            formats=DATE_FORMATS,
            help="Day after the last one of the range, in UTC",
        ),
    ],
    base_branch: Annotated[
        str,
        typer.Option(
            help="Branch the intervals are published into; try a test branch first"
        ),
    ],
) -> None:
    """Recompute a range of past periods and publish it into a branch that the scheduled runs keep writing to."""
    if start >= end:
        raise typer.BadParameter(f"start {start} is not before end {end}")

    client = bauplan.Client()

    # Typer has no option of type date, hence the conversion here
    intervals = split_range(start=start.date(), end=end.date())

    # Intervals already merged stay published when a later one fails
    for interval_start, interval_end in intervals:
        try:
            publish_with_swap(
                client=client,
                base_branch=base_branch,
                start=interval_start,
                end=interval_end,
            )
        except Exception:
            typer.echo(
                f"stopped: resume with --start {interval_start.isoformat()}",
                err=True,
            )
            raise

        typer.echo(
            f"published {interval_start.isoformat()}..{interval_end.isoformat()} into {base_branch}"
        )


if __name__ == "__main__":
    typer.run(main)
