from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated

import bauplan
import typer

# The two projects live next to this script
MIGRATION_DIR = Path(__file__).parent

app = typer.Typer(add_completion=False, no_args_is_help=True)

TableArgument = Annotated[str, typer.Argument(help="Table to migrate")]
NamespaceOption = Annotated[str, typer.Option(help="Namespace of the table")]


def run_project(
    client: bauplan.Client,
    project: str,
    branch: str,
    namespace: str,
    timeout_seconds: int,
) -> None:
    """Run one of the two projects on the working branch, and stop if it does not succeed."""
    state = client.run(
        project_dir=str(MIGRATION_DIR / project),
        ref=branch,
        namespace=namespace,
        client_timeout=timeout_seconds,
    )

    # A failed run does not raise, it is reported in the state
    if state.job_status != "SUCCESS":
        raise RuntimeError(
            f"{project} failed on {branch} in job {state.job_id}: {state.error}"
        )


@app.command()
def prepare(
    table: TableArgument,
    namespace: NamespaceOption,
    base_branch: Annotated[
        str, typer.Option(help="Branch that holds the table to migrate")
    ] = "main",
    timeout_seconds: Annotated[
        int, typer.Option(help="Timeout of each run, which also cancels it")
    ] = 3600,
) -> None:
    """Write the table with its new schema on a working branch, and leave the base branch untouched."""
    client = bauplan.Client()

    # Pin the state the migration starts from, which publish compares with the base branch later
    source_ref = f"{base_branch}@{client.get_branch(base_branch).hash}"
    original = client.get_table(
        table=table, ref=source_ref, namespace=namespace
    )

    # A new branch for every attempt, because a failed attempt may have already deleted the table
    stamp = datetime.now(UTC).strftime("%Y%m%d%H%M%S")
    branch = f"{client.info().user.username}.migrate-{table}-{stamp}"
    client.create_branch(branch=branch, from_ref=source_ref)

    # A pipeline cannot read the table it writes, hence the intermediate table and the deletion
    run_project(
        client=client,
        project="migrate",
        branch=branch,
        namespace=namespace,
        timeout_seconds=timeout_seconds,
    )
    client.delete_table(table=table, branch=branch, namespace=namespace)
    run_project(
        client=client,
        project="copy_back",
        branch=branch,
        namespace=namespace,
        timeout_seconds=timeout_seconds,
    )

    # The table was created from scratch, and would lose silently whatever copy_back does not declare
    migrated = client.get_table(table=table, ref=branch, namespace=namespace)
    original_partitions = [
        (field.name, field.transform) for field in original.partitions
    ]
    migrated_partitions = [
        (field.name, field.transform) for field in migrated.partitions
    ]

    if migrated_partitions != original_partitions:
        raise RuntimeError(
            f"partitioning changed from {original_partitions} to {migrated_partitions} on {branch}"
        )

    if migrated.records != original.records:
        raise RuntimeError(
            f"rows changed from {original.records} to {migrated.records} on {branch}"
        )

    typer.echo(f"Migrated table ready on {branch}. To publish it:")
    typer.echo(
        f"python {MIGRATION_DIR / 'main.py'} publish {table} --namespace {namespace} "
        f"--branch {branch} --source-ref {source_ref}"
    )


@app.command()
def publish(
    table: TableArgument,
    namespace: NamespaceOption,
    branch: Annotated[
        str, typer.Option(help="Working branch written by prepare")
    ],
    source_ref: Annotated[
        str, typer.Option(help="Ref printed by prepare, as <branch>@<hash>")
    ],
) -> None:
    """Replace the table on the base branch with the migrated one, in one commit."""
    client = bauplan.Client()
    base_branch = source_ref.partition("@")[0]

    # Rows written to the base branch after prepare are not in the migrated table and would be lost
    before = client.get_table(table=table, ref=source_ref, namespace=namespace)
    now = client.get_table(table=table, ref=base_branch, namespace=namespace)

    if now.metadata_location != before.metadata_location:
        raise RuntimeError(
            f"{table} changed on {base_branch} after prepare: pause its writers and run prepare again"
        )

    # Unlike a merge, this brings over one table, without the intermediate one
    client.revert_table(
        table=table,
        namespace=namespace,
        source_ref=branch,
        into_branch=base_branch,
        replace=True,
        commit_properties={"migration": MIGRATION_DIR.name},
    )


if __name__ == "__main__":
    app()
