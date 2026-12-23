# /// script
# requires-python = ">=3.13,<3.15"
# dependencies = [
#     "bauplan>=0.3.9",
#     "typer>=0.29",
# ]
# ///
import keyword
from typing import Annotated

import bauplan
import typer

app = typer.Typer(add_completion=False, no_args_is_help=True)

# Iceberg type, as reported by get_table, to the typed SDK field type that writes it back unchanged
FIELD_TYPES = {
    "boolean": "bauplan.Bool",
    "int": "bauplan.Int32",
    "long": "bauplan.Int64",
    "double": "bauplan.Float64",
    "string": "bauplan.String",
    "date": "bauplan.Date32",
    "timestamp": "bauplan.TimestampMicro",
    "timestamptz": "bauplan.TimestampMicroUTC",
    "timestamp_ns": "bauplan.TimestampNano",
    "timestamptz_ns": "bauplan.TimestampNanoUTC",
    "binary": "bauplan.Binary",
}

# Transforms whose partition field Iceberg names `<source column>_<transform>` by default
TIME_TRANSFORMS = ("year", "month", "day", "hour")


def field_line(
    name: str, iceberg_type: str, required: bool, doc: str | None
) -> str:
    """Render one column of the TableSchema class"""

    # Types the typed SDK cannot spell (float, decimal, list, struct, map, uuid, time) go through
    # unvalidated as bauplan.Any, which keeps the Arrow type the pipeline returns
    field_type = FIELD_TYPES.get(iceberg_type, "bauplan.Any")
    annotation = field_type if required else f"{field_type} | None"

    arguments = []
    attribute = name

    # A column name that is not a Python identifier needs an attribute name plus `name=`
    if not name.isidentifier() or keyword.iskeyword(name):
        attribute = "".join(c if c.isalnum() else "_" for c in name).lstrip(
            "0123456789"
        )
        attribute = (
            f"column_{attribute}"
            if keyword.iskeyword(attribute) or not attribute
            else attribute
        )
        arguments.append(f"name={name!r}")

    if doc:
        arguments.append(f"doc={doc!r}")

    comment = (
        ""
        if field_type != "bauplan.Any"
        else f"  # Iceberg type {iceberg_type}"
    )
    return f"    {attribute}: Annotated[{annotation}, bauplan.TableField({', '.join(arguments)})]{comment}"


def partition_spec(partitions: list) -> tuple[list[str], list[str]]:
    """Turn the partition fields of the table into `partitioned_by` entries, and list those that cannot be"""

    spec: list[str] = []
    unresolved: list[str] = []
    for partition in partitions:
        if partition.transform == "identity":
            spec.append(partition.name)
        elif partition.transform in TIME_TRANSFORMS and partition.name.endswith(
            f"_{partition.transform}"
        ):
            source = partition.name.removesuffix(f"_{partition.transform}")
            spec.append(f"{partition.transform}({source})")
        else:
            # Bucket and truncate transforms, or a partition field with a non-default name: the
            # source column is not recoverable from the name alone
            unresolved.append(f"{partition.name} ({partition.transform})")
    return spec, unresolved


@app.command()
def describe(
    table: Annotated[str, typer.Argument(help="Table to describe")],
    namespace: Annotated[str, typer.Option(help="Namespace of the table")],
    ref: Annotated[
        str, typer.Option(help="Ref the table is read from")
    ] = "main",
    profile: Annotated[str | None, typer.Option(help="Bauplan profile")] = None,
) -> None:
    """Print the TableSchema, docstring and partitioned_by that write the table back with the same schema, docs and partitioning"""

    client = bauplan.Client(profile=profile)
    described = client.get_table(table, ref=ref, namespace=namespace)

    spec, unresolved = partition_spec(described.partitions)
    class_name = (
        "".join(part.capitalize() for part in table.split("_")) + "Schema"
    )

    lines = [
        f"# {described.namespace}.{described.name} on {ref}",
        f"# Table comment, to be used as the docstring of the copy-back model: {described.comment!r}",
        f"PARTITIONED_BY = {spec!r}",
    ]
    if unresolved:
        lines.append(
            f"# Partition fields to translate by hand: {', '.join(unresolved)}"
        )

    lines += [
        "",
        "",
        f"class {class_name}(bauplan.TableSchema):",
        f'    """{described.comment or f"Schema of {table}"}"""',
        "",
    ]
    lines += [
        field_line(f.name, f.type, f.required, f.doc) for f in described.fields
    ]

    typer.echo("\n".join(lines))


if __name__ == "__main__":
    app()
