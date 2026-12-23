---
name: bauplan-safe-ingestion
description: "Ingest data from object storage (S3 or GCS) into Bauplan safely using branch isolation and quality checks before publishing. Use when loading new data from S3 or GCS (s3:// or gs:// paths), importing parquet/csv/jsonl files, or when the user needs to safely load data with validation before merging to main."
allowed-tools:
  - Read
  - Write
  - Glob
  - Grep
  - Bash
  - WebFetch(domain:docs.bauplanlabs.com)
---

# Safe Ingestion

Safely ingest data from object storage into the Bauplan lakehouse by isolating
changes on a temporary branch, running quality checks, and leaving the validated
branch for the user to merge into `main`. This pattern is formally known as
Write-Audit-Publish (WAP) in the Iceberg ecosystem.

Implement this as a Python script using the `bauplan` SDK. Do NOT use CLI
commands for the ingestion itself.

## Environment Setup

Before writing the script, check whether the project uses `uv` (look for
`pyproject.toml` or `uv.lock`). If so, use `uv run python` to execute scripts
and `uv add` to install packages. Otherwise, use the system `python` and
`pip install`.

Ensure the required packages are installed:

- `bauplan` (the Bauplan Python SDK — required)
- `polars` (if validation logic needs DataFrame operations — zero-copy Arrow
  interop)

**Do not use pandas.** Bauplan's `client.query()` returns a PyArrow table
directly — you can access columns with `result.column("name")[0].as_py()` or
convert to Polars with `pl.from_arrow(result)`. No `.to_arrow()` call is needed.
By default, pandas copies the data and turns integer columns with nulls into
floats.

**The three phases:**

1. **Import** — load data onto a temporary branch (never `main`)
2. **Validate** — run quality checks before publishing
3. **Hand off**: give the user the validated branch and the commands to merge
   it. The user merges, never you

**Branch safety**: All operations happen on a temporary branch, NEVER on `main`.
Branches are kept open for inspection after success and, by default, after
failure.

**Never merge into `main`.** Do not run `bauplan branch merge`, do not call
`client.merge_branch`, and do not put either in the script, even when validation
passes. Print the merge commands and let the user run them.

**Atomic multi-table operations**: a merge is atomic. You can create or modify
multiple tables on a branch, and when the user merges it, either all changes
apply to main or none do. This enables safe multi-table ingestion workflows.

## Required User Input

Before writing the script, you MUST gather:

1. **Source path** (required): The URI pattern for the source data, on S3 (e.g.,
   `s3://bucket/path/*.parquet`) or GCS (e.g., `gs://bucket/path/*.parquet`)
2. **Table name** (required): The name for the target table
3. **Validation path** (required): See "Choosing a Validation Path" below
4. **Namespace** (optional): Prefer one namespace per source system or layer,
   such as `raw`, over the default `bauplan`. It must exist on the branch before
   the table is created
5. **Partitioning** (required for large tables): The column that readers filter
   on, usually a date. See [Choosing How to Load](#choosing-how-to-load)
6. **On failure behavior** (optional):
   - `inspect` (default): Leave the branch open for inspection/debugging
   - `delete`: Delete the failed branch

## Choosing How to Load

The script below creates a managed table and imports into it. Check first that
this is the right primitive:

| Situation | Use |
|---|---|
| A table that is kept and receives new files over time | Managed table: `create_table` once, then `import_data` on every run |
| Iceberg tables that another system maintains | `create_external_table_from_metadata`, registered again when that system moves forward |
| Files that need reshaping, deduplication or a replaced window before they are usable | `create_external_table_from_parquet` as a temporary staging table, then a pipeline that writes the managed table (`bauplan-data-pipeline`) |

Do not keep an external table over files that can expire or be rewritten.
Bauplan reads them in place, and a query fails as soon as one is missing.

**Partitioning is set when the table is created.** Pass `partitioned_by` to
`create_table`, for example `"day(created_at)"` or
`"month(created_at), country"`. It does not depend on how the source files are
organized. Take the coarsest transform that still lets readers skip most of the
table, and never partition on an identifier with many values.

**Check the files first** when the user does not know how they are organized, or
when they may be very small, very large or inconsistent. The recommended layout
is in the
[file layout guide](https://docs.bauplanlabs.com/how-to/import-and-lay-out-tables/lay-out-data-on-object-storage.md).

**Narrow the search URI.** Every import lists all the objects under it. On
recurring imports, point it at the prefix of the new files instead of the whole
bucket.

**What an import does to an existing table:**

- It only appends. It does not update, replace or remove rows.
- It skips files already imported into the table, which it recognizes by path. A
  file overwritten in place with new content is therefore skipped: new data must
  arrive under new object keys.
- It fails if the files have a column that the table does not have.
  `best_effort=True` makes it succeed by ignoring that column, and its data is
  lost without an error. Do not use it unless the user agrees to lose the
  column. To keep the column, load through a staging table and a pipeline with
  `APPEND` or `OVERWRITE_PARTITIONS`, which add new columns, or add it to the
  table first with `bauplan-table-migration`.

**Type conflicts.** If `create_table` fails because the files disagree on a
type, or infers a type the user does not want, plan the creation, change the
type, and apply the plan:

```python
import yaml

plan_state = client.plan_table_creation(
    table=TABLE_NAME,
    search_uri=SOURCE_URI,
    branch=branch_name,
    namespace=NAMESPACE,
)
plan = yaml.safe_load(plan_state.plan)

for column in plan["schema_info"]["detected_schemas"]:
    # All null in the source files, which leaves no type to infer
    if column["column_name"] == "coupon_code":
        column["dst_datatype"] = [{"datatype": "string"}]

client.apply_table_creation_plan(plan=yaml.safe_dump(plan))
```

Change only `dst_datatype`. Later imports are cast to the types set here.

## Choosing a Validation Path

Ask the user which situation they're in. This determines what validation code
goes into the script.

### Path A — "I don't know this data yet"

The user is importing data they haven't explored. They can't state expectations
because they don't know the shape yet.

**Action:** Generate the script with a minimal check — table is non-empty (row
count > 0). No further questions needed.

**Be honest about what this means:**

- No quality gate protects the merge. If the user merges the branch without
  inspecting it, bad data (wrong types, nulls in key columns, duplicates, stale
  records) lands on `main` and downstream consumers read it.
- Quality checks can be added to the script later, but they will not
  retroactively gate this import or any import run before the checks are added.

**Minimal validation code:**

```python
def validate_import(client, table_name, branch, namespace="bauplan"):
    fq_table = f"{namespace}.{table_name}"
    result = client.query(f"SELECT COUNT(*) as n FROM {fq_table}", ref=branch)
    row_count = result.column("n")[0].as_py()
    assert row_count > 0, f"{fq_table} has 0 rows after import"
    print(f"  Row count: {row_count}")
```

### Path B — "I know what I want to check"

The user can state expectations directly — specific columns, properties, and
severities. Examples:

- "user_id must be unique and have no nulls"
- "age must be between 0 and 120"
- "gender must be one of M, F, Non-binary"
- "engagement_score should have no nulls, warn if mean drops below 10"

**Action:** Gather the user's check specifications, then invoke the
`bauplan-data-quality-checks` skill to generate a `validate_import()` function.
Pass it:

- Table name and branch
- Context: ingestion
- The user's specifications as-is

The `bauplan-data-quality-checks` skill will translate the specifications into
validation code. Embed the resulting `validate_import()` function in the script.

**Do not ask about downstream pipelines or consumers.** The user has already
decided what to check. If a specification is incomplete (e.g., "check user_id"
without saying what property), ask about the specific check, not the pipeline's
purpose.

### Path C — "I'll add checks after I build the pipeline"

The user wants to import the data now and build the pipeline first. Once the
pipeline exists, the pipeline code will tell the agent exactly what to check.

**Action:** Generate the script with minimal validation (same as Path A). After
a successful import, tell the user:

> "The data is imported on branch `<branch_name>`. When your pipeline is ready,
> you can come back and add quality checks — the `bauplan-data-quality-checks`
> skill can read your `models.py` and derive checks from how the pipeline
> actually uses this table."

This is not a failure or a shortcut. It's the right order when the user doesn't
yet know what the data's consumers need.

---

## Script Template

```python
"""
Safe ingestion script for <TABLE_NAME>.
Write-Audit-Publish (WAP) pattern: import on an isolated branch, validate,
then leave the branch for review.
"""

import sys
import time

import bauplan


TABLE_NAME = "<table_name>"
SOURCE_URI = "<bucket_uri>"
NAMESPACE = "<namespace>"
# Column or transform that readers filter on, such as "day(created_at)",
# or None for a small table
PARTITIONED_BY: str | None = None


def validate_import(client, table_name, branch, namespace="bauplan"):
    """Run quality checks on the imported data. Raises on FAIL, prints on WARN."""
    fq_table = f"{namespace}.{table_name}"

    # --- Minimal check: table must be non-empty ---
    result = client.query(f"SELECT COUNT(*) as n FROM {fq_table}", ref=branch)
    row_count = result.column("n")[0].as_py()
    assert row_count > 0, f"{fq_table} has 0 rows after import"
    print(f"  Row count: {row_count}")

    # For Path B: replace the above with checks from the
    # bauplan-data-quality-checks skill.
    # For Path A/C: the above is sufficient.


def main():
    client = bauplan.Client()
    username = client.info().user.username
    timestamp = int(time.time())
    branch_name = f"{username}.import_{TABLE_NAME}_{timestamp}"

    print(f"Creating branch: {branch_name}")
    client.create_branch(branch=branch_name, from_ref="main")

    try:
        # === IMPORT PHASE ===
        print(f"\nPhase 1: Importing {SOURCE_URI} into '{TABLE_NAME}'...")

        # The namespace must exist on the branch before the table
        client.create_namespace(
            NAMESPACE, branch=branch_name, if_not_exists=True
        )

        # Create the table only the first time: recreating it would drop the
        # rows of earlier imports
        if not client.has_table(
            table=TABLE_NAME, ref=branch_name, namespace=NAMESPACE
        ):
            client.create_table(
                table=TABLE_NAME,
                search_uri=SOURCE_URI,
                branch=branch_name,
                namespace=NAMESPACE,
                partitioned_by=PARTITIONED_BY,
            )
            print("  Table schema created.")

        import_state = client.import_data(
            table=TABLE_NAME,
            search_uri=SOURCE_URI,
            branch=branch_name,
            namespace=NAMESPACE,
        )
        # import_data does not raise when the import fails
        if import_state.job_status != "SUCCESS":
            raise RuntimeError(f"import_data failed: {import_state.error}")
        print("  Data imported.")

        # === VALIDATION PHASE ===
        print("\nPhase 2: Running quality checks...")
        validate_import(client, TABLE_NAME, branch_name, NAMESPACE)

        # === HAND-OFF PHASE ===
        # The user reviews the branch and merges it, the script never does
        print(
            f"\nImport complete. Branch ready for inspection: '{branch_name}'"
        )
        print(
            f"To query:  bauplan query --ref {branch_name} "
            f'"SELECT * FROM {NAMESPACE}.{TABLE_NAME} LIMIT 10"'
        )
        print(
            f"To merge:  bauplan checkout main && bauplan branch merge {branch_name}"
        )
        print(f"To delete: bauplan branch rm {branch_name}")

    except Exception as exc:
        print(f"\nImport FAILED: {exc}")
        print(f"Branch preserved for debugging: '{branch_name}'")
        sys.exit(1)


if __name__ == "__main__":
    main()
```

## Key SDK Methods

| Method                                         | Description                                           |
|------------------------------------------------|-------------------------------------------------------|
| `bauplan.Client()`                             | Initialize the bauplan client                         |
| `client.info()`                                | Get client info; read the username from `.user.username` |
| `client.create_branch(name, from_ref="main")`  | Create a new branch from specified ref                |
| `client.has_branch(name)`                      | Check if branch exists                                |
| `client.delete_branch(name)`                   | Delete a branch                                       |
| `client.create_table(table, search_uri, ...)`  | Create table with schema inferred from source files   |
| `client.import_data(table, search_uri, ...)`   | Import data from the source files into table          |
| `client.query(query, ref)`                     | Run SQL query, returns a PyArrow Table directly       |
| `client.has_table(table, ref, namespace)`      | Check if table exists on branch                       |

## Workflow Checklist

- [ ] Ask user for: source path, namespace and table name, partition column,
      on_failure
- [ ] Confirm that a managed table is the right way to load this data
- [ ] Ask which validation path: A (don't know data), B (know what to check), or
      C (will add checks later)
- [ ] Path A or C: write script with minimal validation
- [ ] Path B: gather check specifications, invoke `bauplan-data-quality-checks`
      skill, embed result in script
- [ ] Run script: `python <script_name>.py`
- [ ] Verify output shows row count > 0
- [ ] Give the user the branch name and the merge commands, and do not merge

## Example Output

**Successful run**:

```text
Imported 15234 rows
Import complete. Branch ready for inspection: 'alice.import_orders_1704067200'.
To merge manually: bauplan checkout main && bauplan branch merge alice.import_orders_1704067200
```

**Failed run (on_failure="inspect")**:

```text
Import failed: No data was imported
Branch preserved for inspection/debugging: 'alice.import_orders_1704067200'
```

## Strengthening Validation Later

If the user chose Path A or C and wants to add checks to an existing script:

1. Invoke the `bauplan-data-quality-checks` skill with context: ingestion.
2. The user provides either:
   - Their own check specifications (they now know the data)
   - A path to `models.py` (they built the pipeline and want checks derived from
     it)
3. The `bauplan-data-quality-checks` skill reads the existing script, finds the
   validate phase, and replaces the minimal check with proper validation logic.

Checks added after an import do not gate any previous run. If the data is
already on `main`, it's there without quality validation.

## Appending to Existing Tables

The same script appends to a table that already exists on `main`: the branch
starts from `main`, `has_table` returns true, and only `import_data` runs. An
import skips files it has already imported into the table, identified by path,
and appends the rows of the others.

Keep the `job_status` check. `import_data` does not raise when it fails, and the
row count check alone still passes on the rows that were already there.

Pass `replace=True` to `create_table` only when the user explicitly asks to
rebuild the table. It drops every existing row and the import history, which
means the branch then holds only the files matching `SOURCE_URI`.

The validate and hand-off phases remain the same. New rows are sandboxed on the
branch until the user merges it.

## Merge After Inspection (User Only)

The branch is left open for review. These are the commands the user runs to
publish it, and you must not run them:

```bash
bauplan checkout main
bauplan branch merge <branch_name>
bauplan branch rm <branch_name>  # optional cleanup
```

The branch name is printed by the script upon completion.

---

## Reference

When unsure about a method signature, CLI flag, or concept, fetch the relevant
doc page via `WebFetch` rather than guessing. Pages are markdown and
LLM-friendly.

**Python SDK:** `https://docs.bauplanlabs.com/reference/bauplan.md`

**Relevant guides and concept pages:**

- Import data:
  `https://docs.bauplanlabs.com/how-to/ingest-from-a-source/index.md`
- Schema conflicts and casting:
  `https://docs.bauplanlabs.com/how-to/import-and-lay-out-tables/control-types-at-import.md`
- Managed and external tables:
  `https://docs.bauplanlabs.com/how-to/import-and-lay-out-tables/choose-between-managed-and-external-tables.md`
- Staging and transforming at import:
  `https://docs.bauplanlabs.com/how-to/import-and-lay-out-tables/transform-data-at-import-time.md`
- File layout:
  `https://docs.bauplanlabs.com/how-to/import-and-lay-out-tables/lay-out-data-on-object-storage.md`
- Data branches: `https://docs.bauplanlabs.com/concepts/catalog-and-branches.md`
- Tables and namespaces: `https://docs.bauplanlabs.com/concepts/tables.md`

**Full doc index:** `https://docs.bauplanlabs.com/llms.txt`

**CLI:** The `bauplan` CLI is self-documenting:

- `bauplan --help` — lists all available commands
- `bauplan <command> --help` — shows arguments and options for a specific
  command (e.g., `bauplan branch --help`, `bauplan table import --help`)

**Validating generated Python:** After writing or updating the ingestion script,
run `uvx ruff check` and `uvx ruff format` to catch syntax errors and style
issues, and `uvx ty check` to catch type errors. These verify the code compiles
and the SDK calls are well-formed without executing it.
