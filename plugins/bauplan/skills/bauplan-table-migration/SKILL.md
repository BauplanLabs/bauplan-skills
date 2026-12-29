---
name: bauplan-table-migration
description: "Scaffolds and prepares a schema migration for an existing Bauplan table: adding, dropping, renaming or retyping a column while keeping its rows, column docs, comment and partitioning. Writes a migrations/<UTC timestamp>_<description>/ folder with two Bauplan projects and a script, builds the migrated table on a working branch, and leaves its publication to the user. Use whenever the user wants to change the schema of a table already in Bauplan, for example 'add a column discount_code to orders', 'change the type of amount to decimal', 'drop column legacy_id from customers', 'the upstream schema changed', 'the import fails because of a new column'. Do NOT use to change what a scheduled pipeline writes from now on (use bauplan-data-pipeline), to import files (use bauplan-safe-ingestion) or to bring back an earlier state of a table (use bauplan-backfill-and-rollback)."
allowed-tools:
  - Bash(bauplan:*)
  - Bash(uv:*)
  - Bash(uvx:*)
  - Bash(cp:*)
  - Bash(ls:*)
  - Bash(mkdir:*)
  - Read
  - Write
  - Edit
  - Glob
  - Grep
  - WebFetch(domain:docs.bauplanlabs.com)
---

# Migrate the schema of a table

## Do you need a migration

| Change | What to do |
| --- | --- |
| The table is written by a pipeline with `REPLACE` | No migration. Change the pipeline: its next run writes the new schema |
| A new column in the output of a pipeline that uses `APPEND` or `OVERWRITE_PARTITIONS` | No migration. The next run adds the column, null in the existing rows |
| A new column in files loaded with `import_data` | Migrate. The import fails on a column that the table does not have |
| A column removed, renamed or retyped | Migrate |
| A field changes inside a nested column | Suggest storing the column as `string` and parsing it in the pipelines that read it. This is one migration, after which such changes need none |

If no migration is needed, say so and stop.

## How it works

There is no `ALTER TABLE`: a column is removed or retyped by writing the table
again. A pipeline cannot read the table it writes, hence the migration goes
through an intermediate table. On a working branch, the first project writes
`<table>_migrated`. The script then deletes `<table>`, and the second project
writes it again from `<table>_migrated`.

The new table is created from scratch, and keeps only what the second project
declares: column docs from the `TableSchema`, the comment from the docstring,
the partitioning from `partitioned_by`. This is why the workflow starts from the
current schema.

To publish, `revert_table` replaces that one table on `main` in a single commit.
Merging the working branch would also bring over the intermediate table.

```text
migrations/                                   # one-off migrations, never scheduled
  <YYYYMMDDHHMMSS>_<short_description>/
    main.py                                   # prepare and publish
    migrate/                                  # <table> -> <table>_migrated
    copy_back/                                # <table>_migrated -> <table>
```

## Workflow

### 1. Read the table as it is now

```bash
uv run <this skill's directory>/scripts/describe_table.py <table> \
  --namespace <namespace> --ref main
```

It prints the table comment, `PARTITIONED_BY`, and a `TableSchema` class with
the type and doc of every column. Types without a Bauplan name, such as decimals
and nested types, come out as `bauplan.Any` with the Iceberg type in a comment.
If it lists partition fields to translate by hand, ask the user which column
they come from.

Confirm the exact change with the user: the columns, the new type, and, for an
added column, whether existing rows stay null or get a value. Ask what should
happen to values that do not fit a new type.

### 2. Create the folder

Put it at the root of the repository, outside the folders that the orchestrator
runs:

```bash
bauplan init migrations/<folder>/migrate --name migrate_<table>
bauplan init migrations/<folder>/copy_back --name copy_back_<table>
cp <this skill's directory>/template/main.py migrations/<folder>/
cp <this skill's directory>/template/migrate/models.py migrations/<folder>/migrate/
cp <this skill's directory>/template/copy_back/models.py migrations/<folder>/copy_back/
```

### 3. Fill the models

1. Paste the printed schema into `MigratedSchema` in both files and apply the
   change. The two classes must be identical. Give a new column a `doc`.
2. Replace `TABLE_NAME` and `CHANGE_DESCRIPTION`.
3. In `migrate/models.py`, keep the line for this change and delete the other
   examples.
4. In `copy_back/models.py`, use the printed comment as the docstring and the
   printed list as `PARTITIONED_BY`. Remove the argument if the list is empty.

No placeholder must remain. `main.py` needs `bauplan` and `typer` in the
environment of the repository.

### 4. Check and prepare

```bash
uvx ruff check migrations/<folder>
uvx ty check migrations/<folder>
```

Tell the user that rows written to the table on `main` from this point until
publication would not be in the migrated table, and that its imports and
scheduled pipelines must be paused. Then, once they agree, build it:

```bash
python migrations/<folder>/main.py prepare <table> --namespace <namespace>
```

`prepare` writes only on `<username>.migrate-<table>-<timestamp>`. It stops if
the partitioning or the number of rows changed. If it fails, `main` is untouched
and the branch is left for inspection.

### 5. Verify and hand over

Compare the two versions with `bauplan table get <namespace>.<table>` on `main`
and on the working branch: columns, types, docs, comment, partitions. For a
retyped column, also compare the nulls and a few aggregates.

Then give the user:

1. what changed, with the evidence;
2. the `publish` command printed by `prepare`. It requires admin rights on
   `main`, and refuses to run if the table changed on `main` in the meantime;
3. what must be ready before writers resume: the pipelines that read the table
   must accept the new schema, and those that write it must produce it. An old
   writer that appends a dropped column adds it back;
4. the command that deletes the working branch after publication,
   `bauplan branch rm <branch>`.

## Limits

1. The models load the whole table into memory. For a large table, tell the user
   before preparing it.
2. A cast fails on the first value that does not fit, and the migration stops.
   Do not switch to a lenient cast, which turns those values into nulls, unless
   the user asks for it.
3. An external table cannot be migrated this way without becoming a managed one.
   Tell the user, and ask whether the system that owns the files should change
   instead.
