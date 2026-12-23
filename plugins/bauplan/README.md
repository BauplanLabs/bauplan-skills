# Bauplan Skills Plugin

Skills for working with [Bauplan](https://www.bauplanlabs.com/).

## What is Bauplan?

Bauplan is a serverless data platform. It lets you build data pipelines as
Python/SQL DAGs, run them on managed infrastructure, and manage data with
Git-like branching on Apache Iceberg tables. All data operations are
branch-isolated and merge-safe.

## Installation

The skills are plain Markdown files with a few scripts and templates, and work
with any coding agent that supports skills. They need the Bauplan CLI and an API
key: see
[how to install Bauplan](https://docs.bauplanlabs.com/learn/install-bauplan).

### Claude Code

```sh
claude plugin marketplace add BauplanLabs/bauplan-skills
claude plugin install bauplan@bauplan-skills
```

To update to the latest version, run:

```sh
claude plugin update bauplan@bauplan-skills
```

### Codex

```sh
codex plugin marketplace add BauplanLabs/bauplan-skills
codex plugin add bauplan@bauplan-skills
```

To update to the latest version, run:

```sh
codex plugin marketplace upgrade bauplan-skills
```

### Other agents

[Set up your agent](https://docs.bauplanlabs.com/learn/set-up-your-agent) covers
the other supported agents, the Bauplan MCP server, the documentation in
Markdown and the `AGENTS.md` file to add to your project.

## Skills

### bauplan-explore-data

Read-only exploration of tables. Inspects namespaces, schemas, samples, and runs
profiling queries. Produces a `summary.md` with findings.

**When to use:** You want to understand what data exists before building
anything.

### bauplan-data-assessment

Assesses whether a business question can be answered with available data. Maps
business concepts to tables and columns, checks quality, validates semantic fit,
and renders a verdict (answerable / partially answerable / not answerable).

**When to use:** A user asks "can we figure out X from what we have?"

### bauplan-data-pipeline

Creates data pipeline projects with Python and SQL models. Handles project setup
(`bauplan_project.yaml`), model writing with I/O pushdown, materialization
strategies, and dry-run validation.

**When to use:** Starting a new pipeline or adding models to an existing one.

### bauplan-safe-ingestion

Ingests data from object storage using the Write-Audit-Publish (WAP) pattern:
import on an isolated branch, validate, then hand the branch to the user, who
merges it to main. Supports three validation paths depending on how well the
user knows the data.

**When to use:** Loading new data from S3 or GCS into Bauplan.

### bauplan-debug-and-fix-pipeline

Structured diagnosis and repair for failed pipeline jobs. Pins the exact failing
data state, collects evidence, traces root cause upstream, applies a minimal
fix, and reruns. Evidence first, changes second.

**When to use:** A `bauplan run` has failed and you need to understand why.

### bauplan-data-quality-checks

Generates data quality check code in two forms: pipeline expectations
(`expectations.py` with `@bauplan.expectation()`) or ingestion validation
(`validate_import()` for WAP scripts). Derives checks from pipeline code or user
specifications.

**When to use:** Adding quality gates to a pipeline or ingestion workflow.

### bauplan-data-semantics

Reads and drafts the semantic layer: the table and column documentation stored
in Iceberg and versioned per data branch. It drafts text only, and a pipeline
run writes it to the catalog.

**When to use:** You need to know what a table or column means before querying
it, or a pipeline needs documentation written.

### bauplan-migrate-to-typed-sdk

Migrate an existing codebase using Bauplan < 0.3.0 to the Bauplan SDK 0.3.0+
which features type annotations.

**When to use:** Migrating older codebases to the typed SDK.

### bauplan-performance-optimization

Designs new pipelines to be fast from the first version, and makes existing
pipelines and SQL queries faster without changing their outputs. Puts SQL models
as first nodes, decides what is materialized, narrows inputs, restructures
models, projects and jobs, and proposes a partitioning plan backed by the
measured data. Also covers slow SQL joins and outputs, late data and concurrent
runs. `bauplan-data-pipeline` loads it before writing any model.

**When to use:** A pipeline or a model is about to be written, or an existing
one is slow, writes too many intermediate tables, or needs a partitioning or
incremental strategy.

### bauplan-table-migration

Changes the schema of an existing table while keeping its rows, documentation
and partitioning. It writes a migration folder and builds the new table on a
branch. The user publishes it.

**When to use:** A column must be added, dropped, renamed or retyped.

### bauplan-backfill-and-rollback

Repairs tables that hold wrong or missing data, by returning them to an earlier
state or by recomputing past periods with the scheduled pipeline. The work is
done and checked on a branch, which the user merges.

**When to use:** Bad data has reached `main`, or past periods must be computed
again.

## How It Works

Each skill is a structured workflow that the agent follows autonomously. Skills
use the Bauplan Python SDK and CLI for all data operations. Key principles:

- **Branch safety** — never operate on `main` directly
- **User-only merges**: agents never merge a data branch into `main`, they hand
  it to the user
- **Explicit refs** — all queries target a specific branch or commit
- **Phased execution** — skills run in sequential phases with user checkpoints
- **Evidence first** — understand the data before making changes

## Plugin Components

### Skills

| Skill | Folder |
|-------|--------|
| bauplan-explore-data | `skills/bauplan-explore-data/` |
| bauplan-data-assessment | `skills/bauplan-data-assessment/` |
| bauplan-data-pipeline | `skills/bauplan-data-pipeline/` |
| bauplan-safe-ingestion | `skills/bauplan-safe-ingestion/` |
| bauplan-debug-and-fix-pipeline | `skills/bauplan-debug-and-fix-pipeline/` |
| bauplan-data-quality-checks | `skills/bauplan-data-quality-checks/` |
| bauplan-data-semantics | `skills/bauplan-data-semantics/` |
| bauplan-migrate-to-typed-sdk | `skills/bauplan-migrate-to-typed-sdk/` |
| bauplan-performance-optimization | `skills/bauplan-performance-optimization/` |
| bauplan-table-migration | `skills/bauplan-table-migration/` |
| bauplan-backfill-and-rollback | `skills/bauplan-backfill-and-rollback/` |

### Files

```text
plugins/bauplan/
  .claude-plugin/
    plugin.json              # Plugin metadata
  skills/
    bauplan-explore-data/
      SKILL.md               # Data exploration skill
    bauplan-data-assessment/
      SKILL.md               # Data feasibility assessment
    bauplan-data-pipeline/
      SKILL.md               # Pipeline creation skill
      examples.md            # Advanced pipeline examples
    bauplan-safe-ingestion/
      SKILL.md               # Object storage ingestion with WAP pattern
    bauplan-debug-and-fix-pipeline/
      SKILL.md               # Pipeline debugging skill
    bauplan-data-quality-checks/
      SKILL.md               # Quality check generation
      ingestion_validation.py    # Example: WAP validation
      pipeline-expectations.py   # Example: pipeline expectations
    bauplan-data-semantics/
      SKILL.md               # Table and column documentation skill
    bauplan-migrate-to-typed-sdk/
      SKILL.md               # Migration skill
      examples.md            # Comprehensive set of examples
    bauplan-performance-optimization/
      SKILL.md               # Performance optimization skill
      jobs.md                # Windows, late data, concurrency and measurement
      partitioning.md        # Profiling queries and partitioning heuristics
      patterns.md            # Before/after optimization patterns
      sql.md                 # Slow queries and SQL model limits
    bauplan-table-migration/
      SKILL.md               # Schema migration skill
      scripts/describe_table.py  # Prints the schema of a table as code
      template/              # Files copied into each migration
    bauplan-backfill-and-rollback/
      SKILL.md               # Rollback and backfill skill
      template/              # Files copied into each backfill
  README.md
```

## Metadata

- **Author:** [Bauplan](https://www.bauplan.com/)
- **License:** MIT
