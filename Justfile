root := justfile_directory()

_list:
    @just --list --unsorted

# Upgrade every Python dependency
[group("installation")]
upgrade:
    @cd {{root}} && uv lock --upgrade
    @cd {{root}} && uv sync --all-packages

# Format and lint the Python and Markdown files
[group("code-quality")]
format:
    @cd {{root}} && uv run --frozen ruff format
    @cd {{root}} && uv run --frozen ruff check --fix
    @cd {{root}} && uv run --frozen ty check
    @cd {{root}} && uv run --frozen rumdl fmt .
    @cd {{root}} && uv run --frozen rumdl check .
