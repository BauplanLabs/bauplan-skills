from datetime import date, timedelta
from pathlib import Path

# What changes from one backfill to the next: backfill.py is used as it is

PROJECTS_DIR = Path(__file__).parent / "projects"

# The scheduled projects that compute the tables, each with the namespace the schedule passes to it.
# They run in this order within each interval, because each one reads what the previous ones wrote
SCHEDULED_PROJECTS: tuple[tuple[str, str], ...] = (
    ("pipelines/orders", "sales"),
)

# Copies the rows an interval rewrote into the stage namespace, on the work branch
STAGE_PROJECT = str(PROJECTS_DIR / "stage")

# Namespace of the copies that travel from the work branch to the swap branch. It must not exist on
# the base branch. The publish projects spell it in their inputs, since an input cannot be a parameter
STAGE_NAMESPACE = "backfill_stage"

# Overwrite those rows in the published tables, on the swap branch: one project per published
# namespace, each with the namespace it writes into
PUBLISH_PROJECTS: tuple[tuple[str, str], ...] = (
    (str(PROJECTS_DIR / "publish_sales"), "sales"),
)

# Days computed and published together
INTERVAL_DAYS = 1

# The scheduled runs create their branches and merge between these minutes of every hour, the second
# one excluded. Merging then would make their merge conflict. The first can be greater than the second:
# from 50 to 10 goes from minute 50 to minute 10 of the next hour
UNSAFE_MERGE_FROM_MINUTE = 10
UNSAFE_MERGE_TO_MINUTE = 35

# Scheduled runs overrun those minutes, and a swap is cheap to repeat: allow many attempts
MAX_MERGE_ATTEMPTS = 20

# Hours a run can last before it is cancelled and the backfill stops
RUN_TIMEOUT = timedelta(hours=2)


def scheduled_parameters(
    start: date, end: date
) -> dict[str, str | int | float | bool | None]:
    """Return the parameters of the scheduled projects for one interval, with the lookbacks the schedule uses."""
    return {
        "start_date": start.strftime("%Y-%m-%d"),
        "end_date": end.strftime("%Y-%m-%d"),
    }


def copy_parameters(
    start: date, end: date
) -> dict[str, str | int | float | bool | None]:
    """Return the parameters of the stage and publish projects: only the bounds of the rows an interval rewrites."""
    return {
        "start_date": start.strftime("%Y-%m-%d"),
        "end_date": end.strftime("%Y-%m-%d"),
    }
