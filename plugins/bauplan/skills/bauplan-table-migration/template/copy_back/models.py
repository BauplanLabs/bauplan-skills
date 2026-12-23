from typing import Annotated

import bauplan
import pyarrow as pa


# Identical to MigratedSchema in migrate/models.py
class MigratedSchema(bauplan.TableSchema):
    """Schema of TABLE_NAME after the migration"""


# The table is created again from scratch, so its partitioning must be declared here, as printed by
# describe_table.py; without partitions the argument is removed
@bauplan.model(materialization_strategy="REPLACE")
@bauplan.python("3.13")
def TABLE_NAME(
    migrated: Annotated[
        pa.Table,
        bauplan.Model("TABLE_NAME_migrated", projection_schema=MigratedSchema),
    ],
) -> Annotated[pa.Table, MigratedSchema]:
    """TABLE_COMMENT"""

    # The docstring above becomes the table comment, so it is the comment printed by describe_table.py
    return migrated
