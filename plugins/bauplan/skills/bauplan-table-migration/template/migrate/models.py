from typing import Annotated

import bauplan
import pyarrow as pa


# The schema after the migration: the output of describe_table.py with the change applied, identical in
# copy_back/models.py, so that column docs survive the rewrite
class MigratedSchema(bauplan.TableSchema):
    """Schema of TABLE_NAME after the migration"""


@bauplan.model(materialization_strategy="REPLACE")
@bauplan.python("3.13")
def TABLE_NAME_migrated(
    source: Annotated[pa.Table, bauplan.Model("TABLE_NAME")],
) -> Annotated[pa.Table, MigratedSchema]:
    """TABLE_NAME with CHANGE_DESCRIPTION"""

    # Keep only the change this migration makes:
    #   add a column, null for every existing row:
    #     source.append_column("NEW_COLUMN", pa.nulls(source.num_rows, pa.string()))
    #   drop a column:
    #     source.drop_columns(["OLD_COLUMN"])
    #   rename a column:
    #     source.rename_columns({"OLD_NAME": "NEW_NAME"})
    #   change the type of a column, failing on values that do not fit:
    #     source.set_column(source.schema.get_field_index("COLUMN"), "COLUMN", source["COLUMN"].cast(pa.int64()))
    return source
