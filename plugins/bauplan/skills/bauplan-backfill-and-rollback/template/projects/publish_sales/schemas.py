from typing import Annotated

import bauplan


# Replace it with the schemas of the published tables, as describe_table.py prints them. Every column
# must be listed, and the file must be the same in all the projects of the backfill
class OrdersSchema(bauplan.TableSchema):
    """Orders placed on the shop."""

    order_id: Annotated[
        bauplan.String, bauplan.TableField(doc="Order identifier")
    ]
    order_date: Annotated[
        bauplan.Date32, bauplan.TableField(doc="Day the order was placed")
    ]
    amount: Annotated[
        bauplan.Float64 | None,
        bauplan.TableField(doc="Total in USD, null until it is paid"),
    ]
