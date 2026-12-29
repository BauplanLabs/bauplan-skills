from typing import Annotated

import bauplan
import pyarrow as pa
from schemas import OrdersSchema


# One model per published table, named after its namespace and its name to keep the copies distinct
@bauplan.model(name="sales_orders", materialization_strategy="REPLACE")
@bauplan.python("3.13")
def stage_sales_orders(
    data: Annotated[
        pa.Table,
        # The rows the interval rewrote: the overwrite_filter of the scheduled model
        bauplan.Model(
            "sales.orders",
            filter="order_date >= $start_date AND order_date < $end_date",
        ),
    ],
) -> Annotated[pa.Table, OrdersSchema]:
    """The rows of `sales.orders` the interval rewrote."""
    return data
