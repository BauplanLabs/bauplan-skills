from typing import Annotated

import bauplan
import pyarrow as pa
from schemas import OrdersSchema


# One model per table of the namespace. The partitioning, the overwrite_filter and the docstring are
# those of the scheduled model, since every write also sets the documentation of the table
@bauplan.model(
    name="orders",
    materialization_strategy="OVERWRITE_PARTITIONS",
    partitioned_by=["order_date"],
    overwrite_filter="order_date >= $start_date AND order_date < $end_date",
)
@bauplan.python("3.13")
def publish_sales_orders(
    data: Annotated[
        pa.Table,
        bauplan.Model(
            "backfill_stage.sales_orders",
            filter="order_date >= $start_date AND order_date < $end_date",
        ),
    ],
) -> Annotated[pa.Table, OrdersSchema]:
    """Orders placed on the shop."""
    return data
