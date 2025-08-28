from __future__ import annotations

import itertools
from collections.abc import Collection, Iterable, Mapping
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, Field

from .config import TEMPLATE_ENV, Source, parse_attrs, read_config, render_config

type Destination = StaticDestination | DynamicDestination


class DynamoTransfer(BaseModel):
    context: Mapping[str, Any] = Field(repr=False)
    source: Source
    destination: Destination
    streams_start: int = 10
    streams_max_in_flight: int = 50
    streams_stabilisation_window: int = 15
    "Seconds, to wait before adding more DynamoDB writers"
    throttling_threshold: float = 0.1
    "Start processing the next stream if throttling is below the threshold (during the stabilisation window)"
    executor_type: Literal["thread", "worker_thread"] = "thread"

    # @property
    # def executor_factory(self) -> type[ThreadExecutor]:  # type[ThreadExecutor | WorkerThreadExecutor]
    #     return ThreadExecutor

    def table_for(self, row: Mapping[str, Any]) -> str:
        match self.destination:
            case StaticDestination(table=table):
                return table
            case DynamicDestination(tables=tables):
                return TEMPLATE_ENV.from_string(tables).render(row=row, **self.context)

    def source_variation_columns(self) -> Collection[str]:
        match self.destination:
            case StaticDestination(table=table):
                return ()
            case DynamicDestination(tables=tables):
                tpl_vars = dict(itertools.groupby(parse_attrs(self.destination.tables), key=lambda x: x[0]))
                return [v[0] for v in tpl_vars.get("row", ())]


class FailIfNotExists(BaseModel):
    action: Literal["fail"] = "fail"


class CreateIfNotExists(BaseModel):
    action: Literal["create"] = "create"
    # Raw params to boto3 create_table() method, see
    # https://boto3.amazonaws.com/v1/documentation/api/latest/reference/services/dynamodb/client/create_table.html
    params: Mapping[str, Any]


class BaseDestination(BaseModel):
    put_max_batch_size: int = 25
    # As per AWS docs: https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_BatchWriteItem.html
    if_not_exists: FailIfNotExists | CreateIfNotExists = Field(discriminator="action", default_factory=FailIfNotExists)


class StaticDestination(BaseDestination):  # TODO Better name
    table: str  # Template, e.g. "orders_${inputs.country_code}"
    """Table name or table ARN"""


class DynamicDestination(BaseDestination):
    tables: str  # Template, e.g. "project_name_${row.model_name}_${row.model_version}"
    """Table name or table ARN"""


def read_transfer_config(files: Iterable[Path | str]) -> DynamoTransfer:
    raw_config = read_config(Path(f) for f in files)
    assert "row" not in raw_config, "top-level 'row' key is reserved for source per-row context"
    config = render_config("", raw_config["transfer"], context=raw_config, exclude=[".destination.tables"])
    return DynamoTransfer(**{"context": raw_config, **config})
