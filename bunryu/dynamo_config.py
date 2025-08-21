from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, Field

from .config import read_config, Source
from .concurrent.executor import ThreadExecutor, WorkerThreadExecutor

type Destination = StaticDestination | DynamicDestination


class DynamoTransfer(BaseModel):
    inputs: Mapping[str, Any] = Field(default_factory=dict)  # FIXME Fill
    source: Source
    destination: Destination
    streams_start: int = 10
    streams_max_in_flight: int = 50
    streams_stabilisation_window: int = 15  # Seconds, to wait before adding more DynamoDB writers
    throttling_threshold: float = 0.1
    """Start processing the next stream if throttling is below the threshold (during the stabilisation window)"""
    executor_type: Literal["thread_pool", "worker_pool"] = "worker_pool"

    @property
    def executor_factory(self) -> type[ThreadExecutor | WorkerThreadExecutor]:
        return WorkerThreadExecutor if self.executor_type == "worker_pool" else ThreadExecutor

    def table_for(self, row: Mapping[str, Any]) -> str:
        pass  # FIXME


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


def read_transfer_config(file_path: Path | str, **context: Any) -> DynamoTransfer:
    # FIXME render here... Rows...
    config_data = read_config(file_path, **context)
    return DynamoTransfer(**config_data)
