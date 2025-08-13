from __future__ import annotations

from collections.abc import Collection, Mapping
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, Field

from .config import QuerySource, TableSource, read_config
from .executor import ThreadExecutor, WorkerExecutor


class DynamoTransfer(BaseModel):
    destination: Destination
    source: TableSource | QuerySource
    inputs: Mapping[str, Any] = Field(default_factory=dict)
    streams_start: int = 10
    streams_max_in_flight: int = 50
    streams_stabilisation_window: int = 15  # Seconds, to wait before adding more DynamoDB writers
    throttling_threshold: float = (
        0.1  # Scaling threshold (start processing the next stream if throttling is below this value)
    )
    executor_type: Literal["thread_pool", "worker_pool"] = "worker_pool"

    @property
    def executor_factory(self) -> type[ThreadExecutor | WorkerExecutor]:
        return WorkerExecutor if self.executor_type == "worker_pool" else ThreadExecutor


class FailIfNotExists(BaseModel):
    action: Literal["fail"] = "fail"


class CreateIfNotExists(BaseModel):
    action: Literal["create"] = "create"
    # Raw params to boto3 create_table() method, see
    # https://boto3.amazonaws.com/v1/documentation/api/latest/reference/services/dynamodb/client/create_table.html
    params: Mapping[str, Any]


class Destination(BaseModel):
    table_arn: str
    # As per AWS docs: https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_BatchWriteItem.html
    put_max_batch_size: int = 25
    if_not_exists: FailIfNotExists | CreateIfNotExists = Field(discriminator="action", default_factory=FailIfNotExists)


def read_transfer_config(file_path: Path | str, inputs: Mapping[str, Any] | Collection[str]) -> DynamoTransfer:
    config_data = read_config(file_path, inputs)
    return DynamoTransfer(**config_data)
