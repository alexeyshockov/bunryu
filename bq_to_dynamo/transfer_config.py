from collections.abc import Callable
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel

from .transform.dynamo import encode_for_dynamo


class Destination(BaseModel):
    table_arn: str
    # As per AWS docs: https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_BatchWriteItem.html
    put_batch_max_size: int = 25


# TODO Validate later that only one of {table, query} is set
class Source(BaseModel):
    project: str
    dataset: str | None = None
    table: str | None = None
    query: str | None = None

    @property
    def table_ref(self) -> str:
        assert self.dataset
        assert self.table
        return f"{self.project}.{self.dataset}.{self.table}"

    @property
    def table_path(self) -> str:
        assert self.dataset
        assert self.table
        return f"projects/{self.project}/datasets/{self.dataset}/tables/{self.table}"


class Transfer(BaseModel):
    destination: Destination
    source: Source
    transform: dict[str, Any] | None = None
    max_read_streams: int = 50
    worker_writers: int = 10


def read_transfer_config(file_path: Path | str) -> Transfer:
    file_content = Path(file_path).read_text()
    config = yaml.safe_load(file_content)
    transfer = Transfer(**config)
    return transfer


def resolve_transform_fn(config: Transfer) -> list[Callable[[dict], dict]]:
    if config.transform is None:
        return [encode_for_dynamo]

    transformers = []
    for tf_type, tf_config in config.transform.items():
        match tf_type:
            case "feast":
                from .transform.feast import FeastTransformer
                transformers.append(FeastTransformer(tf_config).encode_row)
            case "vfd_re_encode":
                from .transform.vfd_re_encode import re_encode_row
                transformers.append(re_encode_row)
            case _:
                raise ValueError(f"Unsupported transformer type: {tf_type}")
    transformers.append(encode_for_dynamo)

    return transformers
