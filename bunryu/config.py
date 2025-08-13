from collections.abc import Mapping, Collection
from pathlib import Path
from typing import Any

import yaml
from google.cloud.bigquery import TableReference
from jinja2 import Environment
from pydantic import BaseModel


class TableSource(BaseModel):
    project: str  # Like "my-project"
    table: str  # Like "my_dataset.my_table"
    max_read_streams: int | None = None

    @property
    def table_ref(self) -> TableReference:
        return TableReference.from_string(self.table, default_project=self.project)


class QuerySource(BaseModel):
    project: str
    query: str
    max_read_streams: int | None = None


type Source = TableSource | QuerySource

TEMPLATE_ENV = Environment(
    variable_start_string='${',  # ${var}
    variable_end_string='}',
)


def render_config(config: dict[str, Any], /, inputs: Mapping[str, Any]) -> dict[str, Any]:
    """Render every string config field (e.g. query) with the given inputs."""
    for field_name, field_value in config.items():
        if isinstance(field_value, str):
            config[field_name] = TEMPLATE_ENV.from_string(field_value).render(inputs)
        elif isinstance(field_value, dict):
            config[field_name] = render_config(field_value, inputs)
    return config


def read_config_inputs_schema(file_path: Path | str) -> dict[str, Any]:
    """Read user inputs schema {input_name: default_value} for the transfer config."""
    file_content = Path(file_path).read_text()
    config = yaml.safe_load(file_content)
    return config.get("inputs", {})


def read_config(
        file_path: Path | str,
        inputs: Mapping[str, Any] | Collection[str] | None = None
) -> dict[str, Any]:
    file_content = Path(file_path).read_text()
    config = yaml.safe_load(file_content)
    if "inputs" in config:
        del config["inputs"]
        if inputs is not None:
            if not isinstance(inputs, Mapping):
                inputs = {k: v for k, v in (i.split("=", 1) for i in inputs)}
            config = render_config(config, inputs)
    else:
        assert not inputs
    return config
