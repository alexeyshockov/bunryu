from __future__ import annotations

import itertools
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any

import yaml
from google.cloud.bigquery import TableReference
from jinja2 import Environment, nodes
from pydantic import BaseModel, Field

type Source = TableSource | QuerySource


class TableSource(BaseModel):
    project: str  # Like "my-project"
    table: str  # Like "my_dataset.my_table"

    select_columns: Sequence[str] = ()
    max_read_streams: int | None = None

    @property
    def table_ref(self) -> TableReference:
        return TableReference.from_string(self.table, default_project=self.project)


class QuerySource(BaseModel):
    project: str
    query: str

    select_columns: Sequence[str] = Field(default_factory=list)
    max_read_streams: int | None = None


TEMPLATE_ENV = Environment(  # noqa: S701
    variable_start_string="${",  # ${var}
    variable_end_string="}",
)


def render_config(config_node, /, **context) -> Any:
    """Render every string config field (e.g. query) with the given inputs."""
    match config_node:
        case dict():
            return {key: render_config(value, **context) for key, value in config_node.items()}
        case list() | set() | tuple():
            return type(config_node)(render_config(item, **context) for item in config_node)
        case str():
            return TEMPLATE_ENV.from_string(config_node).render(context)
    return config_node


def read_config_inputs_schema(file_path: Path | str) -> dict[str, Any]:
    """Read user inputs schema {input_name: default_value} for the transfer config."""
    file_content = Path(file_path).read_text()
    config = yaml.safe_load(file_content)
    return config.get("inputs", {})


def read_config(file_path: Path | str, **context: Any) -> dict[str, Any]:
    file_content = Path(file_path).read_text()
    config = yaml.safe_load(file_content)
    if "inputs" in config:
        if context:
            # FIXME Just pass config as context... Merged
            config = render_config(config, **context)
    else:
        assert not context
    return config


def parse_attrs(template: str) -> Iterable[tuple[str, ...]]:
    def collect_attrs(ast_node: nodes.Node) -> Iterable[tuple[str, ...]]:
        match ast_node:
            case nodes.Getattr(node=nodes.Name(name=attr_obj_name), attr=attr_name):
                yield attr_obj_name, attr_name
            case nodes.Getattr() as attr_node:
                nested_attrs = []
                while isinstance(attr_node, nodes.Getattr):
                    nested_attrs.insert(0, attr_node.attr)
                    attr_node = attr_node.node
                if isinstance(attr_node, nodes.Name):
                    yield attr_node.name, *nested_attrs
                else:
                    raise ValueError(f"Unsupported template node type: {type(attr_node)}")
            case _:
                for child_node in ast_node.iter_child_nodes():
                    yield from collect_attrs(child_node)

    return collect_attrs(TEMPLATE_ENV.parse(template))


if __name__ == "__main__":
    from icecream import ic

    # Example usage
    template_str_ok = "${ obj1.first_name | upper } / ${ obj1.last_name | lower } ( ${obj2.age} )"
    template_str_ok_complex = "${ obj1.first_name | upper } / ${ obj1.last_name | lower } ( ${obj2.meta.age} )"
    template_str_err = (
        "${ obj1.first_name | upper } / ${ obj1.last_name | lower } ( ${obj2.age} ) with ${obj1.address.child_name}"
    )
    # ic(parse_obj_primitive_attrs(template_str_ok, obj_name="obj1"))
    # ic(parse_obj_primitive_attrs(template_str_ok_complex, obj_name="obj1"))
    # ic(parse_obj_primitive_attrs(template_str_err, obj_name="obj1"))

    ic(list(parse_attrs(template_str_ok)))
    ic(list(parse_attrs(template_str_ok_complex)))
    ic(list(parse_attrs(template_str_err)))

    ic(dict(itertools.groupby(parse_attrs(template_str_err), key=lambda x: x[0])))

    render_err = TEMPLATE_ENV.from_string(template_str_err).render(
        obj1={"first_name": "John", "last_name": "Doe"}, obj2={"age": 30, "meta": {"age": 60}}
    )
