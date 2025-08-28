from __future__ import annotations

import itertools
from collections.abc import Iterable, Sequence, Collection
from pathlib import Path
from typing import Any

import yaml
from google.cloud.bigquery import TableReference
from jinja2 import Environment, nodes
from pydantic import BaseModel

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

    select_columns: Sequence[str] = ()
    max_read_streams: int | None = None


TEMPLATE_ENV = Environment(  # noqa: S701
    variable_start_string="${",  # ${var}
    variable_end_string="}",
)


def render_config(path, config_node, /, context, exclude: Collection[str]) -> Any:
    """Render every string config field (e.g. query) with the given inputs."""
    if path in exclude:
        return config_node
    match config_node:
        case dict():
            return {k: render_config(f"{path}.{k}", v, context, exclude) for k, v in config_node.items()}
        case list() | set() | tuple():
            return type(config_node)(render_config(f"{path}[]", item, context, exclude) for item in config_node)
        case str():
            return TEMPLATE_ENV.from_string(config_node).render(context)
    return config_node


def read_config(files: Iterable[Path]) -> dict[str, Any]:
    configs = []
    for file_path in files:
        file_content = Path(file_path).read_text()
        config = yaml.safe_load(file_content)
        configs.append(config)
    merged_config: dict[str, Any] = {}
    for config in configs:
        merged_config.update(config)
    return merged_config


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
