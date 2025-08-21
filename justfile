#!/usr/bin/env -S just --justfile
# ^ A shebang isn't required, but allows a justfile to be executed
#   like a script, with `./justfile test`, for example.

default:
    just --list

deps:
    uv sync --all-groups --all-extras

deps-upgrade:
    uv sync --all-groups --all-extras --upgrade

[doc("Check types (using both PyRight and MyPy)")]
types:
    -ty check bunryu
    -pyright --pythonpath $(which python) \
      bunryu
    -mypy --pretty --strict-bytes --python-executable $(which python) \
      bunryu

[doc("Check types (including examples and tests)")]
types-all: types
    -pyright --pythonpath $(which python) \
      examples tests
    -mypy --pretty --strict-bytes --python-executable $(which python) \
      examples tests

[doc("Check that the public API is correctly typed")]
type-coverage:
    pyright --pythonpath $(which python) --verifytypes bunryu bunryu/*

format:
    ruff format bunryu
    ruff check --fix bunryu

check file:
    -ruff check --fix {{ file }}
    -pyright --pythonpath $(which python) {{ file }}
    -mypy --pretty --strict-bytes --python-executable $(which python) {{ file }}

tests:
    pytest --cov-report=term --cov-report=xml --cov-branch --cov -v
