#!/usr/bin/env python3
"""dag-factory's public entry point: load_yaml_dags() over a DAGs folder holding the fuzzed YAML file
(plus an optional defaults.yml after a `---DEFAULTS---` line). Covers file loading, defaults discovery,
.airflowignore-aware walking, and DAG/task/task-group/dataset construction."""
import os
import sys

import _boot
import atheris
from dagfactory import load_yaml_dags

SEP = b"\n---DEFAULTS---\n"


def TestOneInput(data):
    cfg, _, defaults = data.partition(SEP)
    if _boot.screen(cfg) is None:
        return -1
    if defaults and _boot.screen(defaults) is None:
        return -1
    with _boot.tempdir() as d:
        with open(os.path.join(d, "dag.yml"), "wb") as f:
            f.write(cfg)
        if defaults:
            with open(os.path.join(d, "defaults.yml"), "wb") as f:
                f.write(defaults)
        try:
            load_yaml_dags({}, dags_folder=d, defaults_config_path=d)
        except Exception as e:  # noqa: BLE001
            if not _boot.expected(e):
                raise


if __name__ == "__main__":
    atheris.Setup(sys.argv, TestOneInput)
    atheris.Fuzz()
