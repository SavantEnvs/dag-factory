#!/usr/bin/env python3
"""DagFactory(config_dict=..., defaults_config_dict=...).build_dags(): the in-memory path (no files), so
every iteration spends its time in dagbuilder/merge/default logic rather than on disk."""
import sys

import _boot
import atheris
from dagfactory.dagfactory import _DagFactory


def TestOneInput(data):
    cfg, _, defaults = data.partition(b"\n---DEFAULTS---\n")
    a = _boot.screen(cfg)
    if a is None or not isinstance(a[1], dict) or not a[1]:
        return -1
    dflt = None
    if defaults:
        b = _boot.screen(defaults)
        if b is None or not isinstance(b[1], dict) or not b[1]:
            return -1
        dflt = b[1]
    try:
        factory = _DagFactory(config_dict=_boot.fresh(a[1]), defaults_config_dict=dflt)
        dags, first_error = factory.build_dags()
        if first_error is not None:
            raise first_error[1]
    except Exception as e:  # noqa: BLE001
        if not _boot.expected(e):
            raise


if __name__ == "__main__":
    atheris.Setup(sys.argv, TestOneInput)
    atheris.Fuzz()
