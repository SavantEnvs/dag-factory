#!/usr/bin/env python3
"""The `dagfactory` CLI: `lint` (YAML syntax check) and `convert` (Airflow 2 -> 3 rewrite, printed as a diff
or written back with --override) over a folder holding the fuzzed YAML file."""
import os
import sys

import _boot
import atheris
from dagfactory.__main__ import app
from typer.testing import CliRunner

runner = CliRunner()


def TestOneInput(data):
    fdp = atheris.FuzzedDataProvider(data)
    cmd = fdp.PickValueInList(["lint", "lint-v", "convert", "convert-o"])
    body = fdp.ConsumeBytes(fdp.remaining_bytes())
    try:
        text = body.decode("utf-8")
    except UnicodeDecodeError:
        return -1
    ok, _ = _boot.screen_text(text)
    if not ok or "\x00" in text:
        return -1
    with _boot.tempdir() as d:
        p = os.path.join(d, "dag.yml")
        with open(p, "w", encoding="utf-8") as f:
            f.write(text)
        args = {"lint": ["lint", d], "lint-v": ["lint", "-v", p], "convert": ["convert", d], "convert-o": ["convert", "-o", p]}[cmd]
        result = runner.invoke(app, args)
        # exit codes 0/1 are the CLI's own verdicts; any other exception is an escaped error
        if result.exception is not None and not isinstance(result.exception, SystemExit):
            raise result.exception


if __name__ == "__main__":
    atheris.Setup(sys.argv, TestOneInput)
    atheris.Fuzz()
