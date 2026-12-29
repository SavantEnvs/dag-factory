#!/usr/bin/env python3
"""String-expression parsers: lambda strings (ast.parse+compile, never called), relative time strings,
dates, dataset condition expressions (SafeEvalVisitor) and the dataset regex helpers."""
import ast
import sys

import _boot
import atheris
from dagfactory import utils
from dagfactory.parsers import SafeEvalVisitor

PARSE_LIMITS = (SyntaxError, ValueError, RecursionError, MemoryError)  # CPython's own limits on source text
EXC = _boot.EXPECTED


def TestOneInput(data):
    fdp = atheris.FuzzedDataProvider(data)
    which = fdp.ConsumeIntInRange(0, 4)
    s = fdp.ConsumeUnicodeNoSurrogates(fdp.remaining_bytes())
    try:
        if which == 0:
            # compiled only; the result is deliberately not called
            utils.get_python_callable_lambda(s)
        elif which == 1:
            try:
                utils.get_time_delta(s)
            except OverflowError:  # int() of an arbitrarily long digit run exceeds timedelta's range
                pass
        elif which == 2:
            try:
                utils.get_datetime(s)
            except OverflowError:
                pass
        elif which == 3:
            tree = ast.parse(s, mode="eval")
            SafeEvalVisitor({"a": {1}, "b": {2}, "c": {3}}).evaluate(tree)
        else:
            utils.extract_dataset_names(s)
            utils.extract_storage_names(s)
            utils.make_valid_variable_name(s)
            utils.parse_list_datasets(s.split())
            utils.get_json_serialized_callable(s)
    except PARSE_LIMITS + (NameError,) + EXC:
        pass


if __name__ == "__main__":
    atheris.Setup(sys.argv, TestOneInput)
    atheris.Fuzz()
