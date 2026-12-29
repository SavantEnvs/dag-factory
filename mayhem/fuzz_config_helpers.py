#!/usr/bin/env python3
"""Config transformation helpers on nested YAML structures: update_yaml_structure (the `convert` rewrite),
cast_with_type, merge_configs, expand/partial kwargs, and the datasets YAML-file readers."""
import os
import sys

import _boot
import atheris
from dagfactory import utils

EXC = _boot.EXPECTED + (FileNotFoundError,)


def TestOneInput(data):
    cfg, _, dsfile = data.partition(b"\n---DATASETS---\n")
    a = _boot.screen(cfg)
    if a is None or a[1] is None:
        return -1
    obj = a[1]
    try:
        utils.update_yaml_structure(_boot.fresh(obj))
        utils.cast_with_type(_boot.fresh(obj))
        if isinstance(obj, dict):
            utils.merge_configs(_boot.fresh(obj), _boot.fresh(obj))
            utils.merge_configs(_boot.fresh(obj), {"default_args": {"owner": "x"}, "tasks": []})
            utils.check_dict_key(obj, "expand")
            if isinstance(obj.get("expand"), dict):
                task_params, expand, partial = utils.get_expand_partial_kwargs(_boot.fresh(obj))
                # same precondition as its only caller (dagbuilder.make_task): `partial_kwargs and ...`
                if partial:
                    utils.is_partial_duplicated(partial, task_params)
        utils.convert_to_snake_case(cfg.decode("utf-8", "replace"))
        utils.check_template_searchpath(obj if isinstance(obj, (str, list)) else "x")
    except EXC:
        pass
    if dsfile:
        with _boot.tempdir() as d:
            p = os.path.join(d, "datasets.yml")
            with open(p, "wb") as f:
                f.write(dsfile)
            for fn in (utils.get_datasets_uri_yaml_file, utils.get_datasets_map_uri_yaml_file):
                try:
                    fn(p, ["a", "b", "dataset_1"])
                except EXC:
                    pass


if __name__ == "__main__":
    atheris.Setup(sys.argv, TestOneInput)
    atheris.Fuzz()
