#!/usr/bin/env python3
"""`.airflowignore` handling: pattern files (gitignore/glob or regexp syntax) in the DAGs folder and a
nested folder, then the ignore decision for DAG files and directories under them."""
import os
import sys
from pathlib import Path

import _boot
import atheris
import dagfactory.dagfactory as df

EXC = _boot.EXPECTED + (FileNotFoundError,)


def TestOneInput(data):
    fdp = atheris.FuzzedDataProvider(data)
    syntax = "regexp" if fdp.ConsumeBool() else "glob"
    root_patterns = fdp.ConsumeBytes(fdp.ConsumeIntInRange(0, max(0, fdp.remaining_bytes())))
    nested_patterns = fdp.ConsumeBytes(fdp.remaining_bytes())
    # `_get_dag_ignore_file_syntax` reads this airflow setting; it is chosen from the input's own first byte
    df._get_dag_ignore_file_syntax = lambda: syntax
    with _boot.tempdir() as d:
        root = Path(d)
        (root / "sub").mkdir()
        (root / "backup" / "old").mkdir(parents=True)
        for rel in ("a.yml", "test_b.yaml", "sub/c.yml", "backup/old/d.yaml", "defaults.yml"):
            (root / rel).write_text("x: 1\n")
        (root / ".airflowignore").write_bytes(root_patterns)
        (root / "sub" / ".airflowignore").write_bytes(nested_patterns)
        try:
            patterns = df._load_airflowignore(str(root))
            for dirpath, _dirs, files in os.walk(root):
                for name in files:
                    df._should_ignore_file(Path(dirpath) / name, root, patterns)
                for name in _dirs:
                    df._should_ignore_path(Path(dirpath) / name, root, patterns)
            for plist in patterns.values():
                df._matches_airflowignore_patterns("sub/c.yml", plist)
                df._matches_airflowignore_regex("sub/c.yml", plist)
            list(df._iter_dags_folder_contents(root))
        except EXC:
            pass


if __name__ == "__main__":
    atheris.Setup(sys.argv, TestOneInput)
    atheris.Fuzz()
