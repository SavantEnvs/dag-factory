#!/usr/bin/python3
"""run_tests.py: known-answer checks of dag-factory's behavior, with a parseable summary line.

Invoked through the `/mayhem/dagfactory-tests` ELF launcher (not directly), so the verify-repo sabotage
check can neuter the launcher and prove the oracle is behavioral. It asserts exact values: parsed
timedeltas, lambda results, dataset-expression evaluation, DAG/task/dependency structure built from a
YAML config, .airflowignore decisions, the Airflow 2 -> 3 rewrite and the CLI's output and exit codes.

Prints `RUNTESTS tests=<n> passed=<p> failed=<f> skipped=<s>`; exit 0 iff failed == 0.
"""
import os
import sys
import tempfile
import traceback
from datetime import timedelta
from pathlib import Path

home = tempfile.mkdtemp(prefix="airflow-home-")
os.makedirs(os.path.join(home, "dags"))
os.environ["AIRFLOW_HOME"] = home
os.environ["AIRFLOW__CORE__DAGS_FOLDER"] = os.path.join(home, "dags")
os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] = "False"
os.environ["DO_NOT_TRACK"] = "1"

passed = failed = 0


def check(name, fn):
    global passed, failed
    try:
        fn()
        passed += 1
        print(f"PASS {name}")
    except BaseException:  # noqa: BLE001
        failed += 1
        print(f"FAIL {name}")
        traceback.print_exc()


CONFIG = """
default:
  default_args:
    owner: tester
    start_date: 2024-01-01
    retries: 2
  schedule: "0 3 * * *"
  catchup: false
dag_one:
  description: first dag
  tasks:
    - task_id: extract
      operator: airflow.providers.standard.operators.bash.BashOperator
      bash_command: echo extract
    - task_id: transform
      operator: airflow.providers.standard.operators.bash.BashOperator
      bash_command: echo transform
      dependencies: [extract]
    - task_id: load
      operator: airflow.providers.standard.operators.bash.BashOperator
      bash_command: echo load
      dependencies: [transform]
dag_two:
  schedule: "@daily"
  tasks:
    - task_id: only
      operator: airflow.providers.standard.operators.empty.EmptyOperator
"""


def test_utils():
    from dagfactory import utils
    from dagfactory.exceptions import DagFactoryException

    assert utils.get_time_delta("1 hour") == timedelta(hours=1)
    assert utils.get_time_delta("2 days") == timedelta(days=2)
    assert utils.get_time_delta("5 minute") == timedelta(minutes=5)
    try:
        utils.get_time_delta("soon")
    except DagFactoryException:
        pass
    else:
        raise AssertionError("invalid relative time was accepted")
    f = utils.get_python_callable_lambda("lambda x: x * 3 + 1")
    assert f(4) == 13
    try:
        utils.get_python_callable_lambda("a = 1")
    except DagFactoryException:
        pass
    else:
        raise AssertionError("non-lambda statement was accepted")
    d = utils.get_datetime("2024-03-05")
    assert (d.year, d.month, d.day) == (2024, 3, 5)
    assert utils.make_valid_variable_name("s3://bucket/key.csv") == "s3___bucket_key_csv"
    assert utils.extract_storage_names("a or s3://b/k and gs://c/d") == ["s3://b/k", "gs://c/d"]
    assert utils.extract_dataset_names("(a & b) | c") == ["a", "b", "c"]
    assert utils.parse_list_datasets(["a", "b"]) == "a & b"
    assert utils.get_json_serialized_callable({"k": [1, 2]})() == '{"k": [1, 2]}'
    assert utils.merge_configs({"a": 1, "n": {"x": 1}}, {"a": 9, "b": 2, "n": {"y": 3}}) == {"a": 1, "b": 2, "n": {"x": 1, "y": 3}}
    assert utils.convert_to_snake_case("MyDagName") == "my_dag_name"


def test_parsers():
    import ast

    from dagfactory.parsers import SafeEvalVisitor

    m = {"a": {1}, "b": {2}, "c": {4}}

    def ev(s):
        return SafeEvalVisitor(m).evaluate(ast.parse(s, mode="eval"))

    assert ev("a | b") == {1, 2}
    assert ev("(a | b) & a") == {1}
    for bad in ("a + b", "zzz", "__import__('os')"):
        try:
            ev(bad)
        except (ValueError, NameError):
            continue
        raise AssertionError(f"{bad!r} was evaluated")


def test_cast_and_convert():
    from dagfactory import utils

    cast = utils.cast_with_type({"x": {"__type__": "datetime.timedelta", "seconds": 90}, "l": {"__type__": "builtins.list", "items": [1, 2]}})
    assert cast["x"] == timedelta(seconds=90)
    assert cast["l"] == [1, 2]
    new = utils.update_yaml_structure(
        {"d": {"schedule_interval": "@daily", "tasks": [{"operator": "airflow.operators.bash.BashOperator"}]}}
    )
    assert new["d"]["schedule"] == "@daily" and "schedule_interval" not in new["d"]
    assert new["d"]["tasks"][0]["operator"] == "airflow.providers.standard.operators.bash.BashOperator"


def test_build_dags():
    import yaml
    from dagfactory.dagfactory import _DagFactory

    factory = _DagFactory(config_dict=yaml.safe_load(CONFIG), defaults_config_dict={})
    dags, err = factory.build_dags()
    assert err is None, err
    assert sorted(dags) == ["dag_one", "dag_two"], sorted(dags)
    one = dags["dag_one"]
    assert sorted(t.task_id for t in one.tasks) == ["extract", "load", "transform"]
    tasks = {t.task_id: t for t in one.tasks}
    assert tasks["transform"].upstream_task_ids == {"extract"}
    assert tasks["load"].upstream_task_ids == {"transform"}
    assert tasks["extract"].bash_command == "echo extract"
    assert tasks["extract"].owner == "tester" and tasks["extract"].retries == 2
    assert one.description == "first dag"
    assert [t.task_id for t in dags["dag_two"].tasks] == ["only"]
    # a broken DAG is reported, not silently dropped
    bad = yaml.safe_load(CONFIG)
    bad["dag_bad"] = {"tasks": [{"task_id": "t", "operator": "airflow.providers.standard.operators.bash.NoSuchOperator"}]}
    dags2, err2 = _DagFactory(config_dict=bad, defaults_config_dict={}).build_dags()
    assert err2 is not None and err2[0] == "dag_bad" and "dag_one" in dags2


def test_load_yaml_dags_and_ignore():
    from dagfactory import load_yaml_dags

    with tempfile.TemporaryDirectory() as d:
        Path(d, "good.yml").write_text(CONFIG)
        Path(d, "skipme.yml").write_text(CONFIG.replace("dag_one", "dag_ignored").replace("dag_two", "dag_ignored2"))
        Path(d, ".airflowignore").write_text("skip*.yml\n")
        g = {}
        load_yaml_dags(g, dags_folder=d, defaults_config_path=d)
        assert "dag_one" in g and "dag_two" in g, sorted(g)
        assert "dag_ignored" not in g and "dag_ignored2" not in g, sorted(g)


def test_airflowignore_matching():
    import dagfactory.dagfactory as df

    with tempfile.TemporaryDirectory() as d:
        root = Path(d)
        (root / "sub").mkdir()
        (root / ".airflowignore").write_text("test_*.yml\n# comment\nsub/*.yaml  # trailing\n!sub/keep.yaml\n")
        pats = df._load_airflowignore(str(root))
        assert pats == {root: ["test_*.yml", "sub/*.yaml", "!sub/keep.yaml"]}, pats
        assert df._should_ignore_file(root / "test_a.yml", root, pats) is True
        assert df._should_ignore_file(root / "a.yml", root, pats) is False
        assert df._should_ignore_file(root / "sub" / "x.yaml", root, pats) is True
        assert df._should_ignore_file(root / "sub" / "keep.yaml", root, pats) is False


def test_cli():
    from dagfactory.__main__ import app
    from typer.testing import CliRunner

    r = CliRunner()
    with tempfile.TemporaryDirectory() as d:
        good = Path(d, "good.yml")
        good.write_text("a:\n  schedule_interval: '@daily'\n")
        res = r.invoke(app, ["lint", str(good)])
        assert res.exit_code == 0 and "no errors found" in res.output, res.output
        bad = Path(d, "bad.yml")
        bad.write_text("a: [unclosed\n")
        res = r.invoke(app, ["lint", str(bad)])
        assert res.exit_code == 1 and "1 invalid YAML" in res.output, res.output
        res = r.invoke(app, ["convert", str(good)])
        assert res.exit_code == 0 and "+  schedule: '@daily'" in res.output.replace("\n ", "\n "), res.output
        res = r.invoke(app, ["convert", "-o", str(good)])
        assert res.exit_code == 0
        assert "schedule: '@daily'" in good.read_text() and "schedule_interval" not in good.read_text()


def main() -> int:
    for name, fn in [
        ("utils known answers", test_utils),
        ("dataset expression evaluator", test_parsers),
        ("cast_with_type / update_yaml_structure", test_cast_and_convert),
        ("build_dags structure", test_build_dags),
        ("load_yaml_dags with .airflowignore", test_load_yaml_dags_and_ignore),
        ("airflowignore matching", test_airflowignore_matching),
        ("cli lint/convert", test_cli),
    ]:
        check(name, fn)
    print(f"RUNTESTS tests={passed + failed} passed={passed} failed={failed} skipped=0")
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
