"""Shared start-up for the dag-factory Atheris harnesses (imported by each one).

Environment is fixed here, before airflow is imported, and never changed per input:
  * AIRFLOW_HOME/dags_folder are one scratch dir for the whole process (config is only read);
  * dag-factory strict mode is on, so a DAG that fails to build RAISES (with the original error as
    __cause__) instead of being swallowed into a log line, and `expected()` can judge it;
  * telemetry is off and logging is silenced (a process-global that no input can change).
"""
import copy
import logging
import os
import re
import sys
import tempfile
import warnings

_tmp_root = os.environ.get("TMPDIR") or "/tmp"
_home = tempfile.mkdtemp(prefix="airflow-home-", dir=_tmp_root)
os.makedirs(os.path.join(_home, "dags"), exist_ok=True)
os.environ["AIRFLOW_HOME"] = _home
os.environ["AIRFLOW__CORE__DAGS_FOLDER"] = os.path.join(_home, "dags")
os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] = "False"
os.environ["AIRFLOW__DAG_FACTORY__STRICT_MODE"] = "True"
os.environ["DO_NOT_TRACK"] = "1"

import atheris  # noqa: E402
import yaml  # noqa: E402

with atheris.instrument_imports(include=["dagfactory"]):
    import dagfactory  # noqa: E402,F401
    import dagfactory.__main__  # noqa: E402,F401
    import dagfactory._yaml  # noqa: E402,F401
    import dagfactory.dagbuilder  # noqa: E402,F401
    import dagfactory.dagfactory  # noqa: E402,F401
    import dagfactory.parsers  # noqa: E402,F401
    import dagfactory.utils  # noqa: E402,F401

from airflow.exceptions import AirflowException  # noqa: E402
from dagfactory.exceptions import DagFactoryConfigException, DagFactoryException  # noqa: E402

logging.disable(logging.CRITICAL)
warnings.simplefilter("ignore")  # compile()/Airflow deprecation noise on stderr; fixed for the whole process
sys.setrecursionlimit(1000)

SCRATCH = _tmp_root

# What an invalid config legitimately raises. Anything else (IndexError, OverflowError, RecursionError,
# ZeroDivisionError, ...) escapes the harness and is a finding.
EXPECTED = (
    DagFactoryException,
    DagFactoryConfigException,
    KeyError,
    TypeError,
    ValueError,
    AttributeError,
    ImportError,
    AirflowException,
    yaml.YAMLError,
)


def expected(exc):
    """True if `exc` (or, for a strict-mode wrapper, the build error it was raised from) is an expected one."""
    if isinstance(exc, DagFactoryConfigException) and exc.__cause__ is not None:
        exc = exc.__cause__
    return isinstance(exc, EXPECTED)


# --- safety screen -------------------------------------------------------------------------------------
# dag-factory imports and RUNS what the config names: `__type__` instantiates any importable class with
# `__args__`, `*_file` keys exec an arbitrary python file, `operator:`/callbacks/macros import_string()
# any dotted path, and yaml.FullLoader resolves `!!python/name`. That is arbitrary code execution by
# design, not a parsing bug, so inputs that name anything outside airflow/datetime/pendulum/dagfactory
# are rejected (-1) rather than run. Everything else reaches the parsers untouched.
_ALLOWED_ROOTS = {"airflow", "datetime", "pendulum", "dagfactory"}
_TYPES_OK = {"datetime.timedelta", "datetime.datetime", "datetime.date", "datetime.time", "pendulum.duration", "builtins.list"}
_DOTTED = re.compile(r"^[A-Za-z_]\w*(\.[A-Za-z_]\w*)+$")


def _unsafe(o):
    if isinstance(o, dict):
        for k, v in o.items():
            if isinstance(k, str) and k.endswith("_file"):
                return True
            if k == "__type__" and isinstance(v, str) and v not in _TYPES_OK:
                return True
            if _unsafe(k) or _unsafe(v):
                return True
    elif isinstance(o, (list, tuple, set)):
        return any(_unsafe(i) for i in o)
    elif isinstance(o, str):
        if _DOTTED.match(o) and o.split(".", 1)[0] not in _ALLOWED_ROOTS:
            return True
    return False


def screen_text(text):
    """Return (ok, obj). ok=False means: do not run this input. obj is the SafeLoader value, or None
    when the text is not valid safe YAML (still ok: the parsers must reject it cleanly)."""
    try:
        for ev in yaml.parse(text):
            tag = getattr(ev, "tag", None)
            if tag and "python" in tag:
                return False, None
    except yaml.YAMLError:
        return True, None
    except RecursionError:
        return False, None
    try:
        obj = yaml.safe_load(text)
    except (yaml.YAMLError, ValueError):  # PyYAML itself raises ValueError on e.g. `0x__:`; not the code under test
        return True, None
    except (RecursionError, MemoryError):
        return False, None
    try:
        if _unsafe(obj):
            return False, None
    except RecursionError:
        return False, None
    return True, obj


def screen(data):
    """bytes -> (text, obj) or None when the input must be rejected (not UTF-8 / unsafe)."""
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        return None
    if "\x00" in text:
        return None
    ok, obj = screen_text(text)
    if not ok:
        return None
    return text, obj


def fresh(obj):
    return copy.deepcopy(obj)


def tempdir():
    return tempfile.TemporaryDirectory(dir=SCRATCH)
