#!/usr/bin/env bash
#
# mayhem/build.sh: dag-factory is pure Python, so "building" is compiling one ELF launcher per harness and
# the test runner (Mayhem needs an ELF cmd:). Python deps were installed into the image by the Dockerfile;
# nothing here touches the network, and re-running it is idempotent.
set -euo pipefail
[ -n "${SOURCE_DATE_EPOCH:-}" ] || unset SOURCE_DATE_EPOCH
: "${CC:=clang}"
: "${DEBUG_FLAGS:=-g -gdwarf-3}"
: "${SRC:=/mayhem}"
cd "$SRC"

echo "SANITIZER_FLAGS=${SANITIZER_FLAGS-<unset>} (pure-Python project; not applied to the exec shims)"

build_launcher() {
  local out="$1" script="$2"
  # no sanitizer on the shim: it only execvp()s python3, which ASan's runtime would just slow down
  "$CC" $DEBUG_FLAGS -O1 -DPY_SCRIPT="\"$script\"" -o "$SRC/$out" mayhem/launcher.c
}

for t in fuzz_load_yaml_dags fuzz_build_config fuzz_exprs fuzz_config_helpers fuzz_airflowignore fuzz_cli; do
  build_launcher "$t" "$SRC/mayhem/$t.py"
done
build_launcher dagfactory-tests "$SRC/mayhem/run_tests.py"
ls -la "$SRC"/fuzz_* "$SRC/dagfactory-tests"
