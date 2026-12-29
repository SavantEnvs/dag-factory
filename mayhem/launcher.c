/* launcher.c: a tiny ELF that exec()s an Atheris Python harness, forwarding argv.
 * Mayhem needs an ELF `cmd:`; the harnesses are Python. The Python process then IS the libFuzzer target.
 * Built with $DEBUG_FLAGS (DWARF < 4) and dynamically linked so the sabotage check can neuter it. */
#include <stdlib.h>
#include <unistd.h>

#ifndef PY_BIN
#define PY_BIN "/usr/bin/python3"
#endif
#ifndef PY_SCRIPT
#error "PY_SCRIPT must name the harness"
#endif

int main(int argc, char **argv) {
    char **nv = (char **)malloc((size_t)(argc + 2) * sizeof(char *));
    if (!nv) return 1;
    nv[0] = (char *)PY_BIN;
    nv[1] = (char *)PY_SCRIPT;
    for (int i = 1; i < argc; i++) nv[i + 1] = argv[i];
    nv[argc + 1] = NULL;
    execv(PY_BIN, nv);
    return 127;
}
