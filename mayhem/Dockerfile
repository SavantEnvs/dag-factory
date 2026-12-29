# syntax=docker/dockerfile:1.7
#
# Commit image for dag-factory (pure Python; fuzzed with Atheris/libFuzzer, launched through tiny ELF shims).
#   DOCKER_BUILDKIT=1 docker build -f mayhem/Dockerfile --build-arg COMMIT=$(git rev-parse HEAD) -t mytag .
FROM ghcr.io/savantenvs/base:20261023

ARG COMMIT
ARG REPO_URL
ARG SOURCE_DATE_EPOCH
ARG SANITIZER_FLAGS
ARG MAYHEM_JOBS=
ARG COVERAGE_FLAGS=

# Python dependencies live in one --target dir under /opt/toolchains/python (root-owned, $HOME independent), installed once
# at image build from PyPI pinned by Airflow's constraints file, so build.sh/test.sh run offline afterwards.
# dag-factory itself is NOT pip-installed: /mayhem is on PYTHONPATH, so an edit to the source is what runs.
ARG AIRFLOW_VERSION=3.1.8
ARG ATHERIS_VERSION=3.1.0
USER root
# Atheris (the libFuzzer engine, a native extension) goes into the interpreter's own site-packages, as in the
# integrations whose runs report edges; the pure-Python dependencies stay in the --target dir.
RUN pip install --no-cache-dir --break-system-packages "atheris==${ATHERIS_VERSION}" \
 && pip install --no-cache-dir --break-system-packages --target /opt/toolchains/python/site \
        "apache-airflow==${AIRFLOW_VERSION}" pathspec pyyaml packaging typer rich \
        --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.13.txt" \
 && chmod -R a+rX /opt/toolchains/python

ENV PYTHONPATH=/mayhem:/opt/toolchains/python/site \
    DO_NOT_TRACK=1 \
    SCARF_NO_ANALYTICS=true \
    AIRFLOW__CORE__LOAD_EXAMPLES=False

USER mayhem
WORKDIR /mayhem
COPY --chown=2000:2000 . /mayhem

RUN bash mayhem/build.sh

RUN if [ -f mayhem/test.sh ]; then bash mayhem/test.sh; else echo "no mayhem/test.sh"; fi

LABEL org.opencontainers.image.source="${REPO_URL}" \
      org.opencontainers.image.revision="${COMMIT}" \
      rlenv.tier="commit" \
      rlenv.source_date_epoch="${SOURCE_DATE_EPOCH}" \
      rlenv.user="mayhem"

USER mayhem
WORKDIR /mayhem
