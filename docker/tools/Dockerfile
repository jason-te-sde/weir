# Spark 4.3 runs on Java 17, 21 and 25 (25.0.3 or later). Dependabot ignores major updates of this
# image, since a non-LTS JRE would not be supported; a new major follows a Spark upgrade.
FROM eclipse-temurin:25-jre-noble

ARG PYSPARK_VERSION=4.3.0

# docker.io and docker-compose-v2 give `weir demo` a Docker client: it submits the Flink job with
# `docker compose exec jobmanager flink run`, through the host's socket (see compose.yaml).
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3.12 python3.12-venv docker.io docker-compose-v2 \
 && rm -rf /var/lib/apt/lists/*

# Runtime dependencies come from the lockfile; the weir package itself is mounted at
# /workspace and found through PYTHONPATH, so nothing is installed in editable mode.
COPY pyproject.toml uv.lock /tmp/lock/
RUN python3.12 -m venv /opt/venv \
 && /opt/venv/bin/pip install --no-cache-dir --upgrade pip uv \
 && cd /tmp/lock \
 && /opt/venv/bin/uv export --frozen --no-dev --no-emit-project --no-hashes -o /tmp/requirements.txt \
 && /opt/venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt \
 && /opt/venv/bin/pip install --no-cache-dir "pyspark==${PYSPARK_VERSION}" pytest hypothesis \
 && rm -rf /tmp/lock /tmp/requirements.txt

# The `weir` command of the host install, for the quickstart: `docker compose run --rm tools weir demo`.
RUN printf '#!/bin/sh\nexec python -m weir.cli "$@"\n' > /usr/local/bin/weir \
 && chmod +x /usr/local/bin/weir

ENV PATH=/opt/venv/bin:$PATH \
    PYTHONPATH=/workspace/src

WORKDIR /workspace
